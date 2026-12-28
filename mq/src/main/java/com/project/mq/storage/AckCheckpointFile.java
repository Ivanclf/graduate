package com.project.mq.storage;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.zip.CRC32C;

/**
 * Versioned, CRC-protected binary acknowledgement checkpoint and its crash-safe writer.
 *
 * <p>The only authoritative path is {@value #FILE_NAME}. A new snapshot is written in
 * full to {@value #TEMP_FILE_NAME}, forced to stable storage, then installed with one
 * atomic rename that replaces the old checkpoint. A crash before the rename leaves the
 * old snapshot authoritative; a crash after it leaves the new snapshot authoritative.
 * The temporary file is never consulted when reopening. Version 2 permits a bounded
 * suffix of individually forced CRC-protected single-sequence acknowledgements.
 * Purge, reclamation and compaction still replace the entire snapshot.</p>
 *
 * <p>Recovery is deliberately split from strict decoding. {@link #decode(byte[], Path)}
 * validates a byte image without tolerating a bad complete delta (the durable image must
 * replay exactly as written), while {@link #decodeForRecovery(byte[], Path)} keeps the
 * last valid prefix of a v2 journal and reports where an invalid or torn tail starts.
 * Only the queue-open path uses recovery. Opening never rewrites the checkpoint, so a
 * read-only or full filesystem cannot turn a recoverable bad tail into a failed open;
 * the next state-changing acknowledgement writes a complete replacement snapshot before
 * any new delta may be appended.</p>
 */
final class AckCheckpointFile {

    static final String FILE_NAME = "ack.checkpoint";
    static final String TEMP_FILE_NAME = "ack.checkpoint.tmp";

    private static final int MAGIC = 0x4D51434B; // "MQCK"
    private static final int FORMAT_VERSION = 1;
    private static final int JOURNALED_VERSION = 2;
    static final int DELTA_BYTES = 20;
    private static final int HEADER_BYTES = 28;
    private static final int TRAILER_BYTES = 4;
    private static final int RANGE_BYTES = 16;

    private AckCheckpointFile() {
    }

    static Path path(Path directory) {
        return directory.resolve(FILE_NAME);
    }

    static Path temporaryPath(Path directory) {
        return directory.resolve(TEMP_FILE_NAME);
    }

    /** Result of decoding a checkpoint: the validated state and how much of the image is valid. */
    record Decoded(AckCheckpoint checkpoint, int validLength, boolean discardedTail,
                   boolean journaled, int deltasUsed, int deltaBudget) {
    }

    /**
     * Reads the authoritative checkpoint for queue recovery. A v2 journal with a torn or
     * invalid suffix yields the validated prefix and reports {@code discardedTail}; the
     * image is left untouched so the open succeeds even on read-only media. A corrupt
     * base snapshot is never rewritten; it fails closed through
     * {@link #decodeForRecovery(byte[], Path)}.
     */
    static Optional<Decoded> read(Path directory) throws IOException {
        Path file = path(directory);
        byte[] encoded;
        try {
            encoded = StorageFiles.readAllBytes(file);
        } catch (NoSuchFileException missing) {
            return Optional.empty();
        }
        return Optional.of(decodeForRecovery(encoded, file));
    }

    static int write(Path directory, AckCheckpoint checkpoint, CheckpointObserver observer) throws IOException {
        byte[] snapshot = encode(checkpoint);
        Path temporary = temporaryPath(directory);
        Path target = path(directory);
        observer.at(CheckpointStage.BEFORE_TEMP_OPEN);
        try (FileChannel channel = StorageFiles.open(temporary, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            int split = snapshot.length / 2;
            writeFully(channel, snapshot, 0, split);
            observer.at(CheckpointStage.AFTER_TEMP_PARTIAL_WRITE);
            writeFully(channel, snapshot, split, snapshot.length - split);
            observer.at(CheckpointStage.AFTER_TEMP_WRITE);
            channel.force(true);
            observer.at(CheckpointStage.AFTER_TEMP_FORCE);
        }
        try {
            Files.move(temporary, target, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException unsupported) {
            throw new IOException("atomic replacement is required for acknowledgement checkpoint " + target,
                    unsupported);
        }
        observer.at(CheckpointStage.AFTER_REPLACE);
        forceDirectory(directory);
        observer.at(CheckpointStage.AFTER_DIRECTORY_FORCE);
        return snapshot.length;
    }

    static void append(Path directory, long end, long sequence) throws IOException {
        ByteBuffer delta = ByteBuffer.allocate(DELTA_BYTES).putLong(end).putLong(sequence);
        CRC32C crc = new CRC32C();
        crc.update(delta.array(), 0, delta.position());
        delta.putInt((int) crc.getValue()).flip();
        try (FileChannel channel = StorageFiles.open(path(directory), StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            while (delta.hasRemaining()) channel.write(delta);
            channel.force(true);
        }
    }

    // Compact after a bounded run of appends, amortizing large sparse snapshots. A small
    // retained span must not disable the journal: a low-traffic queue acknowledging one
    // message at a time would otherwise replace and directory-sync the snapshot for
    // every acknowledgement. Reclamation still replaces the whole snapshot.
    static int deltaBudget(AckCheckpoint checkpoint) {
        return Math.max(256, checkpoint.acknowledgedRanges().size());
    }

    static byte[] encode(AckCheckpoint checkpoint) {
        List<AckRange> ranges = checkpoint.acknowledgedRanges();
        long length = (long) HEADER_BYTES + TRAILER_BYTES + (long) ranges.size() * RANGE_BYTES;
        if (length > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("acknowledgement checkpoint is too large: " + length + " bytes");
        }
        byte[] encoded = new byte[(int) length];
        ByteBuffer target = ByteBuffer.wrap(encoded);
        target.putInt(MAGIC);
        target.putInt(deltaBudget(checkpoint) > 0 ? JOURNALED_VERSION : FORMAT_VERSION);
        target.putLong(checkpoint.nextSequence());
        target.putLong(checkpoint.reclaimedThrough());
        target.putInt(ranges.size());
        for (AckRange range : ranges) {
            target.putLong(range.startInclusive());
            target.putLong(range.endExclusive());
        }
        CRC32C crc = new CRC32C();
        crc.update(encoded, 0, encoded.length - TRAILER_BYTES);
        target.putInt((int) crc.getValue());
        return encoded;
    }

    /** Strict decode: any complete invalid delta in a v2 suffix is corruption, not a tail. */
    static AckCheckpoint decode(byte[] encoded, Path source) throws CorruptedLogException {
        return decodeInternal(encoded, source, false).checkpoint();
    }

    /**
     * Recovery decode for the queue-open path. The base snapshot (magic, version, header,
     * range fields and CRC) is validated exactly as strictly as {@link #decode}; only a
     * v2 suffix is treated as a journal that may end in a torn or invalid tail. Records
     * are validated one by one and recovery stops at the first invalid record, keeping
     * every earlier valid delta as the authoritative prefix. The returned
     * {@code validLength} is the byte offset just past the last complete valid record.
     */
    static Decoded decodeForRecovery(byte[] encoded, Path source) throws CorruptedLogException {
        return decodeInternal(encoded, source, true);
    }

    private static Decoded decodeInternal(byte[] encoded, Path source, boolean recoverTail)
            throws CorruptedLogException {
        if (encoded.length < HEADER_BYTES + TRAILER_BYTES) {
            throw corrupted(source, "file is shorter than its fixed header and checksum");
        }
        ByteBuffer input = ByteBuffer.wrap(encoded);
        int magic = input.getInt();
        int version = input.getInt();
        if (magic != MAGIC) {
            throw corrupted(source, "bad magic 0x" + Integer.toHexString(magic));
        }
        if (version != FORMAT_VERSION && version != JOURNALED_VERSION) {
            throw corrupted(source, "unsupported format version " + version);
        }
        long nextSequence = input.getLong();
        long reclaimedThrough = input.getLong();
        int rangeCount = input.getInt();
        long expectedLength = (long) HEADER_BYTES + TRAILER_BYTES + (long) rangeCount * RANGE_BYTES;
        if (rangeCount < 0 || expectedLength > encoded.length
                || (version == FORMAT_VERSION && expectedLength != encoded.length)) {
            throw corrupted(source, "range count " + rangeCount + " does not match " + encoded.length
                    + " bytes");
        }
        int storedCrc = input.getInt((int) expectedLength - TRAILER_BYTES);
        CRC32C crc = new CRC32C();
        crc.update(encoded, 0, (int) expectedLength - TRAILER_BYTES);
        if ((int) crc.getValue() != storedCrc) {
            throw corrupted(source, "CRC-32C mismatch");
        }
        try {
            List<AckRange> ranges = new ArrayList<>(rangeCount);
            for (int index = 0; index < rangeCount; index++) {
                ranges.add(new AckRange(input.getLong(), input.getLong()));
            }
            AckCheckpoint base = new AckCheckpoint(nextSequence, reclaimedThrough, ranges);
            if (version == FORMAT_VERSION) {
                return new Decoded(base, encoded.length, false, false, 0, 0);
            }
            AckRanges merged = new AckRanges();
            merged.addAll(ranges);
            input.position((int) expectedLength);
            // Replay the journal one complete record at a time. A short tail is never a
            // record. For a complete but invalid record, strict decoding fails closed
            // while recovery stops before it so only the verified prefix is retained.
            while (input.remaining() >= DELTA_BYTES) {
                int recordStart = input.position();
                crc.reset();
                crc.update(encoded, recordStart, DELTA_BYTES - TRAILER_BYTES);
                long end = input.getLong();
                long sequence = input.getLong();
                int storedDeltaCrc = input.getInt();
                boolean invalidFields = storedDeltaCrc != (int) crc.getValue() || end < nextSequence
                        || sequence < reclaimedThrough || sequence >= end;
                if (invalidFields || !merged.add(sequence)) {
                    if (!recoverTail) {
                        throw corrupted(source, "invalid acknowledgement delta");
                    }
                    return new Decoded(new AckCheckpoint(nextSequence, reclaimedThrough, merged.ranges()),
                            recordStart, true, true,
                            (recordStart - (int) expectedLength) / DELTA_BYTES,
                            Math.max(256, rangeCount));
                }
                nextSequence = end;
            }
            int validLength = input.position();
            // When recovering, unread bytes (1..19) are a torn final append. Strict
            // decoding historically ignores such a short suffix as well.
            return new Decoded(new AckCheckpoint(nextSequence, reclaimedThrough, merged.ranges()),
                    validLength, validLength < encoded.length, true,
                    (validLength - (int) expectedLength) / DELTA_BYTES,
                    Math.max(256, rangeCount));
        } catch (IllegalArgumentException invalid) {
            throw corrupted(source, invalid.getMessage(), invalid);
        }
    }

    private static void writeFully(FileChannel channel, byte[] bytes, int offset, int length) throws IOException {
        ByteBuffer source = ByteBuffer.wrap(bytes, offset, length);
        while (source.hasRemaining()) {
            channel.write(source);
        }
    }

    /**
     * Directory fsync makes the rename itself durable on POSIX filesystems. Java cannot
     * open a directory as a FileChannel on Windows, where the filesystem journals the
     * same-volume atomic rename instead; other platforms propagate a sync failure.
     */
    static void forceDirectory(Path directory) throws IOException {
        if (File.separatorChar == '\\') {
            return;
        }
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static CorruptedLogException corrupted(Path source, String detail) {
        return new CorruptedLogException("invalid acknowledgement checkpoint " + source.getFileName()
                + ": " + detail);
    }

    private static CorruptedLogException corrupted(Path source, String detail, Throwable cause) {
        return new CorruptedLogException("invalid acknowledgement checkpoint " + source.getFileName()
                + ": " + detail, cause);
    }
}
