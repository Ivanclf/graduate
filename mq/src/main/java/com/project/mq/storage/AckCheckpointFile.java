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
 * The temporary file is never consulted when reopening.</p>
 */
final class AckCheckpointFile {

    static final String FILE_NAME = "ack.checkpoint";
    static final String TEMP_FILE_NAME = "ack.checkpoint.tmp";

    private static final int MAGIC = 0x4D51434B; // "MQCK"
    private static final int FORMAT_VERSION = 1;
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

    static Optional<AckCheckpoint> read(Path directory) throws IOException {
        Path file = path(directory);
        byte[] encoded;
        try {
            encoded = Files.readAllBytes(file);
        } catch (NoSuchFileException missing) {
            return Optional.empty();
        }
        return Optional.of(decode(encoded, file));
    }

    static void write(Path directory, AckCheckpoint checkpoint, CheckpointObserver observer) throws IOException {
        byte[] snapshot = encode(checkpoint);
        Path temporary = temporaryPath(directory);
        Path target = path(directory);
        observer.at(CheckpointStage.BEFORE_TEMP_OPEN);
        try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.CREATE,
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
        target.putInt(FORMAT_VERSION);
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

    static AckCheckpoint decode(byte[] encoded, Path source) throws CorruptedLogException {
        if (encoded.length < HEADER_BYTES + TRAILER_BYTES) {
            throw corrupted(source, "file is shorter than its fixed header and checksum");
        }
        ByteBuffer input = ByteBuffer.wrap(encoded);
        int magic = input.getInt();
        int version = input.getInt();
        if (magic != MAGIC) {
            throw corrupted(source, "bad magic 0x" + Integer.toHexString(magic));
        }
        if (version != FORMAT_VERSION) {
            throw corrupted(source, "unsupported format version " + version);
        }
        long nextSequence = input.getLong();
        long reclaimedThrough = input.getLong();
        int rangeCount = input.getInt();
        long expectedLength = (long) HEADER_BYTES + TRAILER_BYTES + (long) rangeCount * RANGE_BYTES;
        if (rangeCount < 0 || expectedLength != encoded.length) {
            throw corrupted(source, "range count " + rangeCount + " does not match " + encoded.length
                    + " bytes");
        }
        int storedCrc = ByteBuffer.wrap(encoded).getInt(encoded.length - TRAILER_BYTES);
        CRC32C crc = new CRC32C();
        crc.update(encoded, 0, encoded.length - TRAILER_BYTES);
        if ((int) crc.getValue() != storedCrc) {
            throw corrupted(source, "CRC-32C mismatch");
        }
        try {
            List<AckRange> ranges = new ArrayList<>(rangeCount);
            for (int index = 0; index < rangeCount; index++) {
                ranges.add(new AckRange(input.getLong(), input.getLong()));
            }
            return new AckCheckpoint(nextSequence, reclaimedThrough, ranges);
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
