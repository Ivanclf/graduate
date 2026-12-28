package com.project.mq.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.zip.CRC32C;

/**
 * CRC-protected delivery-attempt side-car. Like the acknowledgement checkpoint it is
 * written in full to one temporary, forced, atomically renamed and then published by a
 * directory force on POSIX. A crash leaves only the old or the new complete snapshot.
 */
final class DeliveryCheckpointFile {

    static final String FILE_NAME = "delivery.checkpoint";
    static final String TEMP_FILE_NAME = "delivery.checkpoint.tmp";

    private static final int MAGIC = 0x4D51444C; // "MQDL"
    private static final int FORMAT_VERSION = 1;
    private static final int HEADER_BYTES = 20;
    private static final int TRAILER_BYTES = 4;
    private static final int RANGE_BYTES = 16;

    private DeliveryCheckpointFile() {
    }

    static Path path(Path directory) {
        return directory.resolve(FILE_NAME);
    }

    static Path temporaryPath(Path directory) {
        return directory.resolve(TEMP_FILE_NAME);
    }

    static Optional<DeliveryCheckpoint> read(Path directory) throws IOException {
        Path file = path(directory);
        byte[] encoded;
        try {
            encoded = StorageFiles.readAllBytes(file);
        } catch (NoSuchFileException missing) {
            return Optional.empty();
        }
        return Optional.of(decode(encoded, file));
    }

    static int write(Path directory, DeliveryCheckpoint checkpoint) throws IOException {
        byte[] snapshot = encode(checkpoint);
        Path temporary = temporaryPath(directory);
        Path target = path(directory);
        try (FileChannel channel = StorageFiles.open(temporary, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            writeFully(channel, snapshot);
            channel.force(true);
        }
        try {
            Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException unsupported) {
            throw new IOException("atomic replacement is required for delivery checkpoint " + target,
                    unsupported);
        }
        AckCheckpointFile.forceDirectory(directory);
        return snapshot.length;
    }

    static byte[] encode(DeliveryCheckpoint checkpoint) {
        List<AckRange> ranges = checkpoint.deliveryAttempts();
        long length = (long) HEADER_BYTES + TRAILER_BYTES + (long) ranges.size() * RANGE_BYTES;
        if (length > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("delivery checkpoint is too large: " + length + " bytes");
        }
        byte[] encoded = new byte[(int) length];
        ByteBuffer target = ByteBuffer.wrap(encoded);
        target.putInt(MAGIC);
        target.putInt(FORMAT_VERSION);
        target.putLong(checkpoint.nextSequence());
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

    static DeliveryCheckpoint decode(byte[] encoded, Path source) throws CorruptedLogException {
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
            return new DeliveryCheckpoint(nextSequence, ranges);
        } catch (IllegalArgumentException invalid) {
            throw corrupted(source, invalid.getMessage(), invalid);
        }
    }

    private static void writeFully(FileChannel channel, byte[] bytes) throws IOException {
        ByteBuffer source = ByteBuffer.wrap(bytes);
        while (source.hasRemaining()) {
            channel.write(source);
        }
    }

    private static CorruptedLogException corrupted(Path source, String detail) {
        return new CorruptedLogException("invalid delivery checkpoint " + source.getFileName()
                + ": " + detail);
    }

    private static CorruptedLogException corrupted(Path source, String detail, Throwable cause) {
        return new CorruptedLogException("invalid delivery checkpoint " + source.getFileName()
                + ": " + detail, cause);
    }
}
