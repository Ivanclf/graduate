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
import java.util.Optional;
import java.util.zip.CRC32C;

/**
 * CRC-protected lower bound on the recoverable log end for publisher confirms.
 *
 * <p>A complete temporary snapshot is forced, atomically renamed and followed by a
 * directory force on POSIX. A crash leaves either the old or the new complete lower
 * bound. Only a genuinely missing file means that no durable end was recorded.</p>
 */
final class DurableEndCheckpointFile {
    static final String FILE_NAME = "durable-end.checkpoint";
    static final String TEMP_FILE_NAME = "durable-end.checkpoint.tmp";

    private static final int MAGIC = 0x4D514445; // "MQDE"
    private static final int FORMAT_VERSION = 1;
    private static final int ENCODED_BYTES = 4 + 4 + 8 + 4;

    private DurableEndCheckpointFile() {
    }

    static Path path(Path directory) {
        return directory.resolve(FILE_NAME);
    }

    static Path temporaryPath(Path directory) {
        return directory.resolve(TEMP_FILE_NAME);
    }

    static Optional<DurableEndCheckpoint> read(Path directory) throws IOException {
        Path file = path(directory);
        byte[] encoded;
        try {
            encoded = StorageFiles.readAllBytes(file);
        } catch (NoSuchFileException missing) {
            return Optional.empty();
        }
        return Optional.of(decode(encoded, file));
    }

    static void write(Path directory, DurableEndCheckpoint checkpoint) throws IOException {
        byte[] snapshot = encode(checkpoint);
        Path temporary = temporaryPath(directory);
        Path target = path(directory);
        try (FileChannel channel = StorageFiles.open(temporary, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            ByteBuffer source = ByteBuffer.wrap(snapshot);
            while (source.hasRemaining()) {
                channel.write(source);
            }
            channel.force(true);
        }
        try {
            Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException unsupported) {
            throw new IOException("atomic replacement is required for durable end checkpoint " + target,
                    unsupported);
        }
        AckCheckpointFile.forceDirectory(directory);
    }

    static byte[] encode(DurableEndCheckpoint checkpoint) {
        ByteBuffer encoded = ByteBuffer.allocate(ENCODED_BYTES);
        encoded.putInt(MAGIC);
        encoded.putInt(FORMAT_VERSION);
        encoded.putLong(checkpoint.nextSequence());
        CRC32C crc = new CRC32C();
        crc.update(encoded.array(), 0, encoded.position());
        encoded.putInt((int) crc.getValue());
        return encoded.array();
    }

    static DurableEndCheckpoint decode(byte[] encoded, Path source) throws CorruptedLogException {
        if (encoded.length != ENCODED_BYTES) {
            throw corrupted(source, "file length " + encoded.length + " must be " + ENCODED_BYTES + " bytes");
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
        int storedCrc = ByteBuffer.wrap(encoded).getInt(ENCODED_BYTES - 4);
        CRC32C crc = new CRC32C();
        crc.update(encoded, 0, ENCODED_BYTES - 4);
        if ((int) crc.getValue() != storedCrc) {
            throw corrupted(source, "CRC-32C mismatch");
        }
        try {
            return new DurableEndCheckpoint(nextSequence);
        } catch (IllegalArgumentException invalid) {
            throw corrupted(source, invalid.getMessage(), invalid);
        }
    }

    private static CorruptedLogException corrupted(Path source, String detail) {
        return new CorruptedLogException("invalid durable end checkpoint " + source.getFileName()
                + ": " + detail);
    }

    private static CorruptedLogException corrupted(Path source, String detail, Throwable cause) {
        return new CorruptedLogException("invalid durable end checkpoint " + source.getFileName()
                + ": " + detail, cause);
    }
}
