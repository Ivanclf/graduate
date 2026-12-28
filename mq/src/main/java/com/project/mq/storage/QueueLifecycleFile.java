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
import java.util.zip.CRC32C;

/**
 * Queue lifecycle facts that do not belong in the AMQP declaration payload or its stable
 * version-1 wire format. Keeping this side-car separate preserves forward/backward
 * readability of {@code queue.meta} and lets older binaries ignore it.
 */
final class QueueLifecycleFile {
    static final String FILE_NAME = "queue.lifecycle";
    private static final String TEMP_FILE_NAME = "queue.lifecycle.tmp";
    private static final int MAGIC = 0x4D514C43; // "MQLC"
    private static final int FORMAT_VERSION = 1;
    private static final int ENCODED_BYTES = 4 + 4 + 1 + 4;

    private QueueLifecycleFile() {
    }

    static Path path(Path directory) {
        return directory.resolve(FILE_NAME);
    }

    static Path temporaryPath(Path directory) {
        return directory.resolve(TEMP_FILE_NAME);
    }

    static boolean hadConsumer(Path directory) throws IOException {
        byte[] encoded;
        try {
            encoded = StorageFiles.readAllBytes(path(directory));
        } catch (NoSuchFileException missing) {
            return false;
        }
        if (encoded.length != ENCODED_BYTES) {
            throw corrupted(directory, "length " + encoded.length + " must be " + ENCODED_BYTES);
        }
        ByteBuffer input = ByteBuffer.wrap(encoded);
        int magic = input.getInt();
        int version = input.getInt();
        int consumed = input.get() & 0xFF;
        if (magic != MAGIC || version != FORMAT_VERSION || consumed != 1) {
            throw corrupted(directory, "bad magic/version/flag " + Integer.toHexString(magic)
                    + "/" + version + "/" + consumed);
        }
        int storedCrc = ByteBuffer.wrap(encoded).getInt(ENCODED_BYTES - 4);
        CRC32C crc = new CRC32C();
        crc.update(encoded, 0, ENCODED_BYTES - 4);
        if ((int) crc.getValue() != storedCrc) {
            throw corrupted(directory, "CRC-32C mismatch");
        }
        return true;
    }

    static void writeHadConsumer(Path directory) throws IOException {
        // Validate an existing image, then always rewrite and re-force both the file and
        // its directory entry. A previous call may have published the rename before the
        // directory force failed; an early return would treat that visible-but-not-forced
        // state as durable and never retry the barrier.
        hadConsumer(directory);
        ByteBuffer encoded = ByteBuffer.allocate(ENCODED_BYTES);
        encoded.putInt(MAGIC);
        encoded.putInt(FORMAT_VERSION);
        encoded.put((byte) 1);
        CRC32C crc = new CRC32C();
        crc.update(encoded.array(), 0, encoded.position());
        encoded.putInt((int) crc.getValue());
        Path temporary = temporaryPath(directory);
        Path target = path(directory);
        try (FileChannel channel = StorageFiles.open(temporary, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            ByteBuffer source = ByteBuffer.wrap(encoded.array());
            while (source.hasRemaining()) {
                channel.write(source);
            }
            channel.force(true);
        }
        try {
            Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException unsupported) {
            throw new IOException("atomic replacement is required for queue lifecycle " + target, unsupported);
        }
        AckCheckpointFile.forceDirectory(directory);
    }

    private static CorruptedLogException corrupted(Path directory, String detail) {
        return new CorruptedLogException("invalid queue lifecycle " + directory.getFileName() + ": " + detail);
    }
}
