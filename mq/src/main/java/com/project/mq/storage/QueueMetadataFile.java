package com.project.mq.storage;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;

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
 * The durable declaration side-car. Its payload is the same AMQP {@code queue.declare}
 * method shape the broker accepts, wrapped with a version, exact length and CRC-32C.
 * The file is installed by a temp-file force and same-directory atomic rename.
 */
final class QueueMetadataFile {

    static final String FILE_NAME = "queue.meta";
    static final String TEMP_FILE_NAME = "queue.meta.tmp";

    private static final int MAGIC = 0x4D514D44; // "MQMD"
    private static final int FORMAT_VERSION = 1;
    private static final int HEADER_BYTES = 12;
    private static final int TRAILER_BYTES = 4;

    private QueueMetadataFile() {
    }

    static Path path(Path directory) {
        return directory.resolve(FILE_NAME);
    }

    static Path temporaryPath(Path directory) {
        return directory.resolve(TEMP_FILE_NAME);
    }

    static Optional<QueueDefinition> read(Path directory) throws IOException {
        Path file = path(directory);
        byte[] encoded;
        try {
            encoded = StorageFiles.readAllBytes(file);
        } catch (NoSuchFileException missing) {
            return Optional.empty();
        }
        return Optional.of(decode(encoded, file));
    }

    static void write(Path directory, QueueDefinition definition) throws IOException {
        byte[] encoded = encode(definition);
        Path temporary = temporaryPath(directory);
        Path target = path(directory);
        try (FileChannel channel = StorageFiles.open(temporary, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            ByteBuffer source = ByteBuffer.wrap(encoded);
            while (source.hasRemaining()) {
                channel.write(source);
            }
            channel.force(true);
        }
        try {
            Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException unsupported) {
            throw new IOException("atomic replacement is required for queue metadata " + target,
                    unsupported);
        }
        AckCheckpointFile.forceDirectory(directory);
    }

    static byte[] encode(QueueDefinition definition) {
        AmqpFrame frame = AmqpCommandCodec.encode(new AmqpCommand.QueueDeclare(1, 0,
                definition.name(), false, true, definition.exclusive(), definition.autoDelete(),
                false, definition.arguments()));
        byte[] payload = frame.payload();
        ByteBuffer encoded = ByteBuffer.allocate(HEADER_BYTES + payload.length + TRAILER_BYTES);
        encoded.putInt(MAGIC);
        encoded.putInt(FORMAT_VERSION);
        encoded.putInt(payload.length);
        encoded.put(payload);
        CRC32C crc = new CRC32C();
        crc.update(encoded.array(), 0, encoded.position());
        encoded.putInt((int) crc.getValue());
        return encoded.array();
    }

    static QueueDefinition decode(byte[] encoded, Path source) throws CorruptedLogException {
        if (encoded.length < HEADER_BYTES + TRAILER_BYTES) {
            throw corrupted(source, "file is shorter than its fixed header and checksum");
        }
        ByteBuffer input = ByteBuffer.wrap(encoded);
        int magic = input.getInt();
        int version = input.getInt();
        int payloadLength = input.getInt();
        if (magic != MAGIC) {
            throw corrupted(source, "bad magic 0x" + Integer.toHexString(magic));
        }
        if (version != FORMAT_VERSION) {
            throw corrupted(source, "unsupported format version " + version);
        }
        if (payloadLength <= 0 || (long) HEADER_BYTES + payloadLength + TRAILER_BYTES != encoded.length) {
            throw corrupted(source, "payload length " + payloadLength + " does not match "
                    + encoded.length + " bytes");
        }
        int storedCrc = ByteBuffer.wrap(encoded).getInt(encoded.length - TRAILER_BYTES);
        CRC32C crc = new CRC32C();
        crc.update(encoded, 0, encoded.length - TRAILER_BYTES);
        if ((int) crc.getValue() != storedCrc) {
            throw corrupted(source, "CRC-32C mismatch");
        }
        byte[] payload = new byte[payloadLength];
        input.get(payload);
        AmqpCommand command;
        try {
            command = AmqpCommandCodec.decode(new AmqpFrame(AmqpFrameType.METHOD, 1, payload));
        } catch (RuntimeException invalid) {
            throw corrupted(source, "payload is not a valid queue.declare method", invalid);
        }
        if (!(command instanceof AmqpCommand.QueueDeclare declare)
                || declare.channel() != 1 || declare.ticket() != 0
                || declare.passive() || !declare.durable() || declare.noWait()
                || declare.queue().isEmpty()) {
            throw corrupted(source, "payload is not a named, non-passive, durable queue declaration");
        }
        try {
            return new QueueDefinition(declare.queue(), declare.exclusive(), declare.autoDelete(),
                    declare.arguments());
        } catch (IllegalArgumentException invalid) {
            throw corrupted(source, invalid.getMessage(), invalid);
        }
    }

    private static CorruptedLogException corrupted(Path source, String detail) {
        return new CorruptedLogException("invalid queue metadata " + source.getFileName() + ": " + detail);
    }

    private static CorruptedLogException corrupted(Path source, String detail, Throwable cause) {
        return new CorruptedLogException("invalid queue metadata " + source.getFileName() + ": " + detail,
                cause);
    }
}
