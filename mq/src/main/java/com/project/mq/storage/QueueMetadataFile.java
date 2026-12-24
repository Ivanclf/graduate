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
import java.util.Arrays;
import java.util.Optional;
import java.util.zip.CRC32C;

/**
 * The durable declaration and lifecycle side-car. Version 2 stores the same AMQP
 * {@code queue.declare} payload as version 1 plus a persisted {@code hadConsumer} bit.
 * Version-1 files remain readable and conservatively mean "no consumer observed"; a
 * subsequent real consumer atomically rewrites the file as version 2.
 */
final class QueueMetadataFile {

    static final String FILE_NAME = "queue.meta";
    static final String TEMP_FILE_NAME = "queue.meta.tmp";

    private static final int MAGIC = 0x4D514D44; // "MQMD"
    private static final int LEGACY_FORMAT_VERSION = 1;
    private static final int FORMAT_VERSION = 2;
    private static final int LEGACY_HEADER_BYTES = 12;
    private static final int HEADER_BYTES = 13;
    private static final int TRAILER_BYTES = 4;

    private QueueMetadataFile() {
    }

    /** The declaration is compared by {@link QueueDefinition}; lifecycle state is separate. */
    record StoredMetadata(QueueDefinition definition, boolean hadConsumer) {
        StoredMetadata {
            if (definition == null) {
                throw new IllegalArgumentException("definition must not be null");
            }
        }
    }

    static Path path(Path directory) {
        return directory.resolve(FILE_NAME);
    }

    static Path temporaryPath(Path directory) {
        return directory.resolve(TEMP_FILE_NAME);
    }

    static Optional<QueueDefinition> read(Path directory) throws IOException {
        return readMetadata(directory).map(StoredMetadata::definition);
    }

    static Optional<StoredMetadata> readMetadata(Path directory) throws IOException {
        Path file = path(directory);
        byte[] encoded;
        try {
            encoded = Files.readAllBytes(file);
        } catch (NoSuchFileException missing) {
            return Optional.empty();
        }
        return Optional.of(decodeMetadata(encoded, file));
    }

    static void write(Path directory, QueueDefinition definition) throws IOException {
        write(directory, new StoredMetadata(definition, false));
    }

    static void write(Path directory, StoredMetadata metadata) throws IOException {
        byte[] encoded = encode(metadata);
        Path temporary = temporaryPath(directory);
        Path target = path(directory);
        try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.CREATE,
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
        return encode(new StoredMetadata(definition, false));
    }

    static byte[] encode(StoredMetadata metadata) {
        AmqpFrame frame = AmqpCommandCodec.encode(new AmqpCommand.QueueDeclare(1, 0,
                metadata.definition().name(), false, true, metadata.definition().exclusive(),
                metadata.definition().autoDelete(), false, metadata.definition().arguments()));
        byte[] payload = frame.payload();
        ByteBuffer encoded = ByteBuffer.allocate(HEADER_BYTES + payload.length + TRAILER_BYTES);
        encoded.putInt(MAGIC);
        encoded.putInt(FORMAT_VERSION);
        encoded.putInt(payload.length);
        encoded.put((byte) (metadata.hadConsumer() ? 1 : 0));
        encoded.put(payload);
        CRC32C crc = new CRC32C();
        crc.update(encoded.array(), 0, encoded.position());
        encoded.putInt((int) crc.getValue());
        return encoded.array();
    }

    static QueueDefinition decode(byte[] encoded, Path source) throws CorruptedLogException {
        return decodeMetadata(encoded, source).definition();
    }

    static StoredMetadata decodeMetadata(byte[] encoded, Path source) throws CorruptedLogException {
        if (encoded.length < LEGACY_HEADER_BYTES + TRAILER_BYTES) {
            throw corrupted(source, "file is shorter than its fixed header and checksum");
        }
        ByteBuffer input = ByteBuffer.wrap(encoded);
        int magic = input.getInt();
        int version = input.getInt();
        if (magic != MAGIC) {
            throw corrupted(source, "bad magic 0x" + Integer.toHexString(magic));
        }
        if (version != LEGACY_FORMAT_VERSION && version != FORMAT_VERSION) {
            throw corrupted(source, "unsupported format version " + version);
        }
        int payloadLength = input.getInt();
        boolean hadConsumer = false;
        int payloadOffset;
        if (version == LEGACY_FORMAT_VERSION) {
            payloadOffset = LEGACY_HEADER_BYTES;
        } else {
            if (encoded.length < HEADER_BYTES + TRAILER_BYTES) {
                throw corrupted(source, "version-2 file is shorter than its fixed header and checksum");
            }
            int flag = input.get() & 0xFF;
            if (flag != 0 && flag != 1) {
                throw corrupted(source, "had-consumer flag must be 0 or 1, got " + flag);
            }
            hadConsumer = flag == 1;
            payloadOffset = HEADER_BYTES;
        }
        long expectedLength = (long) payloadOffset + payloadLength + TRAILER_BYTES;
        if (payloadLength <= 0 || expectedLength != encoded.length) {
            throw corrupted(source, "payload length " + payloadLength + " does not match "
                    + encoded.length + " bytes");
        }
        int storedCrc = ByteBuffer.wrap(encoded).getInt(encoded.length - TRAILER_BYTES);
        CRC32C crc = new CRC32C();
        crc.update(encoded, 0, encoded.length - TRAILER_BYTES);
        if ((int) crc.getValue() != storedCrc) {
            throw corrupted(source, "CRC-32C mismatch");
        }
        byte[] payload = Arrays.copyOfRange(encoded, payloadOffset, payloadOffset + payloadLength);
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
            QueueDefinition definition = new QueueDefinition(declare.queue(), declare.exclusive(),
                    declare.autoDelete(), declare.arguments());
            return new StoredMetadata(definition, hadConsumer);
        } catch (IllegalArgumentException invalid) {
            throw corrupted(source, invalid.getMessage(), invalid);
        }
    }

    private static CorruptedLogException corrupted(Path source, String detail) {
        return new CorruptedLogException("invalid queue metadata " + source.getFileName() + ": " + detail);
    }

    private static CorruptedLogException corrupted(Path source, String detail, Throwable cause) {
        return new CorruptedLogException("invalid queue metadata " + source.getFileName() + ": " + detail, cause);
    }
}
