package com.project.mq.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommandCodec;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32C;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LogStoreDurableMetadataTest {

    @TempDir
    Path tempDir;

    @Test
    void durableDefinitionSurvivesReopenWithArgumentsAndFlagsWithoutOpeningTheLog() throws Exception {
        Path root = tempDir.resolve("metadata-roundtrip");
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("enabled", true);
        nested.put("label", "nested-value");
        nested.put("count", 7L);
        Map<String, Object> arguments = new LinkedHashMap<>();
        arguments.put("x-max-length", 10L);
        arguments.put("x-custom", Map.copyOf(nested));
        arguments.put("x-ratio", 3);
        QueueDefinition definition = new QueueDefinition("订单.events", false, false, arguments);

        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            assertTrue(store.durableQueueDefinitions().isEmpty());
            store.registerDurableQueue(definition);
            assertEquals(List.of(definition), store.durableQueueDefinitions());
            Path directory = store.queueDirectory(definition.name());
            assertTrue(Files.isRegularFile(directory.resolve(QueueMetadataFile.FILE_NAME)));
            assertFalse(Files.exists(directory.resolve(QueueMetadataFile.TEMP_FILE_NAME)));
            assertFalse(Files.exists(directory.resolve(".lock")),
                    "registering metadata must not open a queue writer as a side effect");
        }

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            assertEquals(List.of(definition), reopened.durableQueueDefinitions());
            reopened.registerDurableQueue(definition);
            assertEquals(List.of(definition), reopened.durableQueueDefinitions(),
                    "re-registering the exact same durable declaration is idempotent");
        }
    }

    @Test
    void conflictingOrCorruptMetadataFailsClosedInsteadOfAdoptingAnotherGeneration() throws Exception {
        Path root = tempDir.resolve("metadata-corruption");
        QueueDefinition definition = new QueueDefinition("jobs", false, false, Map.of("x-queue-type", "classic"));
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            store.registerDurableQueue(definition);
            assertThrows(CorruptedLogException.class, () -> store.registerDurableQueue(
                    new QueueDefinition("jobs", true, false, Map.of())),
                    "a cached durable declaration cannot silently change its recovered attributes");

            Path metadata = store.queueDirectory("jobs").resolve(QueueMetadataFile.FILE_NAME);
            byte[] encoded = Files.readAllBytes(metadata);
            encoded[encoded.length - 1] ^= 0x3C;
            Files.write(metadata, encoded);
            CorruptedLogException damaged = assertThrows(CorruptedLogException.class,
                    store::durableQueueDefinitions);
            assertTrue(damaged.getMessage().contains("invalid queue metadata"), damaged.getMessage());
            Files.write(metadata, java.util.Arrays.copyOf(encoded, encoded.length - 1));
            assertThrows(CorruptedLogException.class, store::durableQueueDefinitions);
        }
    }

    @Test
    void metadataCopiedUnderANonMatchingHashDirectoryIsRejected() throws Exception {
        Path root = tempDir.resolve("metadata-misplaced");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            QueueDefinition definition = new QueueDefinition("real.queue", false, false, Map.of());
            store.registerDurableQueue(definition);
            Path source = store.queueDirectory(definition.name()).resolve(QueueMetadataFile.FILE_NAME);
            Path wrongDirectory = store.queueDirectory("other.queue");
            Files.createDirectories(wrongDirectory);
            Files.copy(source, wrongDirectory.resolve(QueueMetadataFile.FILE_NAME));
            CorruptedLogException misplaced = assertThrows(CorruptedLogException.class,
                    store::durableQueueDefinitions);
            assertTrue(misplaced.getMessage().contains("does not match"), misplaced.getMessage());
        }
    }

    @Test
    void temporaryQueueMetadataIsIgnoredWhileThePreviousAuthoritativeFileSurvives() throws Exception {
        Path root = tempDir.resolve("metadata-temp");
        QueueDefinition definition = new QueueDefinition("stable.queue", false, false, Map.of());
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            store.registerDurableQueue(definition);
            Files.write(store.queueDirectory(definition.name()).resolve(QueueMetadataFile.TEMP_FILE_NAME),
                    new byte[]{9, 8, 7});
            assertEquals(List.of(definition), store.durableQueueDefinitions());
        }
    }

    @Test
    void pendingDeletionIsFinishedInsteadOfResurrectingTheQueueOnRecoveryScan() throws Exception {
        Path root = tempDir.resolve("metadata-pending-delete");
        QueueDefinition definition = new QueueDefinition("deleted.queue", false, false, Map.of());
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            store.registerDurableQueue(definition);
            Path directory = store.queueDirectory(definition.name());
            Files.writeString(directory.resolve("unfinished.log"), "orphaned generation");
            Files.writeString(directory.resolve(LogStore.DELETION_MARKER), "tombstone");
            assertEquals(List.of(), store.durableQueueDefinitions(),
                    "a durable queue whose deletion already wrote its tombstone must not recover");
            try (var files = Files.list(directory)) {
                assertEquals(List.of(".lock"), files.map(path -> path.getFileName().toString()).toList(),
                        "pending deletion finishes only with the lock inode retained");
            }

            // Even if metadata was unlinked before a crash, the tombstone alone is enough
            // to authorize completion when the hash directory is scanned at startup.
            Files.writeString(directory.resolve("unfinished.log"), "orphaned generation");
            Files.writeString(directory.resolve(LogStore.DELETION_MARKER), "tombstone");
            assertEquals(List.of(), store.durableQueueDefinitions());
            try (var files = Files.list(directory)) {
                assertEquals(List.of(".lock"), files.map(path -> path.getFileName().toString()).toList());
            }

            // The public registration path also finishes a tombstone instead of
            // returning success while leaving a stale marker for the next scan.
            Files.writeString(directory.resolve("orphaned.log"), "old");
            Files.writeString(directory.resolve(LogStore.DELETION_MARKER), "tombstone");
            store.registerDurableQueue(definition);
            assertEquals(List.of(definition), store.durableQueueDefinitions());
            assertFalse(Files.exists(directory.resolve("orphaned.log")));
            assertFalse(Files.exists(directory.resolve(LogStore.DELETION_MARKER)));
        }
    }

    @Test
    void nonEmptyLegacyLogWithoutMetadataIsRejectedInsteadOfAdoptedByANewDeclaration() throws Exception {
        Path root = tempDir.resolve("legacy-no-metadata");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            QueueLog legacy = store.openQueue("legacy.orders");
            legacy.append(message("old-consumed"));
            legacy.append(message("old-pending"));
            legacy.acknowledge(0);

            CorruptedLogException scan = assertThrows(CorruptedLogException.class,
                    store::durableQueueDefinitions);
            assertTrue(scan.getMessage().contains("queue.meta is missing"), scan.getMessage());
            assertThrows(CorruptedLogException.class, () -> store.registerDurableQueue(
                    new QueueDefinition("legacy.orders", false, false, Map.of())));
            assertFalse(Files.exists(store.queueDirectory("legacy.orders").resolve(QueueMetadataFile.FILE_NAME)));
            assertEquals(2, legacy.nextSequence());
            assertFalse(legacy.isAcknowledged(1), "the legacy unacked message remains untouched and unclaimed");
            assertTrue(legacy.isAcknowledged(0));
        }

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            assertThrows(CorruptedLogException.class, reopened::durableQueueDefinitions);
            assertThrows(CorruptedLogException.class, () -> reopened.registerDurableQueue(
                    new QueueDefinition("legacy.orders", true, true, Map.of())));
            QueueLog untouched = reopened.openQueue("legacy.orders");
            assertEquals(2, untouched.nextSequence());
            assertEquals("old-pending", new String(untouched.read(1).orElseThrow().content().body(),
                    StandardCharsets.UTF_8));
            assertFalse(Files.exists(reopened.queueDirectory("legacy.orders").resolve(QueueMetadataFile.FILE_NAME)));
        }
    }

    @Test
    void emptyLegacyDirectoryWithOnlyItsLockCanBeAdoptedByARealDeclaration() throws Exception {
        Path root = tempDir.resolve("legacy-empty-directory");
        QueueDefinition definition = new QueueDefinition("fresh.after.upgrade", false, false, Map.of());
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            store.openQueue("fresh.after.upgrade");
            assertTrue(store.durableQueueDefinitions().isEmpty(),
                    "a lock-only directory contains no data that could be mixed with a new generation");
            store.registerDurableQueue(definition);
            assertEquals(List.of(definition), store.durableQueueDefinitions());
        }
        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            assertEquals(List.of(definition), reopened.durableQueueDefinitions());
        }
    }

    @Test
    void durableAutoDeleteLifecycleFlagRoundTripsWithoutChangingDeclarationIdentity() throws Exception {
        Path root = tempDir.resolve("auto-delete-lifecycle");
        QueueDefinition definition = new QueueDefinition("work.auto", false, true, Map.of("x-tag", "v1"));
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            store.registerDurableQueue(definition);
            assertFalse(store.durableQueueHadConsumer(definition.name()));
            store.markDurableQueueHadConsumer(definition.name());
            assertTrue(store.durableQueueHadConsumer(definition.name()));
            assertEquals(List.of(definition), store.durableQueueDefinitions(),
                    "the lifecycle bit is not part of declaration equivalence");
            store.registerDurableQueue(definition);
            assertTrue(store.durableQueueHadConsumer(definition.name()));
        }
        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            assertTrue(reopened.durableQueueHadConsumer(definition.name()));
            assertEquals(List.of(definition), reopened.durableQueueDefinitions());
        }
    }

    @Test
    void openQueueDoesNotReturnACachedInstanceThatWasClosedDirectly() throws Exception {
        Path root = tempDir.resolve("closed-cache");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            QueueLog first = store.openQueue("orders");
            assertEquals(0, first.append(message("one")));
            first.close();

            QueueLog reopened = store.openQueue("orders");
            assertNotSame(first, reopened);
            assertEquals(1, reopened.nextSequence());
            assertEquals(1, reopened.append(message("two")));
            reopened.forceData();
        }
    }

    @Test
    void versionOneMetadataRemainsByteIdenticalWhenTheLifecycleSidecarIsWritten() throws Exception {
        Path root = tempDir.resolve("v1-compatible");
        QueueDefinition definition = new QueueDefinition("legacy.auto", false, true, Map.of("x-tag", "old"));
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            Path directory = store.queueDirectory(definition.name());
            Files.createDirectories(directory);
            byte[] payload = AmqpCommandCodec.encode(new AmqpCommand.QueueDeclare(1, 0,
                    definition.name(), false, true, definition.exclusive(), definition.autoDelete(),
                    false, definition.arguments())).payload();
            ByteBuffer encoded = ByteBuffer.allocate(12 + payload.length + 4);
            encoded.putInt(0x4D514D44);
            encoded.putInt(1);
            encoded.putInt(payload.length);
            encoded.put(payload);
            CRC32C crc = new CRC32C();
            crc.update(encoded.array(), 0, encoded.position());
            encoded.putInt((int) crc.getValue());
            Files.write(directory.resolve(QueueMetadataFile.FILE_NAME), encoded.array());
            byte[] originalMetadata = encoded.array();

            assertEquals(List.of(definition), store.durableQueueDefinitions());
            assertFalse(store.durableQueueHadConsumer(definition.name()));
            store.markDurableQueueHadConsumer(definition.name());
            assertTrue(store.durableQueueHadConsumer(definition.name()));
            assertArrayEquals(originalMetadata, Files.readAllBytes(
                    directory.resolve(QueueMetadataFile.FILE_NAME)),
                    "the stable version-1 declaration file must remain readable by older binaries");
            assertTrue(Files.isRegularFile(directory.resolve(QueueLifecycleFile.FILE_NAME)));
        }
    }

    private static MessageContent message(String value) {
        byte[] body = value.getBytes(StandardCharsets.UTF_8);
        byte[] header = ByteBuffer.allocate(15)
                .putShort((short) 60)
                .putShort((short) 0)
                .putLong(body.length)
                .putShort((short) 0x1000)
                .put((byte) 2)
                .array();
        return new MessageContent(List.of(new AmqpFrame(AmqpFrameType.HEADER, 1, header),
                new AmqpFrame(AmqpFrameType.BODY, 1, body)));
    }
}
