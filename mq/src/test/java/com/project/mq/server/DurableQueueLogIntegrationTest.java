package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.QueueDelete;
import com.project.mq.protocol.AmqpChannelException;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpProtocolException;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import com.project.mq.storage.MessageContent;
import com.project.mq.storage.QueueLog;
import com.project.mq.storage.StoredMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DurableQueueLogIntegrationTest {

    @TempDir
    Path tempDir;

    @Test
    void durableQueueAppendsPersistentCompletedPublishesAsOriginalContentFrames() throws Exception {
        List<MessageContent> expected = new ArrayList<>();
        byte[] body = pattern(140);
        byte[] header = header(body.length, "application/octet-stream", 2);
        List<byte[]> chunks = List.of(
                Arrays.copyOfRange(body, 0, 7),
                Arrays.copyOfRange(body, 7, 99),
                Arrays.copyOfRange(body, 99, body.length));
        expected.add(message(1, header, chunks));
        expected.add(message(1, header(0, "application/json", 2), List.of()));

        Path root = tempDir.resolve("persistent-orders");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, new RecordingSink());
            broker.declare(session, declare("orders", true));

            for (MessageContent content : expected) {
                publish(broker, session, "orders", content);
            }
            QueueLog live = store.openQueue("orders");
            assertEquals(2, live.nextSequence());
            assertEquals(expected.get(0), live.read(0).orElseThrow().content());
            assertEquals(expected.get(1), live.read(1).orElseThrow().content());

            // Same durable queue, but delivery-mode 1 is transient and must stay memory-only.
            publish(broker, session, "orders", message(1, header(body.length, "application/octet-stream", 1),
                    List.of(body)));
            // Durable message on a non-durable queue must stay memory-only as well.
            broker.declare(session, declare("scratch", false));
            publish(broker, session, "scratch", message(1, header(3, null, 2), List.of(bytes("tmp"))));
            // A persistent message whose route does not exist cannot enter any queue log.
            publish(broker, session, "missing", message(1, header(3, null, 2), List.of(bytes("tmp"))));

            assertEquals(2, live.nextSequence(), "only persistent messages in durable queues are appended");
            assertEquals(List.of("orders"), queueNames(root),
                    "transient queues must not create a persistent per-queue directory");
        }

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            QueueLog log = reopened.openQueue("orders");
            assertEquals(2, log.recoveryReport().messages());
            assertEquals(2, log.nextSequence());
            for (int seq = 0; seq < expected.size(); seq++) {
                StoredMessage stored = log.read(seq).orElseThrow();
                assertEquals(seq, stored.sequence());
                assertEquals(expected.get(seq), stored.content());
                assertArrayEquals(expected.get(seq).headerPayload(), stored.content().headerPayload());
                assertArrayEquals(expected.get(seq).body(), stored.content().body(),
                        "session METHOD frames are absent; HEADER, properties and BODY chunks survive");
            }
            assertTrue(log.read(2).isEmpty());
        }
    }

    @Test
    void twoDurableQueuesOwnSeparateLogsAndSequenceSpaces() throws Exception {
        Path root = tempDir.resolve("two-queues");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            AmqpBroker.ChannelSession first = broker.openChannel(1, 1, new RecordingSink());
            AmqpBroker.ChannelSession second = broker.openChannel(1, 2, new RecordingSink());
            broker.declare(first, declare("alpha", true));
            broker.declare(second, declare("beta", true));
            publish(broker, first, "alpha", message(1, header(1, null, 2), List.of(bytes("a"))));
            publish(broker, second, "beta", message(2, header(2, null, 2), List.of(bytes("bb"))));
            publish(broker, first, "alpha", message(1, header(1, null, 2), List.of(bytes("c"))));

            assertEquals(2, store.openQueue("alpha").nextSequence());
            assertEquals(1, store.openQueue("beta").nextSequence());
            assertEquals(List.of("alpha", "beta"), queueNames(root));
        }
        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            QueueLog alpha = reopened.openQueue("alpha");
            QueueLog beta = reopened.openQueue("beta");
            assertEquals(List.of(0L, 1L), List.of(alpha.read(0).orElseThrow().sequence(),
                    alpha.read(1).orElseThrow().sequence()));
            assertEquals("bb", new String(beta.read(0).orElseThrow().content().body(), StandardCharsets.UTF_8));
            assertEquals(2, alpha.segments().get(0).messageCount());
            assertEquals(1, beta.segments().get(0).messageCount());
            assertTrue(beta.read(1).isEmpty());
        }
    }

    @Test
    void contentHeaderExposesOnlyDeliveryModePersistentAsPersistent() {
        assertTrue(AmqpContentHeader.parse(header(0, null, 2)).isPersistent());
        assertFalse(AmqpContentHeader.parse(header(0, null, 1)).isPersistent());
        assertFalse(AmqpContentHeader.parse(header(0, null, null)).isPersistent());
        assertFalse(AmqpContentHeader.parse(header(0, "text/plain", 3)).isPersistent(),
                "an unknown value is not the AMQP persistent enum value 2");
    }

    @Test
    void defaultInMemoryPathDoesNotRetainOriginalFramesForPersistentFlags() throws Exception {
        AmqpServerProperties properties = properties();
        properties.setMaxMessageSize(64);
        AmqpBroker broker = new AmqpBroker(properties);
        AmqpBroker.ChannelSession session = broker.openChannel(1, 1, new RecordingSink());
        broker.declare(session, declare("memory-only", true));
        broker.publishStart(session, new BasicPublish(1, 0, "", "memory-only", false, false));
        broker.receiveHeader(session, AmqpContentHeader.parse(header(1, null, 2)));
        for (int i = 0; i < 100; i++) {
            broker.receiveBody(session, new byte[0]);
        }
        assertTrue(retainedFrames(session).isEmpty(),
                "without a configured log there is no reason to retain a second copy of content frames");
        broker.receiveBody(session, new byte[]{42});
        assertTrue(retainedFrames(session).isEmpty());
    }

    @Test
    void transientMessageDoesNotRetainOriginalFramesEvenWhenStorageIsConfigured() throws Exception {
        try (LogStore store = new LogStore(tempDir.resolve("no-capture"), LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, new RecordingSink());
            broker.declare(session, declare("durable-target", true));
            broker.publishStart(session, new BasicPublish(1, 0, "", "durable-target", false, false));
            broker.receiveHeader(session, AmqpContentHeader.parse(header(1, null, 1)));
            for (int i = 0; i < 100; i++) {
                broker.receiveBody(session, new byte[0]);
            }
            assertTrue(retainedFrames(session).isEmpty(),
                    "a transient message must not pay log-frame capture memory");
            broker.receiveBody(session, new byte[]{42});
            assertTrue(retainedFrames(session).isEmpty());
        }
    }

    @Test
    void targetBecomingDurableAfterTheHeaderStillLogsTheInFlightPersistentMessage() throws Exception {
        try (LogStore store = new LogStore(tempDir.resolve("late-durable"), LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            AmqpBroker.ChannelSession publisher = broker.openChannel(1, 1, new RecordingSink());
            AmqpBroker.ChannelSession declarer = broker.openChannel(1, 2, new RecordingSink());
            broker.publishStart(publisher, new BasicPublish(1, 0, "", "late", false, false));
            broker.receiveHeader(publisher, AmqpContentHeader.parse(header(1, null, 2)));

            broker.declare(declarer, new QueueDeclare(2, 0, "late", false, true, false, false, false, Map.of()));
            broker.receiveBody(publisher, new byte[]{7});

            QueueLog log = store.openQueue("late");
            assertEquals(1, log.nextSequence(), "persistent message must not miss logging because its route changed");
            assertEquals(message(1, header(1, null, 2), List.of(new byte[]{7})),
                    log.read(0).orElseThrow().content());

            broker.declare(declarer, declare("flip", false));
            broker.publishStart(publisher, new BasicPublish(1, 0, "", "flip", false, false));
            broker.receiveHeader(publisher, AmqpContentHeader.parse(header(1, null, 2)));
            broker.delete(declarer, new QueueDelete(2, 0, "flip", false, false, false));
            broker.declare(declarer, new QueueDeclare(2, 0, "flip", false, true, false, false, false, Map.of()));
            broker.receiveBody(publisher, new byte[]{9});

            QueueLog replaced = store.openQueue("flip");
            assertEquals(1, replaced.nextSequence(),
                    "a transient-to-durable delete/redeclare before BODY must not lose capture");
            assertEquals(message(1, header(1, null, 2), List.of(new byte[]{9})),
                    replaced.read(0).orElseThrow().content());
        }
    }

    @Test
    void durableQueueFrameCaptureIsBoundedAndConnectionCloseReleasesItsReservation() throws Exception {
        LogConfig storageConfig = new LogConfig(4096, 128, 9000);
        try (LogStore store = new LogStore(tempDir.resolve("bounded-capture"), storageConfig)) {
            AmqpServerProperties properties = properties();
            properties.setMaxMessageSize(64);
            properties.setFrameMax(8192);
            AmqpBroker broker = new AmqpBroker(properties, store);
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, new RecordingSink());
            broker.declare(session, declare("persistent-bound", true));
            broker.publishStart(session, new BasicPublish(1, 0, "", "persistent-bound", false, false));
            broker.receiveHeader(session, AmqpContentHeader.parse(header(1, null, 2)));

            AmqpProtocolException exhausted = null;
            for (int i = 0; i < 1_000 && exhausted == null; i++) {
                try {
                    broker.receiveBody(session, new byte[0]);
                } catch (AmqpProtocolException expected) {
                    exhausted = expected;
                }
            }
            assertNotNull(exhausted, "zero-length BODY frames must still be charged to a finite capture budget");
            assertEquals(AmqpConstants.REPLY_RESOURCE_ERROR, exhausted.replyCode());
            assertTrue(exhausted.replyText().contains("in-flight"), exhausted.replyText());
            assertTrue(retainedFrames(session).size() < 200, "charged object retention must remain bounded");

            broker.connectionClosed(1);
            assertTrue(((Map<?, ?>) field(broker, "pendingByConnection")).isEmpty(),
                    "connection cleanup must release captured-frame accounting as well as body bytes");
        }
    }

    @Test
    void storageSettingsRejectABatchLimitThatCannotFitTheConfiguredMaximumMessage() {
        AmqpServerProperties properties = properties();
        properties.setStorageDirectory(tempDir.resolve("configured-limit"));
        properties.setMaxMessageSize(70_000_000);
        IllegalArgumentException tooSmall = assertThrows(IllegalArgumentException.class, properties::validate,
                "a configured durable queue must be able to append a maximum-sized single-message batch");
        assertTrue(tooSmall.getMessage().contains("storage-max-batch-bytes"), tooSmall.getMessage());
        properties.setStorageMaxBatchBytes(80_000_000);
        assertDoesNotThrow(properties::validate, "raising the storage batch limit makes the same message legal");
        assertEquals(17_056_024L, AmqpBroker.requiredCapturedFrameBudget(16L * 1024 * 1024, 131_072),
                "minimum budget accounts for the most conservative legal frame-max negotiation of 8192");
    }

    @Test
    void deletingADurableQueueClosesAndRemovesItsLogSoRedeclarationStartsAFreshGeneration()
            throws Exception {
        Path root = tempDir.resolve("delete-generation");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, new RecordingSink());
            broker.declare(session, declare("ephemeral", true));
            MessageContent old = message(1, header(1, null, 2), List.of(bytes("A")));
            publish(broker, session, "ephemeral", old);

            QueueLog first = store.openQueue("ephemeral");
            Path directory = store.queueDirectory("ephemeral");
            assertEquals(1, first.nextSequence());
            assertEquals(1, broker.delete(session,
                    new QueueDelete(1, 0, "ephemeral", false, false, false)));
            assertThrows(IllegalStateException.class,
                    () -> first.append(message(1, header(1, null, 2), List.of(bytes("x")))),
                    "deleting the durable queue must close its live log writer");
            try (Stream<Path> remaining = Files.list(directory)) {
                assertEquals(List.of(".lock"), remaining.map(path -> path.getFileName().toString()).toList(),
                        "deletion must discard the persisted generation and release its data files");
            }

            broker.declare(session, declare("ephemeral", true));
            QueueLog replacement = store.openQueue("ephemeral");
            assertNotSame(first, replacement);
            MessageContent fresh = message(1, header(1, null, 2), List.of(bytes("B")));
            publish(broker, session, "ephemeral", fresh);
            assertEquals(1, replacement.nextSequence(),
                    "a re-declared durable queue must not inherit the deleted queue's sequence");
            assertEquals(fresh, replacement.read(0).orElseThrow().content(),
                    "only the new generation may be visible after delete and re-declare");
            assertTrue(replacement.read(1).isEmpty());
        }
    }

    @Test
    @EnabledOnOs(OS.WINDOWS)
    void failedDurableDeleteTombstonesTheOldGenerationAndRedeclarationStartsFresh() throws Exception {
        Path root = tempDir.resolve("delete-failure-tombstone");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, new RecordingSink());
            broker.declare(session, declare("ephemeral", true));
            MessageContent old = message(1, header(1, null, 2), List.of(bytes("A")));
            publish(broker, session, "ephemeral", old);

            QueueLog first = store.openQueue("ephemeral");
            Path directory = store.queueDirectory("ephemeral");
            Path data;
            try (Stream<Path> files = Files.list(directory)) {
                data = files.filter(path -> path.getFileName().toString().endsWith(".log"))
                        .findFirst().orElseThrow();
            }
            assertEquals(1, first.nextSequence());

            Files.setAttribute(data, "dos:readonly", true);
            try {
                assertThrows(AmqpProtocolException.class, () -> broker.delete(session,
                        new QueueDelete(1, 0, "ephemeral", false, false, false)),
                        "the failed durable delete must still report INTERNAL-ERROR");
            } finally {
                Files.setAttribute(data, "dos:readonly", false);
            }

            assertThrows(AmqpChannelException.class, () -> broker.declare(session,
                    new QueueDeclare(1, 0, "ephemeral", true, true, false, false, false, Map.of())),
                    "the failed delete must not leave a stale queue visible in memory");

            AmqpBroker.Declaration redeclared = broker.declare(session, declare("ephemeral", true));
            assertEquals(0, redeclared.messageCount());
            QueueLog replacement = store.openQueue("ephemeral");
            assertNotSame(first, replacement,
                    "completing the pending cleanup must produce a new log generation");
            assertEquals(0, replacement.nextSequence(),
                    "the redeclared durable queue must not inherit the old generation's sequence");
            assertTrue(replacement.read(0).isEmpty(),
                    "the old generation's readable message must be gone before the new queue exists");

            MessageContent fresh = message(1, header(1, null, 2), List.of(bytes("B")));
            publish(broker, session, "ephemeral", fresh);
            assertEquals(1, replacement.nextSequence());
            assertEquals(fresh, replacement.read(0).orElseThrow().content());
            assertTrue(replacement.read(1).isEmpty());
        }
    }

    @Test
    void exclusiveCleanupThatFailsBeforeTheMarkerCanBeRetriedByANewDeclaration() throws Exception {
        Path root = tempDir.resolve("exclusive-cleanup-retry");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            AmqpBroker.ChannelSession owner = broker.openChannel(1, 1, new RecordingSink());
            broker.declare(owner, new QueueDeclare(1, 0, "locked", false, true, true, false, false, Map.of()));
            publish(broker, owner, "locked", message(1, header(3, null, 2), List.of(bytes("old"))));

            Path markerPath = store.queueDirectory("locked").resolve(".deleting");
            Files.createDirectory(markerPath);
            broker.connectionClosed(1);
            Files.delete(markerPath);

            AmqpBroker.ChannelSession next = broker.openChannel(2, 1, new RecordingSink());
            AmqpBroker.Declaration redeclared = broker.declare(next,
                    new QueueDeclare(2, 0, "locked", false, true, true, false, false, Map.of()));
            assertEquals(0, redeclared.messageCount(),
                    "the owner is gone; cleanup must be retryable by a later declaration, not RESOURCE-LOCKED");
            QueueLog replacement = store.openQueue("locked");
            assertEquals(0, replacement.nextSequence());
            assertTrue(replacement.read(0).isEmpty());
        }
    }

    private static List<?> retainedFrames(AmqpBroker.ChannelSession session) throws Exception {
        Object pending = field(session, "pending");
        return pending == null ? List.of() : (List<?>) field(pending, "contentFrames");
    }

    private static Object field(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static AmqpServerProperties properties() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMaxMessageSize(1_048_576);
        properties.setFrameMax(AmqpConstants.DEFAULT_FRAME_MAX);
        return properties;
    }

    private static QueueDeclare declare(String name, boolean durable) {
        return new QueueDeclare(1, 0, name, false, durable, false, false, false, Map.of());
    }

    private static void publish(AmqpBroker broker, AmqpBroker.ChannelSession session, String queue,
                                MessageContent content) {
        broker.publishStart(session, new BasicPublish(session.number(), 0, "", queue, false, false));
        broker.receiveHeader(session, AmqpContentHeader.decode(content.headerFrame()));
        for (AmqpFrame frame : content.bodyFrames()) {
            broker.receiveBody(session, frame.payload());
        }
    }

    private static MessageContent message(int channel, byte[] headerPayload, List<byte[]> chunks) {
        List<AmqpFrame> frames = new ArrayList<>();
        frames.add(new AmqpFrame(AmqpFrameType.HEADER, channel, headerPayload));
        for (byte[] chunk : chunks) {
            frames.add(new AmqpFrame(AmqpFrameType.BODY, channel, chunk));
        }
        return new MessageContent(frames);
    }

    private static byte[] header(int bodySize, String contentType, Integer deliveryMode) {
        int flags = (contentType == null ? 0 : 0x8000) | (deliveryMode == null ? 0 : 0x1000);
        ByteBuffer fixed = ByteBuffer.allocate(14);
        fixed.putShort((short) 60);
        fixed.putShort((short) 0);
        fixed.putInt(0);
        fixed.putInt(bodySize);
        fixed.putShort((short) flags);
        ByteArrayOutputStream result = new ByteArrayOutputStream();
        result.writeBytes(fixed.array());
        if (contentType != null) {
            byte[] encoded = contentType.getBytes(StandardCharsets.UTF_8);
            result.write(encoded.length);
            result.writeBytes(encoded);
        }
        if (deliveryMode != null) {
            result.write(deliveryMode);
        }
        return result.toByteArray();
    }

    private static byte[] pattern(int length) {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) (i * 29 + 0xA5);
        }
        return bytes;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static List<String> queueNames(Path root) throws Exception {
        List<String> names = new ArrayList<>();
        try (Stream<Path> paths = Files.list(root)) {
            for (Path directory : paths.filter(Files::isDirectory).toList()) {
                try (Stream<Path> files = Files.list(directory)) {
                    if (files.anyMatch(file -> file.getFileName().toString().endsWith(".log"))) {
                        names.add(directory.getFileName().toString());
                    }
                }
            }
        }
        // The directory is a SHA-256 queue-name hash; map it only for readable assertions.
        try (LogStore reader = new LogStore(root, LogConfig.defaults())) {
            return names.stream()
                    .map(directory -> List.of("alpha", "beta", "orders", "scratch", "missing")
                            .stream()
                            .filter(name -> reader.queueDirectory(name).getFileName().toString().equals(directory))
                            .findFirst().orElse(directory))
                    .sorted()
                    .toList();
        }
    }

    private static final class RecordingSink implements AmqpBroker.Sink {
        private final List<AmqpCommand> commands = new ArrayList<>();

        @Override
        public void send(AmqpCommand command) {
            commands.add(command);
        }

        @Override
        public void sendContent(byte[] headerPayload, byte[] body) {
        }

        @Override
        public boolean isActive() {
            return true;
        }

        @Override
        public int maxFrameSize() {
            return AmqpConstants.DEFAULT_FRAME_MAX;
        }
    }
}
