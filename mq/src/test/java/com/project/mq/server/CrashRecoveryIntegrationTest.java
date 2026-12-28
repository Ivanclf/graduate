package com.project.mq.server;

import com.project.mq.protocol.AmqpChannelException;
import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicAck;
import com.project.mq.protocol.AmqpCommand.BasicConsume;
import com.project.mq.protocol.AmqpCommand.BasicDeliver;
import com.project.mq.protocol.AmqpCommand.BasicGet;
import com.project.mq.protocol.AmqpCommand.BasicGetOk;
import com.project.mq.protocol.AmqpCommand.BasicNack;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.BasicQos;
import com.project.mq.protocol.AmqpCommand.BasicReject;
import com.project.mq.protocol.AmqpCommand.ConfirmSelect;
import com.project.mq.protocol.AmqpCommand.ConfirmSelectOk;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpProtocolException;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import com.project.mq.storage.MessageContent;
import com.project.mq.storage.QueueDefinition;
import com.project.mq.storage.QueueLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CrashRecoveryIntegrationTest {

    @TempDir
    Path tempDir;

    @Test
    void confirmedPublisherGetsOneBasedAcksOnlyAfterDurableAppendAndForAllRoutableKinds() throws Exception {
        Path root = tempDir.resolve("publisher-confirm");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, "confirm.q", false, true, false, false,
                    false, Map.of()));
            publish(broker, session, "confirm.q", persistent("confirmed-1"));
            assertTrue(sink.commandsOf(BasicAck.class).isEmpty(),
                    "ordinary publishes without confirm.select never receive publisher acks");

            broker.confirmSelect(session, new ConfirmSelect(1, false));
            assertEquals(List.of(new ConfirmSelectOk(1)), sink.commandsOf(ConfirmSelectOk.class));
            broker.confirmSelect(session, new ConfirmSelect(1, false));
            assertEquals(2, sink.commandsOf(ConfirmSelectOk.class).size(),
                    "selecting confirms again remains a successful no-op");

            publish(broker, session, "confirm.q", persistent("confirmed-2"));
            assertEquals(2, store.openQueue("confirm.q").nextSequence(),
                    "the earlier ordinary publish and this confirmed persistent publish are both logged");
            publish(broker, session, "confirm.q", persistent("transient-2"));
            publish(broker, session, "missing.q", persistent("unroutable-3"));

            List<BasicAck> acks = sink.commandsOf(BasicAck.class);
            assertEquals(List.of(1L, 2L, 3L), acks.stream().map(BasicAck::deliveryTag).toList(),
                    "confirm tags count every publish on this channel, including nonpersistent and unroutable");
            assertTrue(acks.stream().noneMatch(BasicAck::multiple));
            assertTrue(acks.stream().allMatch(ack -> ack.channel() == 1));
            AmqpBroker.Declaration declaration = broker.declare(session,
                    new QueueDeclare(1, 0, "confirm.q", true, true, false, false, false, Map.of()));
            assertEquals(3, declaration.messageCount(),
                    "both persistent publishes and the transient routed message are ready exactly once");
            assertFalse(Files.exists(store.queueDirectory("confirm.q").resolve("missing.log")));
        }
    }

    @Test
    void durableMetadataAndReadyMessagesRecoverAutomaticallyAndCanBeConsumedAgain() throws Exception {
        Path root = tempDir.resolve("auto-recover-ready");
        try (LogStore first = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), first);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, "recover.ready", false, true, false, false,
                    false, Map.of("x-test", "roundtrip")));
            publish(broker, session, "recover.ready", persistent("alpha"));
            publish(broker, session, "recover.ready", persistent("beta"));
        }

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            assertEquals(List.of(new QueueDefinition("recover.ready", false, false,
                            Map.of("x-test", "roundtrip"))),
                    reopened.durableQueueDefinitions());
            AmqpBroker recovered = new AmqpBroker(properties(), reopened);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = recovered.openChannel(99, 1, sink);
            AmqpBroker.Declaration declaration = recovered.declare(session,
                    new QueueDeclare(1, 0, "recover.ready", true, true, false, false, false, Map.of()));
            assertEquals(2, declaration.messageCount());
            assertEquals(0, declaration.consumerCount());

            assertEquals("alpha", body(get(recovered, sink, session, "recover.ready", false), sink));
            assertFalse(sink.commandsOf(BasicGetOk.class).get(0).redelivered());
            assertEquals("beta", body(get(recovered, sink, session, "recover.ready", false), sink));
            assertFalse(sink.commandsOf(BasicGetOk.class).get(1).redelivered());
            recovered.ack(session, new BasicAck(1, 2, true));
            assertTrue(reopened.openQueue("recover.ready").isAcknowledged(1));
            assertTrue(reopened.openQueue("recover.ready").read(0).isEmpty());
        }
    }

    @Test
    void unacknowledgedGetAndConsumerDeliveriesRecoverRedeliveredWhileUntouchedReadyStaysFalse()
            throws Exception {
        Path root = tempDir.resolve("auto-recover-unacked");
        try (LogStore first = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), first);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, "recover.unacked", false, true, false, false,
                    false, Map.of()));
            for (int index = 0; index < 5; index++) {
                publish(broker, session, "recover.unacked", persistent("payload-" + index));
            }
            get(broker, sink, session, "recover.unacked", false);
            get(broker, sink, session, "recover.unacked", false);
            broker.qos(session, new BasicQos(1, 0, 2, false));
            broker.consume(session, new BasicConsume(1, 0, "recover.unacked", "crash-consumer",
                    false, false, false, false, Map.of()));
            assertEquals(2, sink.commandsOf(BasicDeliver.class).size());
            assertTrue(sink.commandsOf(BasicDeliver.class).stream().noneMatch(BasicDeliver::redelivered));
            assertTrue(first.openQueue("recover.unacked").wasDeliveryAttempted(3));
            assertFalse(first.openQueue("recover.unacked").wasDeliveryAttempted(4));
        }

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker recovered = new AmqpBroker(properties(), reopened);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = recovered.openChannel(400, 1, sink);
            assertEquals(5, recovered.declare(session,
                    new QueueDeclare(1, 0, "recover.unacked", true, true, false, false, false, Map.of()))
                    .messageCount());
            for (int index = 0; index < 5; index++) {
                BasicGetOk ok = get(recovered, sink, session, "recover.unacked", false);
                assertEquals("payload-" + index, body(ok, sink));
                assertEquals(index < 4, ok.redelivered(),
                        "get/consumer unacked deliveries are redelivered; untouched ready is not: " + index);
            }
            recovered.ack(session, new BasicAck(1, 5, true));
            assertTrue(reopened.openQueue("recover.unacked").segments().isEmpty());
        }
    }

    @Test
    void acknowledgedMessagesStayGoneButRequeuedUnackedAndUntouchedReadyRecoverDistinctly()
            throws Exception {
        Path root = tempDir.resolve("auto-recover-acked");
        try (LogStore first = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), first);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, "recover.acked", false, true, false, false,
                    false, Map.of()));
            for (int index = 0; index < 4; index++) {
                publish(broker, session, "recover.acked", persistent("payload-" + index));
            }
            get(broker, sink, session, "recover.acked", false);
            get(broker, sink, session, "recover.acked", false);
            get(broker, sink, session, "recover.acked", false);
            broker.ack(session, new BasicAck(1, 2, true));
            broker.reject(session, new BasicReject(1, 3, true));
        }

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker recovered = new AmqpBroker(properties(), reopened);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = recovered.openChannel(500, 1, sink);
            assertEquals(2, recovered.declare(session,
                    new QueueDeclare(1, 0, "recover.acked", true, true, false, false, false, Map.of()))
                    .messageCount());
            BasicGetOk requeued = get(recovered, sink, session, "recover.acked", false);
            assertEquals("payload-2", body(requeued, sink));
            assertTrue(requeued.redelivered());
            BasicGetOk ready = get(recovered, sink, session, "recover.acked", false);
            assertEquals("payload-3", body(ready, sink));
            assertFalse(ready.redelivered());
            recovered.ack(session, new BasicAck(1, 2, true));
            assertTrue(reopened.openQueue("recover.acked").isAcknowledged(3));
        }
    }

    @Test
    void recoveredQueueEnforcesDeclarationEquivalenceAndCorruptMetadataFailsStartup() throws Exception {
        Path root = tempDir.resolve("recover-corrupt");
        try (LogStore first = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), first);
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, new RecordingSink());
            broker.declare(session, new QueueDeclare(1, 0, "recover.meta", false, true, false, false,
                    false, Map.of("x-tag", "v1")));
        }
        Path metadata;
        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker recovered = new AmqpBroker(properties(), reopened);
            AmqpBroker.ChannelSession session = recovered.openChannel(1, 1, new RecordingSink());
            assertThrows(AmqpChannelException.class, () -> recovered.declare(session,
                    new QueueDeclare(1, 0, "recover.meta", false, true, false, false, false,
                            Map.of("x-tag", "v2"))));
            AmqpBroker.Declaration declaration = recovered.declare(session, new QueueDeclare(1, 0,
                    "recover.meta", true, true, false, false, false, Map.of("x-tag", "v1")));
            assertEquals(0, declaration.consumerCount());
            metadata = reopened.queueDirectory("recover.meta").resolve("queue.meta");
        }
        byte[] damaged = Files.readAllBytes(metadata);
        damaged[damaged.length - 1] ^= 0x41;
        Files.write(metadata, damaged);
        try (LogStore unreadable = new LogStore(root, LogConfig.defaults())) {
            assertThrows(IllegalStateException.class, () -> new AmqpBroker(properties(), unreadable),
                    "corrupt durable metadata must not let startup silently skip the queue");
        }
    }

    @Test
    void failureToPersistDeliveryAttemptReturnsNoGetOkAndKeepsTheMessageReady() throws Exception {
        Path root = tempDir.resolve("delivery-attempt-failure");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, "attempt.fault", false, true, false, false,
                    false, Map.of()));
            publish(broker, session, "attempt.fault", persistent("still-ready"));
            Path checkpoint = store.queueDirectory("attempt.fault").resolve("delivery.checkpoint");
            Files.createDirectory(checkpoint);

            assertThrows(AmqpProtocolException.class,
                    () -> broker.basicGet(session, new BasicGet(1, 0, "attempt.fault", false)));
            assertTrue(sink.commandsOf(BasicGetOk.class).isEmpty(),
                    "the broker must not send get-ok before the attempt bit is durable");
            assertEquals(1, broker.declare(session, new QueueDeclare(1, 0, "attempt.fault",
                    true, true, false, false, false, Map.of())).messageCount());
            assertFalse(store.openQueue("attempt.fault").wasDeliveryAttempted(0));

            Files.deleteIfExists(store.queueDirectory("attempt.fault").resolve("delivery.checkpoint.tmp"));
            Files.delete(checkpoint);
            BasicGetOk retried = get(broker, sink, session, "attempt.fault", false);
            assertEquals("still-ready", body(retried, sink));
            assertFalse(retried.redelivered());
            assertTrue(store.openQueue("attempt.fault").wasDeliveryAttempted(0));
        }
    }

    @Test
    void dataForceFailureAfterAppendEmitsNoPublisherConfirmAndLeavesTheMessageUncertainReady()
            throws Exception {
        Path root = tempDir.resolve("confirm-force-failure");
        try (LogStore store = new LogStore(root, new LogConfig(120, 4096, 1024 * 1024))) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, "confirm.force.fault", false, true, false,
                    false, false, Map.of()));
            publish(broker, session, "confirm.force.fault", persistent("a".repeat(64)));
            publish(broker, session, "confirm.force.fault", persistent("b".repeat(64)));
            QueueLog log = store.openQueue("confirm.force.fault");
            assertEquals(2, log.segments().size(), "the small configured segments are both dirty");
            Path firstData;
            try (var files = Files.list(store.queueDirectory("confirm.force.fault"))) {
                firstData = files.filter(path -> path.getFileName().toString().endsWith(".log"))
                        .sorted().findFirst().orElseThrow();
            }
            Path moved = firstData.resolveSibling("temporarily-unforceable.bin");
            Files.move(firstData, moved);
            try {
                broker.confirmSelect(session, new ConfirmSelect(1, false));
                assertEquals(1, sink.commandsOf(ConfirmSelectOk.class).size());
                assertThrows(AmqpProtocolException.class,
                        () -> publish(broker, session, "confirm.force.fault", persistent("c".repeat(64))));
                assertTrue(sink.commandsOf(BasicAck.class).isEmpty(),
                        "a successful append whose data/directory force failed is not positively confirmed");
                assertEquals(3, log.nextSequence(), "the third append already owns seq 2 before force");
                assertTrue(log.read(2).isPresent());
                assertEquals(3, broker.declare(session, new QueueDeclare(1, 0, "confirm.force.fault",
                        true, true, false, false, false, Map.of())).messageCount(),
                        "the already-appended uncertain message stays visible in memory without a confirm");
            } finally {
                Files.move(moved, firstData);
            }
            log.forceData();
        }
    }

    @Test
    void recoveredMessagesKeepRawPropertiesFragmentedBodiesAndLogOrder() throws Exception {
        Path root = tempDir.resolve("recover-raw-properties");
        byte[] splitBody = "a body delivered in three persisted fragments".getBytes(StandardCharsets.UTF_8);
        byte[] splitHeader = persistentHeader(splitBody.length, "text/plain;charset=UTF-8");
        MessageContent split = new MessageContent(List.of(
                new AmqpFrame(AmqpFrameType.HEADER, 1, splitHeader),
                new AmqpFrame(AmqpFrameType.BODY, 1, java.util.Arrays.copyOfRange(splitBody, 0, 7)),
                new AmqpFrame(AmqpFrameType.BODY, 1, java.util.Arrays.copyOfRange(splitBody, 7, 23)),
                new AmqpFrame(AmqpFrameType.BODY, 1,
                        java.util.Arrays.copyOfRange(splitBody, 23, splitBody.length))));
        byte[] emptyHeader = persistentHeader(0, "application/x-empty");
        MessageContent empty = new MessageContent(List.of(new AmqpFrame(AmqpFrameType.HEADER, 1, emptyHeader)));
        MessageContent last = persistent("last message");

        try (LogStore first = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), first);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, "recover.raw", false, true, false, false,
                    false, Map.of()));
            publish(broker, session, "recover.raw", split);
            publish(broker, session, "recover.raw", empty);
            publish(broker, session, "recover.raw", last);
        }

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker recovered = new AmqpBroker(properties(), reopened);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = recovered.openChannel(700, 1, sink);
            assertEquals(3, recovered.declare(session, new QueueDeclare(1, 0, "recover.raw", true, true,
                    false, false, false, Map.of())).messageCount());

            BasicGetOk first = get(recovered, sink, session, "recover.raw", false);
            assertEquals("", first.exchange());
            assertEquals("recover.raw", first.routingKey());
            assertFalse(first.redelivered());
            assertArrayEquals(splitHeader, sink.headers.get(0));
            assertArrayEquals(splitBody, sink.bodies.get(0));

            BasicGetOk second = get(recovered, sink, session, "recover.raw", false);
            assertEquals("", second.exchange());
            assertEquals("recover.raw", second.routingKey());
            assertFalse(second.redelivered());
            assertArrayEquals(emptyHeader, sink.headers.get(1));
            assertArrayEquals(new byte[0], sink.bodies.get(1));

            BasicGetOk third = get(recovered, sink, session, "recover.raw", false);
            assertEquals("last message", body(third, sink));
            assertFalse(third.redelivered());
            recovered.ack(session, new BasicAck(1, 3, true));
        }
    }

    @Test
    void durableAutoDeleteQueueSurvivesReopenUntilAConsumerWasEverObserved() throws Exception {
        Path neverConsumed = tempDir.resolve("auto-never-consumed");
        try (LogStore store = new LogStore(neverConsumed, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, "auto.never", false, true, false, true, false,
                    Map.of()));
            broker.confirmSelect(session, new ConfirmSelect(1, false));
            publish(broker, session, "auto.never", persistent("confirmed-auto"));
            assertEquals(1, sink.commandsOf(BasicAck.class).size());
        }
        try (LogStore reopened = new LogStore(neverConsumed, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), reopened);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(2, 1, sink);
            AmqpBroker.Declaration recovered = broker.declare(session,
                    new QueueDeclare(1, 0, "auto.never", true, true, false, true, false, Map.of()));
            assertEquals(1, recovered.messageCount(), "never-consumed auto-delete queue must not be deleted");
            assertEquals("confirmed-auto", body(get(broker, sink, session, "auto.never", true), sink));
        }

        Path consumed = tempDir.resolve("auto-consumed");
        try (LogStore store = new LogStore(consumed, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(3, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, "auto.consumed", false, true, false, true, false,
                    Map.of()));
            publish(broker, session, "auto.consumed", persistent("seen"));
            broker.consume(session, new BasicConsume(1, 0, "auto.consumed", "auto-consumer",
                    false, true, false, false, Map.of()));
            assertEquals(1, sink.commandsOf(BasicDeliver.class).size());
            // Close the store without cancelling the consumer: a crash leaves the same
            // lifecycle state behind, and the queue must not be resurrected.
        }
        try (LogStore reopened = new LogStore(consumed, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), reopened);
            AmqpBroker.ChannelSession session = broker.openChannel(4, 1, new RecordingSink());
            assertThrows(AmqpChannelException.class, () -> broker.declare(session,
                    new QueueDeclare(1, 0, "auto.consumed", true, true, false, true, false, Map.of())));
        }
    }

    @Test
    void inMemoryDurablePersistentPublishIsNegativelyConfirmedAndNotEnqueued() {
        AmqpBroker broker = new AmqpBroker(properties());
        RecordingSink sink = new RecordingSink();
        AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
        broker.declare(session, new QueueDeclare(1, 0, "memory.durable", false, true, false, false, false,
                Map.of()));
        broker.confirmSelect(session, new ConfirmSelect(1, false));
        publish(broker, session, "memory.durable", persistent("must-not-be-positively-confirmed"));

        assertTrue(sink.commandsOf(BasicAck.class).isEmpty());
        assertEquals(List.of(new BasicNack(1, 1, false, false)), sink.commandsOf(BasicNack.class));
        assertEquals(0, broker.declare(session, new QueueDeclare(1, 0, "memory.durable", true, true,
                false, false, false, Map.of())).messageCount());
    }

    @Test
    void publisherConfirmWritesADurableEndLowerBoundAfterForcing() throws Exception {
        Path root = tempDir.resolve("confirm-durable-end");
        LogConfig config = new LogConfig(120, 4096, 1024 * 1024);
        try (LogStore store = new LogStore(root, config)) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, "confirmed.end", false, true, false, false,
                    false, Map.of()));
            broker.confirmSelect(session, new ConfirmSelect(1, false));
            publish(broker, session, "confirmed.end", persistent("x".repeat(80)));
            assertEquals(1, sink.commandsOf(BasicAck.class).size());
            assertTrue(Files.isRegularFile(store.queueDirectory("confirmed.end")
                    .resolve("durable-end.checkpoint")));
        }
    }

    private static BasicGetOk get(AmqpBroker broker, RecordingSink sink, AmqpBroker.ChannelSession session,
                                  String queue, boolean noAck) {
        broker.basicGet(session, new BasicGet(1, 0, queue, noAck));
        return sink.last(BasicGetOk.class);
    }

    private static String body(BasicGetOk ignored, RecordingSink sink) {
        return new String(sink.bodies.get(sink.bodies.size() - 1), StandardCharsets.UTF_8);
    }

    private static void publish(AmqpBroker broker, AmqpBroker.ChannelSession session,
                                String routingKey, MessageContent content) {
        broker.publishStart(session, new BasicPublish(session.number(), 0, "", routingKey, false, false));
        broker.receiveHeader(session, AmqpContentHeader.decode(content.headerFrame()));
        for (AmqpFrame body : content.bodyFrames()) {
            broker.receiveBody(session, body.payload());
        }
    }

    private static MessageContent persistent(String text) {
        byte[] body = text.getBytes(StandardCharsets.UTF_8);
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

    private static byte[] persistentHeader(int bodySize, String contentType) {
        byte[] type = contentType.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream header = new ByteArrayOutputStream();
        header.writeBytes(ByteBuffer.allocate(14)
                .putShort((short) 60)
                .putShort((short) 0)
                .putLong(bodySize)
                .putShort((short) 0x9000)
                .array());
        header.write(type.length);
        header.writeBytes(type);
        header.write(2);
        return header.toByteArray();
    }

    private static AmqpServerProperties properties() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMaxMessageSize(1_048_576);
        properties.setFrameMax(AmqpConstants.DEFAULT_FRAME_MAX);
        return properties;
    }

    private static final class RecordingSink implements AmqpBroker.Sink {
        private final List<AmqpCommand> commands = new ArrayList<>();
        private final List<byte[]> bodies = new ArrayList<>();
        private final List<byte[]> headers = new ArrayList<>();

        @Override
        public void send(AmqpCommand command) {
            commands.add(command);
        }

        @Override
        public void sendContent(byte[] headerPayload, byte[] body) {
            headers.add(headerPayload.clone());
            bodies.add(body);
        }

        @Override
        public boolean isActive() {
            return true;
        }

        @Override
        public int maxFrameSize() {
            return AmqpConstants.DEFAULT_FRAME_MAX;
        }

        private <T extends AmqpCommand> List<T> commandsOf(Class<T> type) {
            return commands.stream().filter(type::isInstance).map(type::cast).toList();
        }

        private <T extends AmqpCommand> T last(Class<T> type) {
            List<T> matching = commandsOf(type);
            return matching.get(matching.size() - 1);
        }
    }
}
