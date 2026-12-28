package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicConsume;
import com.project.mq.protocol.AmqpCommand.BasicGet;
import com.project.mq.protocol.AmqpCommand.BasicGetOk;
import com.project.mq.protocol.AmqpCommand.BasicDeliver;
import com.project.mq.protocol.AmqpCommand.BasicNack;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.BasicQos;
import com.project.mq.protocol.AmqpCommand.ConfirmSelect;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.BasicAck;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeliveryFailureIsolationTest {

    @TempDir
    Path tempDir;

    @Test
    void deferredCommitCannotWriteToARecreatedQueue() throws Exception {
        try (var store = new LogStore(tempDir.resolve("generation"), LogConfig.defaults())) {
            var config = properties();
            config.setConfirmBatchCount(4);
            var broker = new AmqpBroker(config, store);
            var sink = new Sink();
            var publisher = broker.openChannel(10, 1, sink);
            var admin = broker.openChannel(11, 1, new Sink());
            broker.declare(admin, declare("reused"));
            broker.confirmSelect(publisher, new ConfirmSelect(1, false));
            broker.publishStart(publisher, new BasicPublish(1, 0, "", "reused", false, false));
            broker.receiveHeader(publisher, AmqpContentHeader.decode(
                    new AmqpFrame(AmqpFrameType.HEADER, 1, persistentHeader("old"))));
            broker.receiveBody(publisher, "old".getBytes(StandardCharsets.UTF_8));
            broker.delete(admin, new AmqpCommand.QueueDelete(1, 0, "reused", false, false, false));
            broker.declare(admin, declare("reused"));
            assertDoesNotThrow(() -> broker.flushGroup(publisher));
            assertTrue(sink.commands.stream().anyMatch(command -> command instanceof BasicNack nack
                            && nack.deliveryTag() == 1 && !nack.multiple() && !nack.requeue()),
                    "a publish whose generation disappeared must be nacked");
            assertTrue(sink.failures.isEmpty(), "a deleted queue must not fail the publisher transport");
            assertTrue(sink.commands.stream().noneMatch(BasicAck.class::isInstance));
            assertEquals(0, store.openQueue("reused").nextSequence());
        }
    }

    @Test
    void deliveryCheckpointFailureClosesTheConsumerSessionNotThePublisherThatTriggeredPump()
            throws Exception {
        try (LogStore store = new LogStore(tempDir.resolve("ownership"), LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            Sink publisherSink = new Sink();
            AmqpBroker.ChannelSession publisher = broker.openChannel(10, 1, publisherSink);
            broker.declare(publisher, declare("owned.fault"));
            Sink consumerSink = new Sink();
            AmqpBroker.ChannelSession consumer = broker.openChannel(11, 1, consumerSink);
            broker.consume(consumer, new BasicConsume(1, 0, "owned.fault", "ctag", false, false,
                    false, false, Map.of()));
            Path blocker = store.queueDirectory("owned.fault").resolve("delivery.checkpoint");
            Files.createDirectory(blocker);

            broker.publishStart(publisher, new BasicPublish(1, 0, "", "owned.fault", false, false));
            broker.receiveHeader(publisher, AmqpContentHeader.decode(
                    new AmqpFrame(AmqpFrameType.HEADER, 1, persistentHeader("fault"))));
            broker.receiveBody(publisher, "fault".getBytes(StandardCharsets.UTF_8));

            assertEquals(1, consumerSink.failures.size(), "the consuming session must be failed");
            assertTrue(publisherSink.failures.isEmpty(), "the publisher connection must stay healthy");
            assertTrue(publisherSink.commands.stream().noneMatch(c -> c instanceof
                    AmqpCommand.ConnectionClose), "no connection-level error belongs to the publisher");
            assertEquals(1, broker.declare(publisher, new QueueDeclare(1, 0, "owned.fault", true, true,
                    false, false, false, Map.of())).messageCount());

            Files.delete(blocker);
            Sink retrySink = new Sink();
            AmqpBroker.ChannelSession retry = broker.openChannel(12, 1, retrySink);
            broker.basicGet(retry, new BasicGet(1, 0, "owned.fault", false));
            BasicGetOk ok = retrySink.last(BasicGetOk.class);
            assertFalse(ok.redelivered(),
                    "no delivery frames were sent when the attempt checkpoint failed, so the retry is first delivery");
            assertEquals("fault", new String(retrySink.bodies.get(retrySink.bodies.size() - 1),
                    StandardCharsets.UTF_8));
        }
    }

    @Test
    void noAckRecoveryAfterUnpersistedAutoAckStillReportsRedelivered() throws Exception {
        Path root = tempDir.resolve("noack-flag");
        LogStore store = new LogStore(root, LogConfig.defaults());
        Path blocker = store.queueDirectory("noack.flag").resolve("ack.checkpoint.tmp");
        try {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            Sink sink = new Sink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, declare("noack.flag"));
            broker.confirmSelect(session, new ConfirmSelect(1, false));
            broker.publishStart(session, new BasicPublish(1, 0, "", "noack.flag", false, false));
            broker.receiveHeader(session, AmqpContentHeader.decode(
                    new AmqpFrame(AmqpFrameType.HEADER, 1, persistentHeader("noack-payload"))));
            broker.receiveBody(session, "noack-payload".getBytes(StandardCharsets.UTF_8));
            assertEquals(1, sink.commands.stream().filter(BasicAck.class::isInstance).count());

            Files.createDirectory(blocker);
            broker.basicGet(session, new BasicGet(1, 0, "noack.flag", true));
            assertFalse(sink.last(BasicGetOk.class).redelivered());
            assertFalse(Files.exists(store.queueDirectory("noack.flag").resolve("ack.checkpoint")));
            assertTrue(store.openQueue("noack.flag").wasDeliveryAttempted(0),
                    "even an auto-ack delivery must persist its attempt before sending frames");
            assertThrows(IOException.class, store::close,
                    "the pending auto-ack checkpoint cannot be written through a directory");
        } finally {
            Files.deleteIfExists(blocker);
            store.close();
        }

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), reopened);
            Sink sink = new Sink();
            AmqpBroker.ChannelSession session = broker.openChannel(99, 1, sink);
            assertEquals(1, broker.declare(session, new QueueDeclare(1, 0, "noack.flag", true, true,
                    false, false, false, Map.of())).messageCount());
            broker.basicGet(session, new BasicGet(1, 0, "noack.flag", true));
            BasicGetOk ok = sink.last(BasicGetOk.class);
            assertTrue(ok.redelivered(), "a recovered noAck message was delivered before and is redelivered");
            assertEquals("noack-payload", new String(sink.bodies.get(sink.bodies.size() - 1),
                    StandardCharsets.UTF_8));
        }
    }

    @Test
    void connectionCleanupContinuesAndDropsClosedSessionsWhenResumingPumpThrows() throws Exception {
        AmqpBroker broker = new AmqpBroker(properties());
        Sink consumerSink = new Sink();
        AmqpBroker.ChannelSession closing = broker.openChannel(1, 1, consumerSink);
        broker.declare(closing, declare("cleanup.safe"));
        broker.consume(closing, new BasicConsume(1, 0, "cleanup.safe", "closing-consumer",
                false, false, false, false, Map.of()));
        ThrowingSink otherSink = new ThrowingSink();
        AmqpBroker.ChannelSession other = broker.openChannel(2, 1, otherSink);
        broker.consume(other, new BasicConsume(1, 0, "cleanup.safe", "other-consumer",
                false, false, false, false, Map.of()));

        broker.publishStart(closing, new BasicPublish(1, 0, "", "cleanup.safe", false, false));
        broker.receiveHeader(closing, AmqpContentHeader.decode(
                new AmqpFrame(AmqpFrameType.HEADER, 1, persistentHeader("held"))));
        broker.receiveBody(closing, "held".getBytes(StandardCharsets.UTF_8));

        assertDoesNotThrow(() -> broker.connectionClosed(1),
                "an exception while pumping another connection must not abort cleanup");
        assertEquals(1, brokerChannels(broker), "the closed connection's session must still be removed");
        assertTrue(consumerSink.failures.isEmpty());
    }

    @Test
    void failingSessionRequeuesOtherQueueAndHealthyConsumerNeedsNoFurtherEvent() throws Exception {
        try (LogStore store = new LogStore(tempDir.resolve("multi-queue"), LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            Sink failingSink = new Sink();
            AmqpBroker.ChannelSession failing = broker.openChannel(1, 1, failingSink);
            broker.declare(failing, declare("pump.a"));
            broker.declare(failing, declare("pump.b"));
            broker.consume(failing, new BasicConsume(1, 0, "pump.b", "c-b", false, false, false,
                    false, Map.of()));
            publishPersistent(broker, failing, "pump.b", "held-on-b");
            assertEquals(1, deliverKeys(failingSink).size(), "C must hold one unacked delivery on B");

            Sink healthySink = new Sink();
            AmqpBroker.ChannelSession healthy = broker.openChannel(2, 1, healthySink);
            broker.consume(healthy, new BasicConsume(1, 0, "pump.b", "d-b", false, false, false,
                    false, Map.of()));
            broker.consume(failing, new BasicConsume(1, 0, "pump.a", "c-a", false, false, false,
                    false, Map.of()));
            Files.createDirectory(store.queueDirectory("pump.a").resolve("delivery.checkpoint"));

            publishPersistent(broker, healthy, "pump.a", "fault-on-a");

            assertEquals(1, failingSink.failures.size());
            assertEquals(java.util.List.of("pump.b"), deliverKeys(healthySink),
                    "requeue from the failed connection on B must be pumped without another B event");
            assertEquals("held-on-b", new String(
                    healthySink.bodies.get(healthySink.bodies.size() - 1), StandardCharsets.UTF_8));
        }
    }

    @Test
    void releasingTheGlobalWindowByMultipleAckKeepsQueueRoundRobin() throws Exception {
        AmqpBroker broker = new AmqpBroker(properties());
        Sink sink = new Sink();
        AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
        for (String queue : List.of("fair.q0", "fair.q1", "fair.q2")) {
            broker.declare(session, new QueueDeclare(1, 0, queue, false, false, false, false,
                    false, Map.of()));
        }
        broker.qos(session, new BasicQos(1, 0, 3, true));
        broker.consume(session, new BasicConsume(1, 0, "fair.q0", "c0", false, false, false,
                false, Map.of()));
        for (int i = 0; i < 3; i++) {
            publishPersistent(broker, session, "fair.q0", "q0-" + i);
        }
        assertEquals(List.of("fair.q0", "fair.q0", "fair.q0"), deliverKeys(sink));
        for (String queue : List.of("fair.q1", "fair.q2")) {
            for (int i = 0; i < 3; i++) {
                publishPersistent(broker, session, queue, queue + "-" + i);
            }
        }
        broker.consume(session, new BasicConsume(1, 0, "fair.q1", "c1", false, false, false,
                false, Map.of()));
        broker.consume(session, new BasicConsume(1, 0, "fair.q2", "c2", false, false, false,
                false, Map.of()));
        assertEquals(3, deliverKeys(sink).size(), "the shared window is already full");

        broker.ack(session, new BasicAck(1, 3, true));
        List<String> after = deliverKeys(sink).subList(3, 6);
        assertEquals(List.of("fair.q1", "fair.q2", "fair.q1"), after,
                "a multiple ack frees three slots one at a time and must rotate across queues");
    }

    private static List<String> deliverKeys(Sink sink) {
        return sink.commands.stream().filter(BasicDeliver.class::isInstance)
                .map(BasicDeliver.class::cast).map(BasicDeliver::routingKey).toList();
    }

    private static void publishPersistent(AmqpBroker broker, AmqpBroker.ChannelSession session,
                                          String queue, String payload) {
        broker.publishStart(session, new BasicPublish(session.number(), 0, "", queue, false, false));
        broker.receiveHeader(session, AmqpContentHeader.decode(
                new AmqpFrame(AmqpFrameType.HEADER, session.number(), persistentHeader(payload))));
        broker.receiveBody(session, payload.getBytes(StandardCharsets.UTF_8));
    }

    private static int brokerChannels(AmqpBroker broker) throws Exception {
        Field channels = AmqpBroker.class.getDeclaredField("channelsByConnection");
        channels.setAccessible(true);
        return ((Map<?, ?>) channels.get(broker)).values().stream().mapToInt(group -> ((Set<?>) group).size()).sum();
    }

    private static QueueDeclare declare(String queue) {
        return new QueueDeclare(1, 0, queue, false, true, false, false, false, Map.of());
    }

    private static byte[] persistentHeader(String payload) {
        byte[] body = payload.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(15).putShort((short) 60).putShort((short) 0)
                .putLong(body.length).putShort((short) 0x1000).put((byte) 2).array();
    }

    private static AmqpServerProperties properties() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMaxMessageSize(1_048_576);
        properties.setFrameMax(AmqpConstants.DEFAULT_FRAME_MAX);
        properties.setHeartbeat(0);
        return properties;
    }

    private static class Sink implements AmqpBroker.Sink {
        final List<AmqpCommand> commands = new ArrayList<>();
        final List<byte[]> bodies = new ArrayList<>();
        final List<Throwable> failures = new ArrayList<>();
        boolean active = true;

        @Override public void send(AmqpCommand command) { commands.add(command); }
        @Override public void sendContent(byte[] headerPayload, byte[] body) { bodies.add(body); }
        @Override public boolean isActive() { return active; }
        @Override public int maxFrameSize() { return AmqpConstants.DEFAULT_FRAME_MAX; }
        @Override public void fail(Throwable cause) { failures.add(cause); active = false; }

        <T> T last(Class<T> type) {
            return commands.stream().filter(type::isInstance).map(type::cast)
                    .reduce((first, second) -> second).orElseThrow();
        }
    }

    private static final class ThrowingSink extends Sink {
        @Override public boolean isActive() { throw new IllegalStateException("simulated sink failure"); }
    }
}
