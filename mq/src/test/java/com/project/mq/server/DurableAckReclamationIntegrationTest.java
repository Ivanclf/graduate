package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicAck;
import com.project.mq.protocol.AmqpCommand.BasicCancel;
import com.project.mq.protocol.AmqpCommand.BasicConsume;
import com.project.mq.protocol.AmqpCommand.BasicDeliver;
import com.project.mq.protocol.AmqpCommand.BasicGet;
import com.project.mq.protocol.AmqpCommand.BasicGetOk;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.BasicReject;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.QueueDelete;
import com.project.mq.protocol.AmqpCommand.QueuePurge;
import com.project.mq.protocol.AmqpChannelException;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import com.project.mq.storage.MessageContent;
import com.project.mq.storage.QueueLog;
import com.project.mq.storage.SegmentInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DurableAckReclamationIntegrationTest {

    private static final LogConfig THREE_SEGMENTS = new LogConfig(300, 100, 1024 * 1024);

    @TempDir
    Path tempDir;

    @Test
    void terminalConsumerAcknowledgementsReclaimWholePrefixSegmentsAndSurviveReopen() throws Exception {
        Path root = tempDir.resolve("consumer-acks");
        try (LogStore store = new LogStore(root, THREE_SEGMENTS)) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, declare("orders"));
            for (int i = 0; i < 6; i++) {
                publishPersistent(broker, session, "orders", i);
            }

            QueueLog log = store.openQueue("orders");
            Path directory = store.queueDirectory("orders");
            assertEquals(List.of(0L, 5L), bases(log),
                    "six single-message batches must form two data segments");
            assertEquals(List.of(5L, 1L), log.segments().stream().map(SegmentInfo::messageCount).toList());
            assertEquals(List.of(285L, 57L), log.segments().stream().map(SegmentInfo::bytes).toList());

            for (int i = 0; i < 5; i++) {
                BasicGetOk delivery = get(sink, broker, session, "orders", false);
                assertFalse(log.isAcknowledged(i), "a manual-ack delivery alone is not an acknowledgement");
                broker.ack(session, new BasicAck(1, delivery.deliveryTag(), false));
                if (i < 4) {
                    assertEquals(List.of(0L, 5L), bases(log),
                            "the first segment is still incomplete while one of its messages is unacked");
                }
            }

            assertEquals(5, log.reclaimedThrough());
            assertEquals(List.of(5L), bases(log));
            assertEquals(1, log.segments().get(0).messageCount(),
                    "acknowledging the fifth message completes the whole first segment");
            assertFalse(Files.exists(directory.resolve("00000000000000000000.log")));
            assertFalse(Files.exists(directory.resolve("00000000000000000000.index")));
            assertTrue(log.read(0).isEmpty(), "all acknowledged prefix data is reclaimed");
            assertFalse(log.isAcknowledged(5), "the last message in the next segment is still unacknowledged");

            BasicGetOk lastDelivery = get(sink, broker, session, "orders", false);
            broker.ack(session, new BasicAck(1, lastDelivery.deliveryTag(), false));
            assertEquals(6, log.reclaimedThrough());
            assertTrue(log.segments().isEmpty(), "after the final ack no data segment remains");
            assertTrue(logFiles(root).isEmpty());
            assertEquals(6, log.nextSequence());
            assertTrue(log.isAcknowledged(0));
            assertTrue(log.isAcknowledged(5));
            assertTrue(log.read(5).isEmpty());
        }

        try (LogStore reopened = new LogStore(root, THREE_SEGMENTS)) {
            QueueLog log = reopened.openQueue("orders");
            assertEquals(6, log.nextSequence());
            assertEquals(6, log.reclaimedThrough());
            assertTrue(log.segments().isEmpty());
            assertEquals(0, log.recoveryReport().messages());
            for (long seq = 0; seq < 6; seq++) {
                assertTrue(log.isAcknowledged(seq));
                assertTrue(log.read(seq).isEmpty());
            }
        }
    }

    @Test
    void requeueKeepsAcknowledgementPendingWhileTerminalRejectAndPurgeReleaseThePrefix() throws Exception {
        Path root = tempDir.resolve("requeue-purge");
        try (LogStore store = new LogStore(root, new LogConfig(4096, 100, 1024 * 1024))) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, declare("orders"));
            for (int i = 0; i < 3; i++) {
                publishPersistent(broker, session, "orders", i);
            }
            QueueLog log = store.openQueue("orders");

            BasicGetOk first = get(sink, broker, session, "orders", false);
            broker.reject(session, new BasicReject(1, first.deliveryTag(), true));
            assertFalse(log.isAcknowledged(0), "requeue=true must not turn a delivery into acknowledgement");
            assertEquals(1, log.segments().size());

            BasicGetOk redelivered = get(sink, broker, session, "orders", false);
            assertTrue(redelivered.redelivered(), "the requeued message is delivered again");
            broker.reject(session, new BasicReject(1, redelivered.deliveryTag(), false));
            assertTrue(log.isAcknowledged(0), "a terminal reject discards the persisted message permanently");
            assertEquals(1, log.segments().size(), "the shared segment still holds two ready messages");

            long purged = broker.purge(session, new QueuePurge(1, 0, "orders", false));
            assertEquals(2, purged);
            assertTrue(log.isAcknowledged(1));
            assertTrue(log.isAcknowledged(2));
            assertTrue(log.segments().isEmpty(),
                    "terminal reject plus purge acknowledge every sequence and release the whole segment");
            assertTrue(log.read(0).isEmpty());
        }
    }

    @Test
    void noAckGetAndConsumeAreImmediatelyPersistedAsAcknowledgements() throws Exception {
        Path getRoot = tempDir.resolve("no-ack-get");
        try (LogStore store = new LogStore(getRoot, THREE_SEGMENTS)) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, declare("orders"));
            for (int i = 0; i < 5; i++) {
                publishPersistent(broker, session, "orders", i);
            }
            QueueLog log = store.openQueue("orders");
            assertEquals(List.of(0L), bases(log));
            get(sink, broker, session, "orders", true);
            assertTrue(log.isAcknowledged(0), "basic.get no-ack is acknowledged by delivery");
            assertEquals(1, log.segments().size(),
                    "the rest of the shared segment is still unacknowledged");
            for (int i = 1; i < 5; i++) {
                get(sink, broker, session, "orders", true);
            }
            assertTrue(log.segments().isEmpty(),
                    "the only segment is reclaimed once every persisted message has been delivered no-ack");
        }

        Path consumeRoot = tempDir.resolve("no-ack-consume");
        try (LogStore store = new LogStore(consumeRoot, THREE_SEGMENTS)) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, declare("orders"));
            for (int i = 0; i < 3; i++) {
                publishPersistent(broker, session, "orders", i);
            }
            QueueLog log = store.openQueue("orders");
            broker.consume(session, new BasicConsume(1, 0, "orders", "sink", false, true,
                    false, false, Map.of()));
            for (long seq = 0; seq < 3; seq++) {
                assertTrue(log.isAcknowledged(seq), "no-ack consumer delivery acknowledges seq " + seq);
            }
            assertTrue(log.segments().isEmpty(), "a no-ack consumer must release fully delivered segments");
        }
    }

    @Test
    void ackMultipleSkipsADeletedDurableQueuesOldDeliveryAndStillAcknowledgesTheLiveQueue() throws Exception {
        Path root = tempDir.resolve("deleted-queue-old-delivery");
        try (LogStore store = new LogStore(root, THREE_SEGMENTS)) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, declare("victim"));
            publishPersistent(broker, session, "victim", 0);
            BasicGetOk oldDelivery = get(sink, broker, session, "victim", false);
            QueueLog oldLog = store.openQueue("victim");
            assertEquals(0, oldLog.acknowledgedRanges().size());

            broker.delete(session, new QueueDelete(1, 0, "victim", false, false, false));
            assertThrows(IllegalStateException.class, () -> oldLog.acknowledge(0),
                    "the old generation's log is closed after durable queue deletion");

            broker.declare(session, declare("survivor"));
            publishPersistent(broker, session, "survivor", 1);
            QueueLog survivorLog = store.openQueue("survivor");
            BasicGetOk liveDelivery = get(sink, broker, session, "survivor", false);

            assertDoesNotThrow(() -> broker.ack(session,
                    new BasicAck(1, liveDelivery.deliveryTag(), true)),
                    "ack multiple must skip the deleted queue's old delivery and process the live queue");
            assertEquals(oldDelivery.deliveryTag() + 1, liveDelivery.deliveryTag());
            assertTrue(survivorLog.isAcknowledged(0),
                    "the live queue's selected delivery still reaches its acknowledgement checkpoint");
            assertEquals(1, survivorLog.reclaimedThrough());
            assertTrue(survivorLog.segments().isEmpty());
        }
    }

    @Test
    void terminalRejectAfterDurableAutoDeletionDoesNotTouchTheClosedLog() throws Exception {
        Path root = tempDir.resolve("auto-deleted-queue-old-delivery");
        try (LogStore store = new LogStore(root, THREE_SEGMENTS)) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, "auto", false, true,
                    false, true, false, Map.of()));
            publishPersistent(broker, session, "auto", 0);
            broker.consume(session, new BasicConsume(1, 0, "auto", "auto-consumer", false, false,
                    false, false, Map.of()));
            BasicDeliver delivery = sink.lastDeliver();

            broker.cancel(session, new BasicCancel(1, "auto-consumer", true));
            assertThrows(AmqpChannelException.class, () -> broker.declare(session,
                    new QueueDeclare(1, 0, "auto", true, true, false, true, false, Map.of())),
                    "cancelling the last consumer auto-deletes the durable queue");
            assertDoesNotThrow(() -> broker.reject(session,
                    new BasicReject(1, delivery.deliveryTag(), false)),
                    "a terminal reject after auto-delete must not call the closed log generation");
        }
    }

    @Test
    void ackMultipleAcrossTwoLiveDurableQueuesCheckpointsAndReclaimsEachQueue() throws Exception {
        Path root = tempDir.resolve("ack-multiple-live-queues");
        try (LogStore store = new LogStore(root, THREE_SEGMENTS)) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, declare("alpha"));
            publishPersistent(broker, session, "alpha", 0);
            QueueLog alpha = store.openQueue("alpha");
            get(sink, broker, session, "alpha", false);

            broker.declare(session, declare("beta"));
            publishPersistent(broker, session, "beta", 1);
            QueueLog beta = store.openQueue("beta");
            BasicGetOk betaDelivery = get(sink, broker, session, "beta", false);

            broker.ack(session, new BasicAck(1, betaDelivery.deliveryTag(), true));
            assertTrue(alpha.isAcknowledged(0));
            assertTrue(beta.isAcknowledged(0));
            assertEquals(1, alpha.reclaimedThrough());
            assertEquals(1, beta.reclaimedThrough());
            assertTrue(alpha.segments().isEmpty());
            assertTrue(beta.segments().isEmpty());
        }
    }

    private static BasicGetOk get(RecordingSink sink, AmqpBroker broker, AmqpBroker.ChannelSession session,
                                  String queue, boolean noAck) {
        broker.basicGet(session, new BasicGet(1, 0, queue, noAck));
        return sink.lastGetOk();
    }

    private static List<Long> bases(QueueLog log) {
        return log.segments().stream().map(SegmentInfo::baseSequence).toList();
    }

    private static List<Path> logFiles(Path root) throws IOException {
        if (!Files.isDirectory(root)) {
            return List.of();
        }
        try (Stream<Path> directories = Files.walk(root)) {
            return directories.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".log"))
                    .toList();
        }
    }

    private static AmqpServerProperties properties() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMaxMessageSize(1_048_576);
        properties.setFrameMax(AmqpConstants.DEFAULT_FRAME_MAX);
        return properties;
    }

    private static QueueDeclare declare(String name) {
        return new QueueDeclare(1, 0, name, false, true, false, false, false, Map.of());
    }

    private static void publishPersistent(AmqpBroker broker, AmqpBroker.ChannelSession session,
                                          String queue, int seed) {
        MessageContent content = message(seed);
        broker.publishStart(session, new BasicPublish(1, 0, "", queue, false, false));
        broker.receiveHeader(session, AmqpContentHeader.decode(content.headerFrame()));
        for (AmqpFrame bodyFrame : content.bodyFrames()) {
            broker.receiveBody(session, bodyFrame.payload());
        }
    }

    private static MessageContent message(int seed) {
        byte[] body = new byte[10];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) (seed * 31 + i);
        }
        byte[] header = ByteBuffer.allocate(15)
                .putShort((short) 60)
                .putShort((short) 0)
                .putLong(body.length)
                .putShort((short) 0x1000)
                .put((byte) 2)
                .array();
        return new MessageContent(List.of(
                new AmqpFrame(AmqpFrameType.HEADER, 1, header),
                new AmqpFrame(AmqpFrameType.BODY, 1, body)));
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

        private BasicGetOk lastGetOk() {
            for (int index = commands.size() - 1; index >= 0; index--) {
                if (commands.get(index) instanceof BasicGetOk ok) {
                    return ok;
                }
            }
            throw new AssertionError("no basic.get-ok was sent");
        }

        private BasicDeliver lastDeliver() {
            for (int index = commands.size() - 1; index >= 0; index--) {
                if (commands.get(index) instanceof BasicDeliver deliver) {
                    return deliver;
                }
            }
            throw new AssertionError("no basic.deliver was sent");
        }
    }
}
