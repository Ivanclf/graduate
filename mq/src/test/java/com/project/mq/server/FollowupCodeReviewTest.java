package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicQos;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.ConfirmSelect;
import com.project.mq.protocol.AmqpCommand.ConnectionOpen;
import com.project.mq.protocol.AmqpCommand.ConnectionStartOk;
import com.project.mq.protocol.AmqpCommand.ConnectionTuneOk;
import com.project.mq.protocol.AmqpCommand.ChannelOpen;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.QueuePurge;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpProtocolHeader;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Regression coverage for the follow-up code review findings. */
class FollowupCodeReviewTest {

    @TempDir
    Path tempDir;

    private static class Sink implements AmqpBroker.Sink {
        final List<AmqpCommand> commands = new ArrayList<>();
        boolean paused;
        int pauseTransitions;

        @Override public void send(AmqpCommand command) { commands.add(command); }
        @Override public void sendContent(byte[] header, byte[] body) { }
        @Override public boolean isActive() { return true; }
        @Override public int maxFrameSize() { return 131_072; }
        @Override public void setReadsPaused(boolean value) {
            if (paused != value) pauseTransitions++;
            paused = value;
        }
    }

    private static QueueDeclare declare(String queue, boolean durable) {
        return new QueueDeclare(1, 0, queue, false, durable, false, false, false, Map.of());
    }

    private static byte[] header(long bodySize, int deliveryMode) {
        return ByteBuffer.allocate(15).putShort((short) 60).putShort((short) 0)
                .putLong(bodySize).putShort((short) 0x1000).put((byte) deliveryMode).array();
    }

    private static void publish(AmqpBroker broker, AmqpBroker.ChannelSession session,
                                String queue, int length) {
        broker.publishStart(session, new BasicPublish(1, 0, "", queue, false, false));
        broker.receiveHeader(session, AmqpContentHeader.parse(header(length, 2)));
        broker.receiveBody(session, new byte[length]);
    }

    @Test
    void closingLastPausedChannelClearsConnectionPauseBeforeReopen() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHeartbeat(0);
        properties.setMemoryHighWatermarkBytes(600);
        properties.setMemoryLowWatermarkBytes(200);
        AmqpBroker broker = new AmqpBroker(properties);
        Sink sink = new Sink();
        AmqpBroker.ChannelSession publisher = broker.openChannel(7, 1, sink);
        broker.declare(publisher, declare("paused.close", false));
        publish(broker, publisher, "paused.close", 500);
        assertTrue(sink.paused, "the publisher must be paused at the high watermark");
        assertEquals(1, broker.resourceSnapshot().pausedConnections());

        broker.releaseChannel(publisher);
        broker.forgetChannel(publisher);

        assertFalse(sink.paused, "closing the last channel must release the connection pause");
        assertEquals(0, broker.resourceSnapshot().pausedConnections());
        AmqpBroker.ChannelSession reopened = broker.openChannel(7, 1, sink);
        Sink adminSink = new Sink();
        AmqpBroker.ChannelSession admin = broker.openChannel(8, 1, adminSink);
        broker.purge(admin, new QueuePurge(1, 0, "paused.close", false));
        assertFalse(sink.paused);
        publish(broker, reopened, "paused.close", 10);
        assertEquals(1, broker.declare(reopened, declare("paused.close", false)).messageCount());
    }

    @Test
    void deletingQueueDuringConfirmBatchProducesNacksInsteadOfClosingTheConnection() throws Exception {
        try (LogStore store = new LogStore(tempDir.resolve("batch-delete"), LogConfig.defaults())) {
            AmqpServerProperties properties = new AmqpServerProperties();
            properties.setHeartbeat(0);
            properties.setConfirmBatchCount(4);
            AmqpBroker broker = new AmqpBroker(properties, store);
            Sink publisherSink = new Sink();
            AmqpBroker.ChannelSession publisher = broker.openChannel(10, 1, publisherSink);
            AmqpBroker.ChannelSession admin = broker.openChannel(11, 1, new Sink());
            broker.declare(admin, declare("batch.deleted", true));
            broker.confirmSelect(publisher, new ConfirmSelect(1, false));
            publish(broker, publisher, "batch.deleted", 4);
            broker.delete(admin, new AmqpCommand.QueueDelete(1, 0, "batch.deleted", false, false, false));

            broker.flushGroup(publisher);

            assertTrue(publisherSink.commands.stream().anyMatch(command ->
                            command instanceof AmqpCommand.BasicNack nack
                                    && nack.deliveryTag() == 1 && !nack.multiple() && !nack.requeue()),
                    "the uncommitted publish must be nacked without touching a new generation");
            assertTrue(publisherSink.commands.stream().noneMatch(AmqpCommand.BasicAck.class::isInstance));
        }
    }

    @Test
    void channelErrorFlushesPendingConfirmBatchBeforeClosingTheChannel() throws Exception {
        try (LogStore store = new LogStore(tempDir.resolve("channel-error-group"), LogConfig.defaults())) {
            AmqpServerProperties properties = new AmqpServerProperties();
            properties.setHeartbeat(0);
            properties.setConfirmBatchCount(4);
            properties.setConfirmBatchWait(Duration.ofSeconds(1));
            AmqpBroker broker = new AmqpBroker(properties, store);
            AmqpConnectionHandler handler = new AmqpConnectionHandler(properties, System::nanoTime, broker);
            EmbeddedChannel channel = new EmbeddedChannel(handler);
            try {
                channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
                channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                        Map.of(), "PLAIN", "\0guest\0guest".getBytes(StandardCharsets.UTF_8), "en_US")));
                channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(
                        properties.getChannelMax(), properties.getFrameMax(), 0)));
                channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
                channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
                channel.writeInbound(AmqpCommandCodec.encode(new ConfirmSelect(1, false)));
                channel.writeInbound(AmqpCommandCodec.encode(
                        new QueueDeclare(1, 0, "group.flush", false, true, false, false, false, Map.of())));
                channel.writeInbound(AmqpCommandCodec.encode(
                        new BasicPublish(1, 0, "", "group.flush", false, false)));
                channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, header(16, 2)));
                channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[16]));
                while (channel.readOutbound() != null) {
                    // Drain handshake/channel replies; the publish is held in the confirm group.
                }

                channel.writeInbound(AmqpCommandCodec.encode(
                        new BasicPublish(1, 0, "unknown", "group.flush", false, false)));
                channel.runPendingTasks();

                var responses = new ArrayList<AmqpCommand>();
                AmqpFrame response;
                while ((response = channel.readOutbound()) != null) {
                    if (response.type() == AmqpFrameType.METHOD) {
                        responses.add(AmqpCommandCodec.decode(response));
                    }
                }
                assertTrue(responses.stream().anyMatch(command ->
                                command instanceof AmqpCommand.BasicAck ack
                                        && ack.channel() == 1 && ack.deliveryTag() == 1 && !ack.multiple()),
                        "the valid publish already held in the confirm batch must be confirmed before channel.close");
                assertTrue(responses.stream().anyMatch(AmqpCommand.ChannelClose.class::isInstance));
                assertEquals(1, store.openQueue("group.flush").nextSequence(),
                        "the held publish must be committed instead of silently dropped");
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    @Test
    void incompleteContentProgressReusesTheExistingDeadlineTimer() throws Exception {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHeartbeat(0);
        AmqpBroker broker = new AmqpBroker(properties);
        AmqpConnectionHandler handler = new AmqpConnectionHandler(properties, System::nanoTime, broker);
        EmbeddedChannel channel = new EmbeddedChannel(handler);
        try {
            channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                    Map.of(), "PLAIN", "\0guest\0guest".getBytes(StandardCharsets.UTF_8), "en_US")));
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(
                    properties.getChannelMax(), properties.getFrameMax(), 0)));
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
            channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
            channel.writeInbound(AmqpCommandCodec.encode(new QueueDeclare(1, 0, "timer", false,
                    false, false, false, false, Map.of())));
            channel.writeInbound(AmqpCommandCodec.encode(
                    new BasicPublish(1, 0, "", "timer", false, false)));
            channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, header(100, 1)));
            Field field = AmqpConnectionHandler.class.getDeclaredField("contentTimeoutTask");
            field.setAccessible(true);
            ScheduledFuture<?> first = (ScheduledFuture<?>) field.get(handler);
            channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[50]));
            ScheduledFuture<?> second = (ScheduledFuture<?>) field.get(handler);
            assertSame(first, second, "advancing the idle deadline must not cancel and recreate the timer");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void protocolErrorWhileReadPausedReopensReadsForConnectionCloseOk() throws Exception {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHeartbeat(0);
        properties.setMemoryHighWatermarkBytes(600);
        properties.setMemoryLowWatermarkBytes(200);
        AmqpBroker broker = new AmqpBroker(properties);
        AmqpConnectionHandler handler = new AmqpConnectionHandler(properties, System::nanoTime, broker);
        EmbeddedChannel channel = new EmbeddedChannel(handler);
        try {
            channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                    Map.of(), "PLAIN", "\0guest\0guest".getBytes(StandardCharsets.UTF_8), "en_US")));
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(
                    properties.getChannelMax(), properties.getFrameMax(), 0)));
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
            channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
            channel.writeInbound(AmqpCommandCodec.encode(new QueueDeclare(1, 0, "error-paused",
                    false, false, false, false, false, Map.of())));
            channel.writeInbound(AmqpCommandCodec.encode(
                    new BasicPublish(1, 0, "", "error-paused", false, false)));
            channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, header(500, 1)));
            channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[500]));
            channel.runPendingTasks();
            while (channel.readOutbound() != null) {
                // Drain handshake/declare replies before the protocol error.
            }
            assertFalse(channel.config().isAutoRead(), "the publisher must be read-paused at the high watermark");

            channel.writeInbound(AmqpCommandCodec.encode(new BasicQos(1, 1, 0, false)));
            channel.runPendingTasks();

            assertTrue(channel.config().isAutoRead(),
                    "connection.close must be readable so the peer's close-ok is processed immediately");
            AmqpFrame response = (AmqpFrame) channel.readOutbound();
            assertTrue(AmqpCommandCodec.decode(response) instanceof AmqpCommand.ConnectionClose);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void captureTransientBudgetIncludesCapturedBodyCompletedBodyAndBatchArray() {
        long body = 16L * 1024 * 1024;
        long header = 131_064;
        long requestedBody = body + (body / 8192) * 64;
        long requestedCaptured = header + 72 + body + (body / 65536) * 72;
        long charge = AmqpBroker.transientContentCharge(
                requestedBody, header, requestedCaptured, body, true);
        assertTrue(charge >= requestedCaptured + requestedBody + body + 3 * header,
                "captured frames, completed body, encoded batch and header copies must all fit the guard");
        long nonCapture = AmqpBroker.transientContentCharge(requestedBody, header, 0, body, false);
        assertTrue(nonCapture >= 2 * requestedBody + 2 * header);
    }

    @Test
    void failedInventoryDoesNotPoisonPeakStorageForever() throws Exception {
        Path root = tempDir.resolve("peak-storage");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpServerProperties properties = new AmqpServerProperties();
            properties.setStorageDirectory(root);
            properties.setHeartbeat(0);
            AmqpBroker broker = new AmqpBroker(properties, store);
            Path blocker = store.queueDirectory("blocked-inventory");
            Files.createFile(blocker);
            assertThrows(IOException.class, store::reconcile);
            broker.resampleStorage();
            assertTrue(broker.resourceSnapshot().backpressured(),
                    "a failed inventory must fail closed until a successful inventory");
            Files.delete(blocker);
            store.reconcile();
            broker.resampleStorage();
            BrokerResourceSnapshot recovered = broker.resourceSnapshot();
            assertFalse(recovered.backpressured());
            assertTrue(recovered.peakStorageBytes() < Long.MAX_VALUE,
                    "the fail-closed sentinel must never become a recorded storage peak");
        }
    }
}
