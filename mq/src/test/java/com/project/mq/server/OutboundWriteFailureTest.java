package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpProtocolHeader;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import com.project.mq.storage.QueueLog;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutboundWriteFailureTest {

    private static final byte[] PLAIN_GUEST = {
            0x00, 'g', 'u', 'e', 's', 't', 0x00, 'g', 'u', 'e', 's', 't'
    };

    @TempDir
    Path tempDir;

    @Test
    void noAckGetIsNotAcknowledgedWhenTheBodyWriteFutureFailsEvenIfChannelStaysOpen() throws Exception {
        Path root = tempDir.resolve("noack-body-failure");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpServerProperties properties = properties();
            AmqpBroker broker = new AmqpBroker(properties, store);
            FailBodyWrites failing = new FailBodyWrites();
            EmbeddedChannel channel = open(properties, broker, failing);
            try {
                channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.QueueDeclare(
                        1, 0, "noack.failed", false, true, false, false, false, Map.of())));
                assertNotNull(read(channel));
                publishPersistent(channel, "noack.failed", "must-not-be-lost");
                QueueLog log = store.openQueue("noack.failed");

                channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.BasicGet(
                        1, 0, "noack.failed", true)));
                channel.runPendingTasks();

                assertEquals(1, failing.failed);
                assertFalse(channel.isActive(), "a failed delivery write must close the connection");
                assertTrue(log.wasDeliveryAttempted(0));
                assertFalse(log.isAcknowledged(0),
                        "a failed BODY write must not be acknowledged as a delivered noAck message");
                assertTrue(log.read(0).isPresent(), "the single segment must not be reclaimed");
                AmqpBroker.ChannelSession observer = broker.openChannel(777, 1, new NoopSink());
                assertEquals(1, broker.declare(observer, new AmqpCommand.QueueDeclare(1, 0,
                        "noack.failed", true, true, false, false, false, Map.of())).messageCount());
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    @Test
    void manualAckGetRequeuesAfterBodyWriteFailureAndIsStillRecoverable() throws Exception {
        Path root = tempDir.resolve("manual-body-failure");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpServerProperties properties = properties();
            AmqpBroker broker = new AmqpBroker(properties, store);
            FailBodyWrites failing = new FailBodyWrites();
            EmbeddedChannel channel = open(properties, broker, failing);
            try {
                channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.QueueDeclare(
                        1, 0, "manual.failed", false, true, false, false, false, Map.of())));
                assertNotNull(read(channel));
                publishPersistent(channel, "manual.failed", "must-survive-manual-failure");
                QueueLog log = store.openQueue("manual.failed");

                channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.BasicGet(
                        1, 0, "manual.failed", false)));
                channel.runPendingTasks();

                assertEquals(1, failing.failed);
                assertFalse(channel.isActive());
                assertTrue(log.wasDeliveryAttempted(0));
                assertFalse(log.isAcknowledged(0));
                AmqpBroker.ChannelSession observer = broker.openChannel(778, 1, new NoopSink());
                assertEquals(1, broker.declare(observer, new AmqpCommand.QueueDeclare(1, 0,
                        "manual.failed", true, true, false, false, false, Map.of())).messageCount(),
                        "connection cleanup must requeue the unacked manual delivery");
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    private static final class FailBodyWrites extends ChannelOutboundHandlerAdapter {
        int failed;

        @Override
        public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
            if (message instanceof AmqpFrame frame && frame.type() == AmqpFrameType.BODY) {
                ReferenceCountUtil.release(message);
                failed++;
                promise.tryFailure(new IOException("injected outbound BODY write failure"));
                return;
            }
            context.write(message, promise);
        }
    }

    private static final class NoopSink implements AmqpBroker.Sink {
        @Override public void send(AmqpCommand command) { }
        @Override public void sendContent(byte[] headerPayload, byte[] body) { }
        @Override public boolean isActive() { return true; }
        @Override public int maxFrameSize() { return AmqpConstants.DEFAULT_FRAME_MAX; }
    }

    private static EmbeddedChannel open(AmqpServerProperties properties, AmqpBroker broker,
                                        FailBodyWrites failing) {
        EmbeddedChannel channel = new EmbeddedChannel(failing,
                new AmqpConnectionHandler(properties, System::nanoTime, broker));
        channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
        read(channel);
        channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.ConnectionStartOk(
                Map.of(), "PLAIN", PLAIN_GUEST, "en_US")));
        AmqpCommand.ConnectionTune tune = (AmqpCommand.ConnectionTune) read(channel);
        channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.ConnectionTuneOk(
                tune.channelMax(), tune.frameMax(), 0)));
        channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.ConnectionOpen("/", "", false)));
        read(channel);
        channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.ChannelOpen(1, "")));
        read(channel);
        return channel;
    }

    private static AmqpCommand read(EmbeddedChannel channel) {
        AmqpFrame frame = (AmqpFrame) channel.readOutbound();
        return frame == null ? null : AmqpCommandCodec.decode(frame);
    }

    private static void publishPersistent(EmbeddedChannel channel, String queue, String text) {
        byte[] body = text.getBytes(StandardCharsets.UTF_8);
        byte[] header = ByteBuffer.allocate(15).putShort((short) 60).putShort((short) 0)
                .putLong(body.length).putShort((short) 0x1000).put((byte) 2).array();
        channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.BasicPublish(
                1, 0, "", queue, false, false)));
        channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, header));
        channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, body));
    }

    private static AmqpServerProperties properties() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMaxMessageSize(1_048_576);
        properties.setFrameMax(AmqpConstants.DEFAULT_FRAME_MAX);
        properties.setHeartbeat(0);
        return properties;
    }
}
