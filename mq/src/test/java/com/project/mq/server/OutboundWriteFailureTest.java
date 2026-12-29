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
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.Delayed;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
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

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void failedDirectReplyTerminatesConnectionAndReleasesExclusiveQueue(boolean cancel) {
        var props = properties();
        var broker = new AmqpBroker(props);
        var channel = open(props, broker, new ChannelOutboundHandlerAdapter() {
            @Override public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                if (msg instanceof AmqpFrame frame && frame.type() == AmqpFrameType.METHOD
                        && AmqpCommandCodec.decode(frame) instanceof AmqpCommand.QueueDeclareOk) {
                    if (cancel) promise.cancel(false);
                    else promise.tryFailure(new IOException("declare-ok failed"));
                } else ctx.write(msg, promise);
            }
        });
        try {
            var declare = new AmqpCommand.QueueDeclare(
                    1, 0, "exclusive", false, false, true, false, false, Map.of());
            channel.writeInbound(AmqpCommandCodec.encode(declare));
            channel.runPendingTasks();
            assertFalse(channel.isActive());
            var other = broker.openChannel(Long.MAX_VALUE, 1, new NoopSink());
            assertEquals("exclusive", broker.declare(other, declare).queue());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = AmqpFrameType.class, names = {"METHOD", "HEADER"})
    void failedDeliveryPartDoesNotWaitForStalledBody(AmqpFrameType part) {
        var props = properties();
        var broker = new AmqpBroker(props);
        var blocker = new ChannelOutboundHandlerAdapter() {
            boolean active;
            ChannelPromise body;

            @Override public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                if (active && msg instanceof AmqpFrame frame && frame.type() == part) {
                    promise.tryFailure(new IOException("failed " + part));
                } else if (active && msg instanceof AmqpFrame frame && frame.type() == AmqpFrameType.BODY) {
                    body = promise;
                } else ctx.write(msg, promise);
            }
        };
        var channel = open(props, broker, blocker);
        try {
            var declare = new AmqpCommand.QueueDeclare(1, 0, "stalled", false,
                    false, false, false, false, Map.of());
            channel.writeInbound(AmqpCommandCodec.encode(declare));
            read(channel);
            publishPersistent(channel, "stalled", "preserve");
            blocker.active = true;
            channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.BasicGet(1, 0, "stalled", true)));
            channel.runPendingTasks();
            assertNotNull(blocker.body);
            assertFalse(channel.isActive());
            blocker.body.trySuccess();
            channel.runPendingTasks();
            var other = broker.openChannel(Long.MAX_VALUE, 1, new NoopSink());
            assertEquals(1, broker.declare(other, declare).messageCount());
            assertEquals(0, broker.resourceSnapshot().deliveryOutstandingBytes());
        } finally {
            if (blocker.body != null) blocker.body.trySuccess();
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void fragmentedGetFlushesMethodHeaderAndAllBodyFramesTogether() {
        var properties = properties();
        properties.setFrameMax(AmqpConstants.FRAME_MIN_SIZE);
        var counter = new ChannelOutboundHandlerAdapter() {
            int flushes;
            @Override public void flush(ChannelHandlerContext context) {
                flushes++;
                context.flush();
            }
        };
        var channel = open(properties, new AmqpBroker(properties), counter);
        try {
            channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.QueueDeclare(
                    1, 0, "fragment", false, false, false, false, false, Map.of())));
            read(channel);
            int size = AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
            channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.BasicPublish(
                    1, 0, "", "fragment", false, false)));
            byte[] header = ByteBuffer.allocate(14).putShort((short) 60).putShort((short) 0)
                    .putLong(2L * size + 1).putShort((short) 0).array();
            channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, header));
            for (int n : new int[]{size, size, 1}) {
                channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[n]));
            }
            counter.flushes = 0;
            channel.writeInbound(AmqpCommandCodec.encode(new AmqpCommand.BasicGet(1, 0, "fragment", true)));
            assertEquals(1, counter.flushes);
            assertTrue(read(channel) instanceof AmqpCommand.BasicGetOk);
            assertEquals(AmqpFrameType.HEADER, ((AmqpFrame) channel.readOutbound()).type());
            for (int n : new int[]{size, size, 1}) {
                assertEquals(n, ((AmqpFrame) channel.readOutbound()).payloadSize());
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {0, 1, 2})
    void noAckGetIsNotAcknowledgedWhenTheBodyWriteFutureFailsEvenIfChannelStaysOpen(int mode) throws Exception {
        Path root = tempDir.resolve("noack-body-failure");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpServerProperties properties = properties();
            properties.setDirectBodyEncoding(mode != 0);
            properties.setReuseInboundBody(mode != 0);
            AmqpBroker broker = new AmqpBroker(properties, store);
            FailBodyWrites failing = new FailBodyWrites();
            failing.cancel = mode == 2;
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
                if (mode != 0) assertEquals(0, failing.buffer.refCnt());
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

    @Test
    void rejectedTimerCancellationDoesNotPreventOutboundFailureFromClosingTransport() throws Exception {
        var properties = properties();
        var handler = new AmqpConnectionHandler(properties);
        var channel = new EmbeddedChannel(handler);
        try {
            Field readPauseTimeout = AmqpConnectionHandler.class.getDeclaredField("readPauseTimeout");
            readPauseTimeout.setAccessible(true);
            readPauseTimeout.set(handler, rejectingCancelFuture());

            Method outboundFailed = AmqpConnectionHandler.class.getDeclaredMethod(
                    "outboundFailed", ChannelHandlerContext.class, Throwable.class);
            outboundFailed.setAccessible(true);
            ChannelHandlerContext context = channel.pipeline().context(handler);
            assertDoesNotThrow(() -> outboundFailed.invoke(
                    handler, context, new IOException("injected outbound failure")));
            assertFalse(channel.isActive(),
                    "a rejected timer cancellation must not skip closing the failed transport");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void rejectedTimerCancellationDoesNotPreventHeartbeatExpiryFromClosingTransport() throws Exception {
        var properties = properties();
        var handler = new AmqpConnectionHandler(properties);
        var channel = new EmbeddedChannel(handler);
        try {
            Field heartbeatSeconds = AmqpConnectionHandler.class.getDeclaredField("heartbeatSeconds");
            heartbeatSeconds.setAccessible(true);
            heartbeatSeconds.setInt(handler, 1);
            Field state = AmqpConnectionHandler.class.getDeclaredField("state");
            state.setAccessible(true);
            @SuppressWarnings({"unchecked", "rawtypes"})
            Class<? extends Enum> stateType = (Class<? extends Enum>) state.getType();
            state.set(handler, Enum.valueOf(stateType, "OPEN"));
            Field lastInbound = AmqpConnectionHandler.class.getDeclaredField("lastInboundNanos");
            lastInbound.setAccessible(true);
            lastInbound.setLong(handler, System.nanoTime() - TimeUnit.SECONDS.toNanos(3));
            Field lastOutbound = AmqpConnectionHandler.class.getDeclaredField("lastOutboundNanos");
            lastOutbound.setAccessible(true);
            lastOutbound.setLong(handler, System.nanoTime());
            Field handshakeTimeout = AmqpConnectionHandler.class.getDeclaredField("handshakeTimeoutTask");
            handshakeTimeout.setAccessible(true);
            handshakeTimeout.set(handler, rejectingCancelFuture());

            Method heartbeatTick = AmqpConnectionHandler.class.getDeclaredMethod(
                    "heartbeatTick", ChannelHandlerContext.class);
            heartbeatTick.setAccessible(true);
            ChannelHandlerContext context = channel.pipeline().context(handler);
            assertDoesNotThrow(() -> heartbeatTick.invoke(handler, context));
            assertFalse(channel.isActive(),
                    "a rejected timer cancellation must not keep an expired heartbeat alive");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static ScheduledFuture<Object> rejectingCancelFuture() {
        return new ScheduledFuture<>() {
            @Override public long getDelay(TimeUnit unit) { return 0; }
            @Override public int compareTo(Delayed other) { return 0; }
            @Override public boolean cancel(boolean mayInterruptIfRunning) {
                throw new RejectedExecutionException("simulated saturated connection executor");
            }
            @Override public boolean isCancelled() { return false; }
            @Override public boolean isDone() { return false; }
            @Override public Object get() { return null; }
            @Override public Object get(long timeout, TimeUnit unit) { return null; }
        };
    }

    private static final class FailBodyWrites extends ChannelOutboundHandlerAdapter {
        int failed;
        boolean cancel;
        io.netty.buffer.ByteBuf buffer;

        @Override
        public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
            if (message instanceof AmqpFrame frame && frame.type() == AmqpFrameType.BODY
                    || message instanceof io.netty.buffer.ByteBuf) {
                if (message instanceof io.netty.buffer.ByteBuf bytes) buffer = bytes;
                ReferenceCountUtil.release(message);
                failed++;
                if (cancel) promise.cancel(false);
                else promise.tryFailure(new IOException("injected outbound BODY write failure"));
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
                                        ChannelOutboundHandlerAdapter failing) {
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
