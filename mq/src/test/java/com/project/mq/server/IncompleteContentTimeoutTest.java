package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.ChannelOpen;
import com.project.mq.protocol.AmqpCommand.ConnectionOpen;
import com.project.mq.protocol.AmqpCommand.ConnectionStartOk;
import com.project.mq.protocol.AmqpCommand.ConnectionTuneOk;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.QueueDeclareOk;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpProtocolHeader;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** P1-04: incomplete content must make progress within the configured connection-local window. */
class IncompleteContentTimeoutTest {

    @TempDir
    Path root;

    private static final byte[] PLAIN_GUEST =
            "\0guest\0guest".getBytes(StandardCharsets.UTF_8);

    private final FakeClock clock = new FakeClock();
    private final AmqpServerProperties properties = new AmqpServerProperties();
    private AmqpBroker broker;
    private EmbeddedChannel channel;
    private AmqpConnectionHandler handler;

    private void open(boolean declareQueue) {
        properties.setHeartbeat(0);
        properties.setMaxReadPause(Duration.ofSeconds(300));
        properties.setMemoryHighWatermarkBytes(1_048_576);
        broker = new AmqpBroker(properties);
        handler = new AmqpConnectionHandler(properties, clock, broker);
        channel = new EmbeddedChannel(handler);
        channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                Map.of(), "PLAIN", PLAIN_GUEST, "en_US")));
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(
                properties.getChannelMax(), properties.getFrameMax(), 0)));
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
        channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
        if (declareQueue) {
            channel.writeInbound(AmqpCommandCodec.encode(
                    new QueueDeclare(1, 0, "q", false, false, false, false, false, Map.of())));
        }
        while (channel.readOutbound() != null) {
            // Drain handshake/channel/declare replies.
        }
    }

    private void startContent(long bodySize) {
        channel.writeInbound(AmqpCommandCodec.encode(
                new BasicPublish(1, 0, "", "q", false, false)));
        channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, header(bodySize)));
    }

    private static byte[] header(long bodySize) {
        return ByteBuffer.allocate(14).putShort((short) 60).putShort((short) 0)
                .putLong(bodySize).putShort((short) 0).array();
    }

    private void advance(long milliseconds) {
        clock.advance(milliseconds, TimeUnit.MILLISECONDS);
        channel.advanceTimeBy(milliseconds, TimeUnit.MILLISECONDS);
        channel.runPendingTasks();
    }

    @Test
    void contentDeadlineSurvivesNanoTimeWraparound() {
        clock.advance(Long.MAX_VALUE - TimeUnit.SECONDS.toNanos(10), TimeUnit.NANOSECONDS);
        open(true);
        try {
            startContent(100);
            advance(10_000);
            assertTrue(channel.isActive());
            advance(49_999);
            assertTrue(channel.isActive());
            advance(1);
            assertFalse(channel.isActive());
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void incompleteContentTimesOutAndReleasesAssemblyBudget() {
        open(true);
        try {
            startContent(4096);
            assertTrue(broker.resourceSnapshot().assemblingBytes() > 0);
            advance(59_999);
            assertTrue(channel.isActive());
            advance(1);

            assertFalse(channel.isActive(), "an incomplete content stream must expire");
            channel.runPendingTasks();
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void progressingContentIsNotKilled() {
        open(true);
        try {
            startContent(100);
            advance(50_000);
            channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[50]));
            advance(50_000);
            channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[50]));
            channel.runPendingTasks();

            assertTrue(channel.isActive(), "progress before each deadline must keep the connection alive");
            assertEquals(1, broker.declare(broker.openChannel(2, 1, new QuietSink()),
                    new QueueDeclare(1, 0, "q", true, false, false, false, false, Map.of())).messageCount());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void zeroLengthBodyFramesDoNotExtendTheContentDeadline() {
        open(true);
        try {
            startContent(100);
            advance(50_000);
            channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[0]));
            channel.runPendingTasks();
            assertTrue(channel.isActive());

            advance(10_000);

            assertFalse(channel.isActive(),
                    "empty BODY frames make no content progress and must not refresh the deadline");
            channel.runPendingTasks();
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void singleByteDripCannotKeepIncompleteContentAlivePastTheAbsoluteDeadline() {
        properties.setPendingContentMaxDuration(Duration.ofSeconds(120));
        open(true);
        try {
            startContent(10);
            advance(50_000);
            channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[1]));
            advance(50_000);
            channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[1]));
            advance(19_999);
            assertTrue(channel.isActive(), "the absolute deadline has not expired yet");

            advance(1);

            assertFalse(channel.isActive(),
                    "one-byte progress frames must not renew an unfinished message forever");
            channel.runPendingTasks();
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void serverReadPauseDoesNotCountAgainstTheContentDeadline() throws Exception {
        open(true);
        try {
            startContent(100);
            advance(20_000);
            ChannelHandlerContext context = channel.pipeline().context(AmqpConnectionHandler.class);
            assertNotNull(context);
            handler.requestReadPause(context, true);
            channel.runPendingTasks();

            advance(120_000);
            assertTrue(channel.isActive(), "server-induced read pause must freeze the content deadline");

            handler.requestReadPause(context, false);
            channel.runPendingTasks();
            advance(39_999);
            assertTrue(channel.isActive(), "the unused content deadline resumes after the pause");
            advance(1);
            assertFalse(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void publishHeldDuringReadPauseGetsItsOwnFullDeadlineAfterResume() throws Exception {
        open(true);
        try {
            ChannelHandlerContext context = channel.pipeline().context(AmqpConnectionHandler.class);
            assertNotNull(context);
            handler.requestReadPause(context, true);
            channel.runPendingTasks();

            channel.writeInbound(AmqpCommandCodec.encode(
                    new BasicPublish(1, 0, "", "q", false, false)));
            advance(120_000);
            assertTrue(channel.isActive());
            assertEquals(0, broker.resourceSnapshot().assemblingBytes(),
                    "the held publish must not be accepted while reads are paused");

            handler.requestReadPause(context, false);
            channel.runPendingTasks();
            assertTrue(broker.resourceSnapshot().assemblingBytes() > 0);
            advance(59_999);
            assertTrue(channel.isActive());
            advance(1);

            assertFalse(channel.isActive(),
                    "the completed read pause must not be added to the deadline of a publish dispatched after it");
            channel.runPendingTasks();
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void publishDispatchedDuringOverlappingPauseIsNotCreditedWithEarlierPauseTime() throws Exception {
        open(true);
        try {
            ChannelHandlerContext context = channel.pipeline().context(AmqpConnectionHandler.class);
            assertNotNull(context);
            handler.requestReadPause(context, true);
            channel.runPendingTasks();

            advance(30_000);
            channel.writeInbound(AmqpCommandCodec.encode(
                    new BasicPublish(1, 0, "", "q", false, false)));
            handler.requestAdmissionPause(true);
            handler.requestReadPause(context, false);
            channel.runPendingTasks();
            assertTrue(broker.resourceSnapshot().assemblingBytes() > 0,
                    "the held publish is dispatched while the admission pause keeps the content clock frozen");

            advance(120_000);
            assertTrue(channel.isActive());
            handler.requestAdmissionPause(false);
            channel.runPendingTasks();

            advance(59_999);
            assertTrue(channel.isActive());
            advance(1);

            assertFalse(channel.isActive(),
                    "only the pause time after the publish was dispatched may extend its deadline");
            channel.runPendingTasks();
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void aSecondPauseExtendsDeadlinesByOnlyItsOwnDuration() throws Exception {
        open(true);
        try {
            ChannelHandlerContext context = channel.pipeline().context(AmqpConnectionHandler.class);
            assertNotNull(context);
            handler.requestReadPause(context, true);
            channel.runPendingTasks();
            advance(30_000);
            channel.writeInbound(AmqpCommandCodec.encode(
                    new BasicPublish(1, 0, "", "q", false, false)));
            handler.requestAdmissionPause(true);
            handler.requestReadPause(context, false);
            channel.runPendingTasks();
            advance(120_000);
            handler.requestAdmissionPause(false);
            channel.runPendingTasks();

            handler.requestReadPause(context, true);
            channel.runPendingTasks();
            advance(120_000);
            handler.requestReadPause(context, false);
            channel.runPendingTasks();

            advance(59_999);
            assertTrue(channel.isActive());
            advance(1);
            assertFalse(channel.isActive(),
                    "the second pause must only add its own 120s, not the active time since the first dispatch");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void contentProgressDuringPauseCompensatesTheAbsoluteDeadlineFromThePauseStart() throws Exception {
        open(true);
        try {
            startContent(100);
            advance(30_000);
            ChannelHandlerContext context = channel.pipeline().context(AmqpConnectionHandler.class);
            assertNotNull(context);
            handler.requestReadPause(context, true);
            channel.runPendingTasks();
            advance(120_000);
            channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[1]));
            handler.requestReadPause(context, false);
            channel.runPendingTasks();

            for (int i = 0; i < 5; i++) {
                advance(50_000);
                assertTrue(channel.isActive());
                channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[1]));
                channel.runPendingTasks();
            }
            advance(19_999);
            assertTrue(channel.isActive());
            advance(1);
            assertFalse(channel.isActive(),
                    "progress during a pause must not lose the earlier part of that pause from the absolute deadline");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void reopeningAChannelDoesNotInheritThePreviousContentAbsoluteDeadline() {
        open(true);
        try {
            channel.writeInbound(AmqpCommandCodec.encode(
                    new BasicPublish(1, 0, "", "q", false, false)));
            byte[] invalidDeliveryMode = ByteBuffer.allocate(15)
                    .putShort((short) 60).putShort((short) 0)
                    .putLong(100).putShort((short) 0x1000).put((byte) 3).array();
            channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, invalidDeliveryMode));
            while (channel.readOutbound() != null) {
                // Drain the server's channel.close.
            }

            advance(59_000);
            channel.writeInbound(AmqpCommandCodec.encode(
                    new com.project.mq.protocol.AmqpCommand.ChannelCloseOk(1)));
            channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
            while (channel.readOutbound() != null) {
                // Drain reopen replies.
            }
            startContent(200);
            for (int i = 0; i < 4; i++) {
                advance(50_000);
                channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[1]));
            }
            advance(40_000);
            channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[1]));
            assertTrue(channel.isActive(), "the renewed message must not expire before its own absolute deadline");
            advance(1_000);

            assertTrue(channel.isActive(),
                    "a reopened channel must receive a fresh absolute deadline, not the stale one");
            assertTrue(broker.resourceSnapshot().assemblingBytes() > 0);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static final class FakeClock implements LongSupplier {
        private final AtomicLong nanos = new AtomicLong();

        @Override
        public long getAsLong() {
            return nanos.get();
        }

        void advance(long amount, TimeUnit unit) {
            nanos.addAndGet(unit.toNanos(amount));
        }
    }

    private static final class QuietSink implements AmqpBroker.Sink {
        @Override public void send(com.project.mq.protocol.AmqpCommand command) { }
        @Override public void sendContent(byte[] headerPayload, byte[] body) { }
        @Override public boolean isActive() { return true; }
        @Override public int maxFrameSize() { return 131_072; }
    }
}
