package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand.ConnectionClose;
import com.project.mq.protocol.AmqpCommand.ConnectionOpen;
import com.project.mq.protocol.AmqpCommand.ConnectionStartOk;
import com.project.mq.protocol.AmqpCommand.ConnectionTuneOk;
import com.project.mq.protocol.AmqpCommand.ExchangeDeclare;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpProtocolHeader;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A terminal close frame is queued behind any unfinished outbound work. Closing the
 * socket must therefore never depend solely on that frame's write future.
 */
class TerminalCloseTimeoutTest {

    private static final byte[] PLAIN_GUEST =
            "\0guest\0guest".getBytes(StandardCharsets.UTF_8);

    @Test
    void frameErrorForcesSocketCloseWhenTheErrorFrameCannotBeWritten() {
        AmqpServerProperties properties = properties();
        EmbeddedChannel channel = new EmbeddedChannel(new BlockFlushes(),
                new AmqpConnectionHandler(properties));
        try {
            channel.writeInbound(new AmqpFrame(AmqpFrameType.METHOD, 0,
                    new byte[properties.getFrameMax()]));

            assertTrue(channel.isActive(), "the blocked frame-error reply has not closed the socket yet");
            channel.advanceTimeBy(6, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();
            channel.runPendingTasks();

            assertFalse(channel.isActive(),
                    "a frame-error connection must be force-closed even if its close frame never completes");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void clientConnectionCloseForcesSocketCloseWhenCloseOkCannotBeWritten() {
        AmqpServerProperties properties = properties();
        EmbeddedChannel channel = open(properties, new BlockFlushes());
        try {
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionClose(200, "OK", 0, 0)));

            assertTrue(channel.isActive(), "connection.close-ok is blocked by earlier/current output");
            channel.advanceTimeBy(6, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();
            channel.runPendingTasks();

            assertFalse(channel.isActive(),
                    "a client-initiated connection.close must not wait forever for close-ok output");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void simultaneousCloseForcesSocketCloseWhenCloseOkCannotBeWritten() {
        AmqpServerProperties properties = properties();
        EmbeddedChannel channel = open(properties, new BlockFlushes());
        try {
            channel.writeInbound(AmqpCommandCodec.encode(new ExchangeDeclare(
                    1, 0, "unsupported", "direct", false, false, false, false, false, Map.of())));
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionClose(200, "OK", 0, 0)));

            assertTrue(channel.isActive(), "the simultaneous close-ok write is still blocked");
            channel.advanceTimeBy(6, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();
            channel.runPendingTasks();

            assertFalse(channel.isActive(),
                    "the simultaneous-close path must also keep a forced socket-close deadline");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static EmbeddedChannel open(AmqpServerProperties properties, BlockFlushes blocking) {
        EmbeddedChannel channel = new EmbeddedChannel(blocking, new AmqpConnectionHandler(properties));
        channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                Map.of(), "PLAIN", PLAIN_GUEST, "en_US")));
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(
                properties.getChannelMax(), properties.getFrameMax(), 0)));
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
        return channel;
    }

    private static AmqpServerProperties properties() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHeartbeat(0);
        properties.setFrameMax(AmqpConstants.DEFAULT_FRAME_MAX);
        return properties;
    }

    /** Keeps all outbound frames queued by swallowing flushes, as a non-reading peer does. */
    private static final class BlockFlushes extends ChannelOutboundHandlerAdapter {
        @Override
        public void write(ChannelHandlerContext context, Object message,
                          io.netty.channel.ChannelPromise promise) {
            context.write(message, promise);
        }

        @Override
        public void flush(ChannelHandlerContext context) {
            // Deliberately retain the queued frames and their incomplete write promises.
        }
    }
}
