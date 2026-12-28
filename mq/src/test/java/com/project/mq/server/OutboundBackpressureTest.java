package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand.ConnectionOpen;
import com.project.mq.protocol.AmqpCommand.ConnectionStartOk;
import com.project.mq.protocol.AmqpCommand.ConnectionTuneOk;
import com.project.mq.protocol.AmqpCommand.ChannelOpen;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpProtocolHeader;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.stream.ChunkedWriteHandler;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Non-content frames share the bounded outbound accounting with content. A peer that
 * pipelines commands without reading the replies must not grow the outbound buffer
 * without limit.
 */
class OutboundBackpressureTest {

    private static final byte[] PLAIN_GUEST =
            "\0guest\0guest".getBytes(StandardCharsets.UTF_8);

    @Test
    void methodRepliesPauseReadsAndResumeOnlyAfterOutputDrains() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHeartbeat(0);
        AmqpBroker broker = new AmqpBroker(properties);
        HoldingWrites blocker = new HoldingWrites();
        EmbeddedChannel channel = new EmbeddedChannel(blocker, new ChunkedWriteHandler(),
                new AmqpConnectionHandler(properties, System::nanoTime, broker));
        try {
            completeHandshake(channel, properties);
            while (channel.readOutbound() != null) {
                // Drain handshake replies while writes are allowed to complete normally.
            }
            blocker.hold = true;

            String queue = "q".repeat(255);
            for (int i = 0; i < 1_200; i++) {
                channel.writeInbound(AmqpCommandCodec.encode(new QueueDeclare(
                        1, 0, queue, false, false, false, false, false, Map.of())));
            }
            assertFalse(channel.config().isAutoRead(),
                    "the outbound high watermark must stop reads as soon as it is crossed");
            channel.runPendingTasks();

            assertTrue(channel.isActive());
            assertFalse(channel.config().isAutoRead(),
                    "method replies must count toward the outbound high watermark and stop reads");

            int beforeExtra = blocker.writes;
            channel.writeInbound(AmqpCommandCodec.encode(new QueueDeclare(
                    1, 0, queue, false, false, false, false, false, Map.of())));
            channel.runPendingTasks();
            assertEquals(beforeExtra, blocker.writes,
                    "commands read before the pause are held until outbound capacity returns");

            blocker.completeAll();
            channel.runPendingTasks();
            channel.runPendingTasks();

            assertTrue(channel.config().isAutoRead(),
                    "reads must resume after the outbound backlog drains below the low watermark");
            assertEquals(1_201, blocker.writes,
                    "all commands read before the pause, including the later one, are answered once after it lifts");
        } finally {
            blocker.hold = false;
            blocker.completeAll();
            channel.finishAndReleaseAll();
        }
    }

    private static void completeHandshake(EmbeddedChannel channel, AmqpServerProperties properties) {
        channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                Map.of(), "PLAIN", PLAIN_GUEST, "en_US")));
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(
                properties.getChannelMax(), properties.getFrameMax(), 0)));
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
        channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
    }

    /**
     * Releases intercepted frames and leaves their promises incomplete, modelling a peer
     * that does not drain the socket. The handler must account these writes by wire size.
     */
    private static final class HoldingWrites extends ChannelOutboundHandlerAdapter {
        private final List<ChannelPromise> pending = new ArrayList<>();
        private boolean hold;
        private int writes;

        @Override
        public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
            if (!hold) {
                context.write(message, promise);
                return;
            }
            ReferenceCountUtil.release(message);
            writes++;
            pending.add(promise);
        }

        private void completeAll() {
            List<ChannelPromise> copy = List.copyOf(pending);
            pending.clear();
            for (ChannelPromise promise : copy) {
                promise.trySuccess();
            }
        }
    }
}
