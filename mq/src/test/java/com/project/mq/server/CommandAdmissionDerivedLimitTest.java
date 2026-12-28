package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.ChannelOpen;
import com.project.mq.protocol.AmqpCommand.ConnectionOpen;
import com.project.mq.protocol.AmqpCommand.ConnectionStartOk;
import com.project.mq.protocol.AmqpCommand.ConnectionTuneOk;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpProtocolHeader;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A maximum-size legal message at the smallest negotiated frame-max must fit the command
 * admission window. Congestion pauses reading and later replays held frames instead of
 * silently closing a valid TCP connection.
 */
class CommandAdmissionDerivedLimitTest {

    private static final int MIN_PAYLOAD = 8192 - 8;
    private static final int BODY_FRAMES = 2_051;

    @Test
    void oneLegalMaximumMessageAtMinimumFrameMaxFitsWithoutClosing() {
        CommandAdmission admission = new CommandAdmission();
        EmbeddedChannel channel = new EmbeddedChannel(
                admission.guard(new AmqpConnectionHandler(new AmqpServerProperties())));
        try {
            channel.writeInbound(AmqpCommandCodec.encode(new BasicPublish(
                    1, 0, "", "maximum", false, false)));
            channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, header(16L << 20)));
            for (int i = 0; i < BODY_FRAMES; i++) {
                int size = i + 1 == BODY_FRAMES ? 16 : MIN_PAYLOAD;
                channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[size]));
            }
            channel.runPendingTasks();

            assertTrue(channel.isActive(),
                    "a single 16 MiB message at frame-max 8192 needs 2053 data frames and must not close");
            assertEquals(2 + BODY_FRAMES, releaseAll(channel));
        } finally {
            releaseAll(channel);
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void congestionPausesReadsReplaysEveryFrameInOrderAndThenResumes() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHeartbeat(0);
        CommandAdmission admission = new CommandAdmission(properties);
        AmqpConnectionHandler handler = new AmqpConnectionHandler(properties);
        HoldingInbound barrier = new HoldingInbound();
        EmbeddedChannel channel = new EmbeddedChannel(admission.guard(handler), barrier, handler);
        int total = 2_400;
        try {
            for (int i = 0; i < total; i++) {
                channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, body(i)));
            }
            assertFalse(channel.config().isAutoRead(),
                    "admission pressure must stop socket reads immediately on the I/O thread");
            channel.runPendingTasks();

            assertTrue(channel.isActive(), "normal congestion must pause, not close a valid connection");
            assertFalse(channel.config().isAutoRead(),
                    "reaching the derived admission high watermark must stop the read loop");
            int firstBatch = barrier.heldCount();
            assertTrue(firstBatch > 0 && firstBatch < total,
                    "frames beyond the high watermark must wait in the admission queue");

            int released = barrier.releaseAll();
            channel.runPendingTasks();
            channel.runPendingTasks();
            while (!channel.config().isAutoRead()) {
                if (barrier.heldCount() == 0) {
                    channel.runPendingTasks();
                    if (channel.config().isAutoRead()) break;
                    assertTrue(barrier.heldCount() > 0, "deferred frames were not replayed after capacity returned");
                }
                released += barrier.releaseAll();
                channel.runPendingTasks();
                channel.runPendingTasks();
            }
            released += barrier.releaseAll();
            channel.runPendingTasks();

            assertEquals(total, released, "every accepted frame must be replayed exactly once");
            assertEquals(java.util.stream.IntStream.range(0, total).boxed().toList(),
                    barrier.receivedOrder, "admission deferral must preserve wire frame order");
            assertTrue(channel.isActive());
            assertTrue(channel.config().isAutoRead(), "reads must resume after the backlog drains");
        } finally {
            barrier.releaseAll();
            channel.runPendingTasks();
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void frameMax8192PipelinedMaximumMessageIsAssembledWithoutClosing() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHeartbeat(0);
        properties.setFrameMax(8192);
        CommandAdmission admission = new CommandAdmission(properties);
        AmqpBroker broker = new AmqpBroker(properties);
        AmqpConnectionHandler handler = new AmqpConnectionHandler(properties, System::nanoTime, broker);
        HoldingInbound barrier = new HoldingInbound();
        EmbeddedChannel channel = new EmbeddedChannel(admission.guard(handler), barrier, handler);
        try {
            barrier.hold = false;
            channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                    Map.of(), "PLAIN",
                    "\0guest\0guest".getBytes(StandardCharsets.UTF_8), "en_US")));
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(
                    properties.getChannelMax(), properties.getFrameMax(), 0)));
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
            channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
            channel.writeInbound(AmqpCommandCodec.encode(new QueueDeclare(
                    1, 0, "maximum", false, false, false, false, false, Map.of())));
            while (channel.readOutbound() != null) {
                // Drain handshake/channel/declare replies.
            }
            barrier.hold = true;

            channel.writeInbound(AmqpCommandCodec.encode(new BasicPublish(
                    1, 0, "", "maximum", false, false)));
            channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, header(16L << 20)));
            for (int i = 0; i < BODY_FRAMES; i++) {
                int size = i + 1 == BODY_FRAMES ? 16 : MIN_PAYLOAD;
                channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[size]));
            }
            channel.runPendingTasks();

            assertTrue(channel.isActive());
            assertEquals(2 + BODY_FRAMES, barrier.heldCount(),
                    "the whole legal message must pass admission while the connection is busy");
            barrier.forwardAll();
            channel.runPendingTasks();

            assertTrue(channel.isActive());
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
            assertEquals(1, broker.resourceSnapshot().retainedMessages(),
                    "the frame-max 8192, 16 MiB pipelined message must be assembled intact");
        } finally {
            barrier.forwardAll();
            channel.runPendingTasks();
            channel.finishAndReleaseAll();
        }
    }

    private static int releaseAll(EmbeddedChannel channel) {
        int count = 0;
        CommandAdmission.Request request;
        while ((request = channel.readInbound()) != null) {
            request.release().run();
            count++;
        }
        return count;
    }

    private static byte[] header(long bodySize) {
        return ByteBuffer.allocate(14)
                .putShort((short) 60)
                .putShort((short) 0)
                .putLong(bodySize)
                .putShort((short) 0)
                .array();
    }

    private static byte[] body(int index) {
        return ByteBuffer.allocate(16).putInt(index).array();
    }

    private static final class HoldingInbound extends ChannelInboundHandlerAdapter {
        private final List<CommandAdmission.Request> held = new ArrayList<>();
        private final List<Integer> receivedOrder = new ArrayList<>();
        private ChannelHandlerContext context;
        private boolean hold = true;

        @Override
        public void channelRead(ChannelHandlerContext context, Object message) {
            this.context = context;
            if (hold) {
                CommandAdmission.Request request = (CommandAdmission.Request) message;
                held.add(request);
                if (request.message() instanceof AmqpFrame frame && frame.type() == AmqpFrameType.BODY) {
                    receivedOrder.add(ByteBuffer.wrap(frame.payload()).getInt());
                }
            } else {
                context.fireChannelRead(message);
            }
        }

        private int heldCount() {
            return held.size();
        }

        private int releaseAll() {
            List<CommandAdmission.Request> copy = List.copyOf(held);
            held.clear();
            for (CommandAdmission.Request request : copy) {
                request.release().run();
            }
            return copy.size();
        }

        private int forwardAll() {
            List<CommandAdmission.Request> copy = List.copyOf(held);
            held.clear();
            for (CommandAdmission.Request request : copy) {
                context.fireChannelRead(request);
            }
            return copy.size();
        }
    }
}
