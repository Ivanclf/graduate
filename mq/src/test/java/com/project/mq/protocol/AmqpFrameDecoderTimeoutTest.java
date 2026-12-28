package com.project.mq.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AmqpFrameDecoderTimeoutTest {

    private static EmbeddedChannel channel(AtomicReference<Throwable> failure) {
        return new EmbeddedChannel(new AmqpFrameDecoder(131_072), new ChannelInboundHandlerAdapter() {
            @Override
            public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
                failure.set(cause);
            }
        });
    }

    private static ByteBuf partialFrame() {
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeByte(AmqpConstants.FRAME_BODY);
        buffer.writeShort(1);
        buffer.writeInt(100);
        buffer.writeBytes(new byte[10]);
        return buffer;
    }

    @Test
    void incompleteFrameIsRejectedAfterThePartialFrameDeadline() {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        EmbeddedChannel channel = channel(failure);
        try {
            channel.writeInbound(partialFrame());
            assertNull(failure.get());
            channel.advanceTimeBy(61, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();

            assertNotNull(failure.get(), "a half-received frame must not occupy the cumulative buffer forever");
            assertInstanceOf(FrameProtocolException.class, failure.get());
            assertTrue(failure.get().getMessage().contains("Incomplete frame"), failure.get().getMessage());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void completedFrameCancelsThePartialFrameDeadline() {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        EmbeddedChannel channel = channel(failure);
        try {
            ByteBuf complete = Unpooled.buffer();
            complete.writeByte(AmqpConstants.FRAME_BODY);
            complete.writeShort(1);
            complete.writeInt(10);
            complete.writeBytes(new byte[10]);
            complete.writeByte(AmqpConstants.FRAME_END);
            channel.writeInbound(complete);
            AmqpFrame frame = channel.readInbound();
            assertNotNull(frame);
            assertEquals(10, frame.payloadSize());

            channel.advanceTimeBy(61, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();
            assertNull(failure.get(), "a completed frame must cancel its timeout");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void serverReadPauseFreezesThePartialFrameDeadline() {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AmqpFrameDecoder decoder = new AmqpFrameDecoder(131_072);
        EmbeddedChannel channel = new EmbeddedChannel(decoder, new ChannelInboundHandlerAdapter() {
            @Override
            public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
                failure.set(cause);
            }
        });
        try {
            channel.writeInbound(partialFrame());
            decoder.setReadPaused(true);
            channel.runPendingTasks();
            channel.advanceTimeBy(120, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();
            assertNull(failure.get(), "the server-imposed read pause must freeze the partial-frame deadline");

            decoder.setReadPaused(false);
            channel.runPendingTasks();
            channel.advanceTimeBy(61, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();
            assertNotNull(failure.get(), "the remaining partial-frame time runs again after resume");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

}
