package com.project.mq.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

import java.util.Objects;

/**
 * Netty outbound encoder for complete AMQP frames.
 *
 * <p>The configured maximum is the total on-wire frame size, including the 8-byte framing
 * overhead, matching AMQP's frame-max negotiation semantics.</p>
 */
public final class AmqpFrameEncoder extends MessageToByteEncoder<AmqpFrame> {

    private volatile int maxFrameSize;

    public AmqpFrameEncoder() {
        this(AmqpConstants.DEFAULT_FRAME_MAX);
    }

    public AmqpFrameEncoder(int maxFrameSize) {
        setMaxFrameSize(maxFrameSize);
    }

    /**
     * Applies the connection's negotiated limit after tune-ok. The encoder is constructed
     * with the server configuration maximum; content must never exceed the smaller value
     * agreed by the client.
     */
    public void setMaxFrameSize(int maxFrameSize) {
        if (maxFrameSize < AmqpConstants.FRAME_OVERHEAD) {
            throw new IllegalArgumentException("maxFrameSize must be at least "
                    + AmqpConstants.FRAME_OVERHEAD + ", got " + maxFrameSize);
        }
        this.maxFrameSize = maxFrameSize;
    }

    public int maxFrameSize() {
        return maxFrameSize;
    }

    /** Caller transfers ownership of the complete wire buffer to Netty on write. */
    public static ByteBuf encodeBody(io.netty.buffer.ByteBufAllocator allocator, int channel,
                                     byte[] body, int offset, int length, int frameMax) {
        Objects.checkFromIndexSize(offset, length, body.length);
        if (channel < 1 || channel > AmqpConstants.MAX_CHANNEL_ID
                || (long) length + AmqpConstants.FRAME_OVERHEAD > frameMax) {
            throw new IllegalArgumentException("invalid BODY channel or size");
        }
        int size = length + AmqpConstants.FRAME_OVERHEAD;
        ByteBuf out = allocator.ioBuffer(size, size);
        try {
            return out.writeByte(AmqpFrameType.BODY.wireValue()).writeShort(channel).writeInt(length)
                    .writeBytes(body, offset, length).writeByte(AmqpConstants.FRAME_END);
        } catch (Throwable failure) {
            out.release();
            throw failure;
        }
    }

    @Override
    protected void encode(ChannelHandlerContext context, AmqpFrame frame, ByteBuf out) {
        Objects.requireNonNull(frame, "frame");
        if (frame.wireSize() > maxFrameSize) {
            throw FrameProtocolException.frameError("Outbound frame payload size "
                    + frame.payloadSize() + " exceeds max payload " + (maxFrameSize - AmqpConstants.FRAME_OVERHEAD)
                    + " for frame-max " + maxFrameSize);
        }
        out.writeByte(frame.type().wireValue());
        out.writeShort(frame.channel());
        out.writeInt(frame.payloadSize());
        frame.writePayloadTo(out);
        out.writeByte(AmqpConstants.FRAME_END);
    }
}
