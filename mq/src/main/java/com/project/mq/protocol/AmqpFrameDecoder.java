package com.project.mq.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * Incremental AMQP 0-9-1 frame decoder for Netty.
 *
 * <p>A frame is emitted only after all {@code 7 + payload-size + 1} bytes are available.
 * Bytes belonging to a partial header or payload remain buffered for the next read, while
 * any number of complete frames in one read are emitted in order. Invalid headers fail as
 * soon as the seven-byte header is visible rather than waiting for an oversized payload to
 * arrive.</p>
 *
 * <p>The maximum is the total on-wire frame size (header + payload + frame-end). The default
 * is RabbitMQ's documented frame-max default of 131072; the effective limit is negotiated by
 * a later connection layer.</p>
 */
public final class AmqpFrameDecoder extends ByteToMessageDecoder {

    private final int maxFrameSize;
    private final long maxPayloadSize;

    public AmqpFrameDecoder() {
        this(AmqpConstants.DEFAULT_FRAME_MAX);
    }

    public AmqpFrameDecoder(int maxFrameSize) {
        if (maxFrameSize < AmqpConstants.FRAME_OVERHEAD) {
            throw new IllegalArgumentException("maxFrameSize must be at least "
                    + AmqpConstants.FRAME_OVERHEAD + ", got " + maxFrameSize);
        }
        this.maxFrameSize = maxFrameSize;
        this.maxPayloadSize = (long) maxFrameSize - AmqpConstants.FRAME_OVERHEAD;
    }

    public int maxFrameSize() {
        return maxFrameSize;
    }

    @Override
    protected void decode(ChannelHandlerContext context, ByteBuf in, List<Object> out) {
        if (in.readableBytes() < AmqpConstants.FRAME_HEADER_SIZE) {
            return;
        }

        int start = in.readerIndex();
        int rawType = in.getUnsignedByte(start);
        Optional<AmqpFrameType> type = AmqpFrameType.find(rawType);
        if (type.isEmpty()) {
            throw FrameProtocolException.frameError(
                    "Unknown frame type " + rawType + " (expected 1, 2, 3 or 8)");
        }

        int channel = in.getUnsignedShort(start + 1);
        long payloadSize = in.getUnsignedInt(start + 3);
        if (payloadSize > maxPayloadSize) {
            throw FrameProtocolException.frameError("Frame payload size " + payloadSize
                    + " exceeds max payload " + maxPayloadSize + " for frame-max " + maxFrameSize);
        }
        if (type.get() == AmqpFrameType.HEARTBEAT && (channel != 0 || payloadSize != 0)) {
            throw FrameProtocolException.frameError("Heartbeat frame must use channel 0 and "
                    + "payload size 0 (channel=" + channel + ", size=" + payloadSize + ")");
        }

        long wireLength = (long) AmqpConstants.FRAME_HEADER_SIZE + payloadSize + 1;
        if (in.readableBytes() < wireLength) {
            return;
        }

        int payloadStart = start + AmqpConstants.FRAME_HEADER_SIZE;
        int endOffset = start + (int) wireLength - 1;
        int frameEnd = in.getUnsignedByte(endOffset);
        if (frameEnd != AmqpConstants.FRAME_END) {
            throw FrameProtocolException.frameError(String.format(Locale.ROOT,
                    "Invalid frame-end octet 0x%02X; expected 0x%02X from the wire",
                    frameEnd, AmqpConstants.FRAME_END));
        }

        byte[] payload = new byte[(int) payloadSize];
        in.getBytes(payloadStart, payload);
        in.readerIndex(start + (int) wireLength);
        out.add(new AmqpFrame(type.get(), channel, payload));
    }
}
