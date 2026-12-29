package com.project.mq.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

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

    private volatile int maxFrameSize;
    private volatile long maxPayloadSize;
    /** How long a partial frame may occupy the cumulative buffer without completing. */
    private static final long PARTIAL_FRAME_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(60);
    private volatile ChannelHandlerContext context;
    private ScheduledFuture<?> partialFrameTimeout;
    private boolean partialFramePending;
    private boolean partialPaused;
    private long partialDeadlineNanos;
    private long partialRemainingNanos;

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

    /**
     * Applies a valid lower negotiated frame-max immediately. The decoder also observes
     * connection.tune-ok as it is decoded so frames following it in the same network read
     * cannot use the larger pre-negotiation buffer limit.
     */
    public void setMaxFrameSize(int maxFrameSize) {
        if (maxFrameSize < AmqpConstants.FRAME_OVERHEAD) {
            throw new IllegalArgumentException("maxFrameSize must be at least "
                    + AmqpConstants.FRAME_OVERHEAD + ", got " + maxFrameSize);
        }
        this.maxFrameSize = maxFrameSize;
        this.maxPayloadSize = (long) maxFrameSize - AmqpConstants.FRAME_OVERHEAD;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
        super.handlerAdded(ctx);
        this.context = ctx;
        // ByteToMessageDecoder.handlerRemoved is final; the close future runs on the event
        // loop and is the reliable place to release the partial-frame timer.
        ctx.channel().closeFuture().addListener(ignored -> {
            clearPartialFrame();
            this.context = null;
        });
    }

    @Override
    protected void decode(ChannelHandlerContext context, ByteBuf in, List<Object> out) {
        if (this.context == null) this.context = context;
        try {
            decodeFrame(context, in, out);
        } catch (RuntimeException | Error failure) {
            clearPartialFrame();
            throw failure;
        }
    }

    private void decodeFrame(ChannelHandlerContext context, ByteBuf in, List<Object> out) {
        if (in.readableBytes() < AmqpConstants.FRAME_HEADER_SIZE) {
            markPartialFrame();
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
        long effectiveMaxPayload = maxPayloadSize;
        if (payloadSize > effectiveMaxPayload) {
            throw FrameProtocolException.frameError("Frame payload size " + payloadSize
                    + " exceeds max payload " + effectiveMaxPayload + " for frame-max " + maxFrameSize);
        }
        if (type.get() == AmqpFrameType.HEARTBEAT && (channel != 0 || payloadSize != 0)) {
            throw FrameProtocolException.frameError("Heartbeat frame must use channel 0 and "
                    + "payload size 0 (channel=" + channel + ", size=" + payloadSize + ")");
        }

        long wireLength = (long) AmqpConstants.FRAME_HEADER_SIZE + payloadSize + 1;
        if (in.readableBytes() < wireLength) {
            markPartialFrame();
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
        clearPartialFrame();
        AmqpFrame decoded = AmqpFrame.fromOwnedPayload(type.get(), channel, payload);
        out.add(decoded);
        observeTuneOk(decoded);
    }

    private void markPartialFrame() {
        if (partialFramePending) return;
        ChannelHandlerContext current = this.context;
        if (current == null) return;
        partialFramePending = true;
        partialDeadlineNanos = System.nanoTime() + PARTIAL_FRAME_TIMEOUT_NANOS;
        partialRemainingNanos = PARTIAL_FRAME_TIMEOUT_NANOS;
        if (!partialPaused) {
            schedulePartialTimer(PARTIAL_FRAME_TIMEOUT_NANOS);
        }
    }

    private void schedulePartialTimer(long delayNanos) {
        cancelPartialTimer();
        ChannelHandlerContext current = this.context;
        if (current == null) return;
        partialFrameTimeout = current.executor().schedule(this::partialFrameTimedOut,
                Math.max(0, delayNanos), TimeUnit.NANOSECONDS);
    }

    private void partialFrameTimedOut() {
        partialFrameTimeout = null;
        if (!partialFramePending || partialPaused) return;
        ChannelHandlerContext active = this.context;
        if (active == null || !active.channel().isActive()) return;
        partialFramePending = false;
        active.fireExceptionCaught(FrameProtocolException.frameError(
                "Incomplete frame did not complete within "
                        + TimeUnit.NANOSECONDS.toSeconds(PARTIAL_FRAME_TIMEOUT_NANOS) + " s"));
    }

    /**
     * Freezes the partial-frame deadline while the connection intentionally stops reading
     * (outbound or admission backpressure). The bytes may already be queued in the socket;
     * the server's own read pause must not turn into a FRAME-ERROR timeout.
     */
    public void setReadPaused(boolean paused) {
        ChannelHandlerContext current = this.context;
        if (current == null) return;
        try {
            current.executor().execute(() -> setReadPausedOnEventLoop(paused));
        } catch (RuntimeException ignored) {
            // Executor is shutting down; the close listener cancels the timer.
        }
    }

    private void setReadPausedOnEventLoop(boolean paused) {
        if (partialPaused == paused) return;
        if (paused) {
            partialPaused = true;
            if (partialFramePending && partialFrameTimeout != null) {
                partialRemainingNanos = Math.max(0, partialDeadlineNanos - System.nanoTime());
                cancelPartialTimer();
            }
        } else {
            partialPaused = false;
            if (partialFramePending && partialFrameTimeout == null) {
                if (partialRemainingNanos <= 0) {
                    partialFrameTimedOut();
                } else {
                    partialDeadlineNanos = System.nanoTime() + partialRemainingNanos;
                    schedulePartialTimer(partialRemainingNanos);
                }
            }
        }
    }

    private void clearPartialFrame() {
        partialFramePending = false;
        cancelPartialTimer();
    }

    private void cancelPartialTimer() {
        ScheduledFuture<?> task = partialFrameTimeout;
        partialFrameTimeout = null;
        if (task != null) {
            try {
                task.cancel(false);
            } catch (RuntimeException ignored) {
                // The event loop is shutting down; the callback re-checks active state.
            }
        }
    }

    /**
     * A tune-ok frame can be followed in the same read by frames that must already obey
     * the newly selected smaller limit. This hook mirrors the connection handler's valid
     * negotiation without allowing the decoder to raise or invalidly lower its limit.
     */
    private void observeTuneOk(AmqpFrame frame) {
        if (frame.type() != AmqpFrameType.METHOD || frame.channel() != 0) {
            return;
        }
        byte[] payload = frame.payloadView();
        if (payload.length < 12
                || (((payload[0] & 0xFF) << 8) | (payload[1] & 0xFF)) != AmqpMethod.CONNECTION_TUNE_OK.classId()
                || (((payload[2] & 0xFF) << 8) | (payload[3] & 0xFF)) != AmqpMethod.CONNECTION_TUNE_OK.methodId()) {
            return;
        }
        long negotiated = ((long) (payload[6] & 0xFF) << 24)
                | ((long) (payload[7] & 0xFF) << 16)
                | ((long) (payload[8] & 0xFF) << 8)
                | (payload[9] & 0xFF);
        int current = maxFrameSize;
        if (negotiated >= AmqpConstants.FRAME_MIN_SIZE && negotiated <= current) {
            setMaxFrameSize((int) negotiated);
        }
    }
}
