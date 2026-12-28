package com.project.mq.protocol;

import io.netty.buffer.ByteBuf;

import java.util.Arrays;
import java.util.Objects;

/**
 * An immutable, already-validated AMQP frame.
 *
 * <p>Public construction and {@link #payload()} both defensively copy the payload. Internal
 * decoders that have just allocated an owned array can use {@link #fromOwnedPayload} to
 * transfer it without another full-frame copy; the transferred caller array must never be
 * mutated afterwards. The frame layer knows only the type, unsigned 16-bit channel, payload
 * length and frame-end octet.</p>
 */
public final class AmqpFrame {

    private final AmqpFrameType type;
    private final int channel;
    private final byte[] payload;

    public AmqpFrame(AmqpFrameType type, int channel, byte[] payload) {
        this(type, channel, payload, false);
    }

    /**
     * Adopts an array that the caller must not retain or mutate. This exists for freshly
     * allocated decoder/snapshot buffers so the hot path does not clone every payload twice.
     */
    public static AmqpFrame fromOwnedPayload(AmqpFrameType type, int channel, byte[] payload) {
        return new AmqpFrame(type, channel, payload, true);
    }

    private AmqpFrame(AmqpFrameType type, int channel, byte[] payload, boolean owned) {
        this.type = Objects.requireNonNull(type, "type");
        if (channel < 0 || channel > AmqpConstants.MAX_CHANNEL_ID) {
            throw new IllegalArgumentException("channel must be in [0, 65535], got " + channel);
        }
        Objects.requireNonNull(payload, "payload");
        if (owned) {
            this.payload = payload;
        } else {
            this.payload = payload.clone();
        }
        this.channel = channel;
        if (type == AmqpFrameType.HEARTBEAT && (channel != 0 || this.payload.length != 0)) {
            throw new IllegalArgumentException(
                    "a heartbeat frame must use channel 0 and have an empty payload");
        }
    }

    public AmqpFrameType type() {
        return type;
    }

    public int channel() {
        return channel;
    }

    public byte[] payload() {
        return payload.clone();
    }

    /** Internal read-only view for same-package codecs; callers must not mutate it. */
    byte[] payloadView() {
        return payload;
    }

    /** Copy a range without exposing the immutable backing array. */
    public void copyPayload(int offset, byte[] target, int destination, int length) {
        System.arraycopy(payload, offset, target, destination, length);
    }

    /** Package-local encoder fast path that writes directly from the immutable backing array. */
    void writePayloadTo(ByteBuf target) {
        target.writeBytes(payload);
    }

    public int payloadSize() {
        return payload.length;
    }

    /** Reads one payload octet without copying the payload; callers check the payload length. */
    public int payloadUnsignedByte(int offset) {
        return payload[offset] & 0xFF;
    }

    /** Size of the complete on-wire frame: header + payload + frame-end. */
    public long wireSize() {
        return (long) AmqpConstants.FRAME_OVERHEAD + payload.length;
    }

    public static AmqpFrame heartbeat() {
        return new AmqpFrame(AmqpFrameType.HEARTBEAT, 0, new byte[0]);
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof AmqpFrame frame)) {
            return false;
        }
        return type == frame.type && channel == frame.channel && Arrays.equals(payload, frame.payload);
    }

    @Override
    public int hashCode() {
        int result = type.hashCode();
        result = 31 * result + channel;
        result = 31 * result + Arrays.hashCode(payload);
        return result;
    }

    @Override
    public String toString() {
        return "AmqpFrame[type=" + type + ", channel=" + channel
                + ", payloadSize=" + payload.length + "]";
    }
}
