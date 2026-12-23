package com.project.mq.protocol;

import java.util.Arrays;
import java.util.Objects;

/**
 * An immutable, already-validated AMQP frame with a defensive copy of its payload.
 *
 * <p>The payload is intentionally opaque at this layer: method arguments, content properties
 * and body bytes are interpreted by later protocol layers. The frame layer knows only the type,
 * unsigned 16-bit channel, payload length and frame-end octet.</p>
 */
public record AmqpFrame(AmqpFrameType type, int channel, byte[] payload) {

    public AmqpFrame {
        Objects.requireNonNull(type, "type");
        if (channel < 0 || channel > AmqpConstants.MAX_CHANNEL_ID) {
            throw new IllegalArgumentException("channel must be in [0, 65535], got " + channel);
        }
        Objects.requireNonNull(payload, "payload");
        payload = payload.clone();
        if (type == AmqpFrameType.HEARTBEAT && (channel != 0 || payload.length != 0)) {
            throw new IllegalArgumentException(
                    "a heartbeat frame must use channel 0 and have an empty payload");
        }
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }

    public int payloadSize() {
        return payload.length;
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
