package com.project.mq.protocol;

import java.util.Objects;

/**
 * Validated AMQP basic content-header frame.
 *
 * <p>The basic-properties bytes after the flags are kept opaque and are returned exactly
 * as received, so a broker does not lose properties it does not itself interpret. Only
 * the envelope fields needed to reassemble and re-frame a message are decoded.</p>
 */
public final class AmqpContentHeader {

    private final byte[] rawPayload;
    private final long bodySize;
    private final int deliveryMode;

    private AmqpContentHeader(byte[] rawPayload, long bodySize, int deliveryMode) {
        this.rawPayload = rawPayload;
        this.bodySize = bodySize;
        this.deliveryMode = deliveryMode;
    }

    public static AmqpContentHeader decode(AmqpFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (frame.type() != AmqpFrameType.HEADER) {
            throw new IllegalArgumentException("expected a content HEADER frame, got " + frame.type());
        }
        if (frame.channel() == 0) {
            throw FrameProtocolException.frameError("Content HEADER must use a nonzero channel");
        }
        return parse(frame.payload());
    }

    public static AmqpContentHeader parse(byte[] payload) {
        Objects.requireNonNull(payload, "payload");
        if (payload.length < 14) {
            throw FrameProtocolException.frameError("Content HEADER payload is too short: "
                    + payload.length + " bytes; need class-id, weight, body-size and property flags");
        }
        int classId = ((payload[0] & 0xFF) << 8) | (payload[1] & 0xFF);
        int weight = ((payload[2] & 0xFF) << 8) | (payload[3] & 0xFF);
        long bodySize = 0;
        for (int i = 4; i < 12; i++) {
            bodySize = (bodySize << 8) | (payload[i] & 0xFF);
        }
        int propertyFlags = ((payload[12] & 0xFF) << 8) | (payload[13] & 0xFF);
        if (classId != AmqpMethod.BASIC_PUBLISH.classId()) {
            throw FrameProtocolException.frameError("Content HEADER class-id " + classId
                    + " does not match basic.publish (60)");
        }
        if (weight != 0) {
            throw FrameProtocolException.frameError("Content HEADER weight must be zero, got " + weight);
        }
        if (bodySize < 0) {
            throw FrameProtocolException.frameError("Content body size " + Long.toUnsignedString(bodySize)
                    + " exceeds the local signed 64-bit range");
        }
        if ((propertyFlags & 0x0003) != 0) {
            throw FrameProtocolException.frameError(
                    "Basic properties have no defined reserved or continuation flag: 0x"
                            + Integer.toHexString(propertyFlags));
        }
        int deliveryMode = validateProperties(payload, propertyFlags, 14);
        return new AmqpContentHeader(payload.clone(), bodySize, deliveryMode);
    }

    public long bodySize() {
        return bodySize;
    }

    public byte[] rawPayload() {
        return rawPayload.clone();
    }

    /** Length of the retained raw header without allocating another defensive copy. */
    public int rawPayloadSize() {
        return rawPayload.length;
    }

    /**
     * The decoded basic-properties delivery-mode, or zero when the optional property is
     * absent. AMQP defines 1 as transient and 2 as persistent; the raw property bytes are
     * still retained unchanged for forwarding.
     */
    public int deliveryMode() {
        return deliveryMode;
    }

    public boolean isPersistent() {
        return deliveryMode == 2;
    }

    /**
     * Validates the lengths of the known basic-property fields without decoding the field
     * tables' internal value types. Property bytes stay opaque to the broker, but a
     * truncated property must not be accepted and later delivered as a malformed header.
     */
    private static int validateProperties(byte[] payload, int flags, int start) {
        int position = start;
        position = skipShortstrIfPresent(payload, flags, 0x8000, "content-type", position);
        position = skipShortstrIfPresent(payload, flags, 0x4000, "content-encoding", position);
        if ((flags & 0x2000) != 0) {
            position = skipTable(payload, "headers", position);
        }
        int deliveryMode = 0;
        if ((flags & 0x1000) != 0) {
            requirePropertyBytes(payload, position, 1, "delivery-mode");
            deliveryMode = payload[position] & 0xFF;
            position++;
        }
        position = skipOctetIfPresent(payload, flags, 0x0800, "priority", position);
        position = skipShortstrIfPresent(payload, flags, 0x0400, "correlation-id", position);
        position = skipShortstrIfPresent(payload, flags, 0x0200, "reply-to", position);
        position = skipShortstrIfPresent(payload, flags, 0x0100, "expiration", position);
        position = skipShortstrIfPresent(payload, flags, 0x0080, "message-id", position);
        if ((flags & 0x0040) != 0) {
            requirePropertyBytes(payload, position, 8, "timestamp");
            position += 8;
        }
        position = skipShortstrIfPresent(payload, flags, 0x0020, "type", position);
        position = skipShortstrIfPresent(payload, flags, 0x0010, "user-id", position);
        position = skipShortstrIfPresent(payload, flags, 0x0008, "app-id", position);
        position = skipShortstrIfPresent(payload, flags, 0x0004, "cluster-id", position);
        if (position != payload.length) {
            throw FrameProtocolException.frameError("Content HEADER has " + (payload.length - position)
                    + " trailing bytes after its basic properties");
        }
        return deliveryMode;
    }

    private static int skipShortstrIfPresent(byte[] payload, int flags, int mask, String name,
                                              int position) {
        if ((flags & mask) == 0) {
            return position;
        }
        requirePropertyBytes(payload, position, 1, name);
        int length = payload[position] & 0xFF;
        position++;
        requirePropertyBytes(payload, position, length, name);
        return position + length;
    }

    private static int skipOctetIfPresent(byte[] payload, int flags, int mask, String name,
                                           int position) {
        if ((flags & mask) == 0) {
            return position;
        }
        requirePropertyBytes(payload, position, 1, name);
        return position + 1;
    }

    private static int skipTable(byte[] payload, String name, int position) {
        requirePropertyBytes(payload, position, 4, name);
        long length = ((long) (payload[position] & 0xFF) << 24)
                | ((long) (payload[position + 1] & 0xFF) << 16)
                | ((long) (payload[position + 2] & 0xFF) << 8)
                | (payload[position + 3] & 0xFFL);
        position += 4;
        if (length > payload.length - position) {
            throw FrameProtocolException.frameError("Content HEADER property '" + name
                    + "' declares " + length + " bytes but only " + (payload.length - position) + " remain");
        }
        return position + (int) length;
    }

    private static void requirePropertyBytes(byte[] payload, int position, int needed, String name) {
        if (needed < 0 || needed > payload.length - position) {
            throw FrameProtocolException.frameError("Content HEADER property '" + name
                    + "' is truncated at offset " + position + ": need " + needed + " bytes, have "
                    + (payload.length - position));
        }
    }
}
