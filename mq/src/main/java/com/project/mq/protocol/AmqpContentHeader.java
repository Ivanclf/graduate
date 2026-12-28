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
    private final boolean deliveryModePresent;

    private AmqpContentHeader(byte[] rawPayload, long bodySize, int deliveryMode,
                              boolean deliveryModePresent) {
        this.rawPayload = rawPayload;
        this.bodySize = bodySize;
        this.deliveryMode = deliveryMode;
        this.deliveryModePresent = deliveryModePresent;
    }

    public static AmqpContentHeader decode(AmqpFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (frame.type() != AmqpFrameType.HEADER) {
            throw new IllegalArgumentException("expected a content HEADER frame, got " + frame.type());
        }
        if (frame.channel() == 0) {
            throw FrameProtocolException.frameError("Content HEADER must use a nonzero channel");
        }
        return parse(frame.payloadView(), false);
    }

    public static AmqpContentHeader parse(byte[] payload) {
        return parse(payload, true);
    }

    private static AmqpContentHeader parse(byte[] payload, boolean copy) {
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
        return new AmqpContentHeader(copy ? payload.clone() : payload, bodySize,
                deliveryMode < 0 ? 0 : deliveryMode, deliveryMode >= 0);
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

    /**
     * True when the optional delivery-mode property is present on the wire. An absent
     * property and an explicit zero octet both decode to {@link #deliveryMode()} zero, but
     * only the former is valid AMQP; inbound validation uses this flag to reject 0 and
     * undefined values while replay of historical logs stays tolerant.
     */
    public boolean hasDeliveryMode() {
        return deliveryModePresent;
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
        int deliveryMode = -1;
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
        long length = readUnsignedInt(payload, position);
        int start = position + 4;
        if (length > payload.length - start) {
            throw FrameProtocolException.frameError("Content HEADER property '" + name
                    + "' declares " + length + " bytes but only " + (payload.length - start) + " remain");
        }
        int end = start + (int) length;
        validateFieldTable(payload, start, end, 0, name);
        return end;
    }

    private static void validateFieldTable(byte[] payload, int start, int end, int depth, String name) {
        requireTableDepth(depth, name);
        int position = start;
        while (position < end) {
            int keyLength = payload[position++] & 0xFF;
            requireFieldBytes(payload, position, end, keyLength, name, "field name");
            position += keyLength;
            requireFieldBytes(payload, position, end, 1, name, "field type");
            int tag = payload[position++] & 0xFF;
            position = skipFieldValue(payload, position, end, tag, depth, name);
        }
    }

    private static void validateFieldArray(byte[] payload, int start, int end, int depth, String name) {
        requireTableDepth(depth, name);
        int position = start;
        while (position < end) {
            int tag = payload[position++] & 0xFF;
            position = skipFieldValue(payload, position, end, tag, depth, name);
        }
    }

    private static int skipFieldValue(byte[] payload, int position, int end, int tag, int depth,
                                      String name) {
        return switch (tag) {
            // AMQP booleans are one octet: zero is false and any nonzero value is true.
            case 't' -> requireFieldBytes(payload, position, end, 1, name, "boolean");
            case 'b', 'B' -> requireFieldBytes(payload, position, end, 1, name, "octet value");
            case 's', 'u', 'U' -> requireFieldBytes(payload, position, end, 2, name, "short value");
            case 'I', 'i', 'f' -> requireFieldBytes(payload, position, end, 4, name, "32-bit value");
            case 'l', 'L', 'd', 'T' -> requireFieldBytes(payload, position, end, 8, name, "64-bit value");
            case 'D' -> requireFieldBytes(payload, position, end, 5, name, "decimal value");
            case 'V' -> position;
            case 'S', 'x' -> skipLengthPrefixedBytes(payload, position, end, name, "string/bytes");
            case 'F' -> skipNestedTable(payload, position, end, depth, name);
            case 'A' -> skipFieldArray(payload, position, end, depth, name);
            default -> throw malformedTable(name, "unsupported field type tag 0x"
                    + String.format(java.util.Locale.ROOT, "%02X", tag) + " at offset " + (position - 1));
        };
    }

    private static int skipLengthPrefixedBytes(byte[] payload, int position, int end, String name,
                                               String what) {
        requireFieldBytes(payload, position, end, 4, name, what + " length");
        long length = readUnsignedInt(payload, position);
        int start = position + 4;
        if (length > end - start) {
            throw malformedTable(name, what + " declares " + length + " bytes but only "
                    + (end - start) + " remain");
        }
        return start + (int) length;
    }

    private static int skipNestedTable(byte[] payload, int position, int end, int depth, String name) {
        requireFieldBytes(payload, position, end, 4, name, "nested table length");
        long length = readUnsignedInt(payload, position);
        int start = position + 4;
        if (length > end - start) {
            throw malformedTable(name, "nested table declares " + length + " bytes but only "
                    + (end - start) + " remain");
        }
        int nestedEnd = start + (int) length;
        validateFieldTable(payload, start, nestedEnd, depth + 1, name);
        return nestedEnd;
    }

    private static int skipFieldArray(byte[] payload, int position, int end, int depth, String name) {
        requireFieldBytes(payload, position, end, 4, name, "array length");
        long length = readUnsignedInt(payload, position);
        int start = position + 4;
        if (length > end - start) {
            throw malformedTable(name, "array declares " + length + " bytes but only "
                    + (end - start) + " remain");
        }
        int arrayEnd = start + (int) length;
        validateFieldArray(payload, start, arrayEnd, depth + 1, name);
        return arrayEnd;
    }

    private static long readUnsignedInt(byte[] payload, int position) {
        return ((long) (payload[position] & 0xFF) << 24)
                | ((long) (payload[position + 1] & 0xFF) << 16)
                | ((long) (payload[position + 2] & 0xFF) << 8)
                | (long) (payload[position + 3] & 0xFF);
    }

    private static int requireFieldBytes(byte[] payload, int position, int end, int needed, String name,
                                         String what) {
        if (needed < 0 || needed > end - position) {
            throw malformedTable(name, "truncated " + what + " at offset " + position + ": need "
                    + needed + " bytes, have " + Math.max(0, end - position));
        }
        return position + needed;
    }

    private static void requireTableDepth(int depth, String name) {
        if (depth > AmqpConstants.MAX_FIELD_TABLE_NESTING_DEPTH) {
            throw malformedTable(name, "field table nesting depth " + depth + " exceeds local limit "
                    + AmqpConstants.MAX_FIELD_TABLE_NESTING_DEPTH);
        }
    }

    private static FrameProtocolException malformedTable(String name, String detail) {
        return FrameProtocolException.frameError("Content HEADER property '" + name + "' " + detail);
    }

    private static void requirePropertyBytes(byte[] payload, int position, int needed, String name) {
        if (needed < 0 || needed > payload.length - position) {
            throw FrameProtocolException.frameError("Content HEADER property '" + name
                    + "' is truncated at offset " + position + ": need " + needed + " bytes, have "
                    + (payload.length - position));
        }
    }
}
