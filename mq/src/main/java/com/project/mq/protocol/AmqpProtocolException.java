package com.project.mq.protocol;

import java.io.Serial;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * A typed AMQP connection exception that can be returned as a standard
 * {@code connection.close} method frame.
 *
 * <p>The T02 server uses these values for protocol-state errors, rejected tune
 * parameters, authentication refusal and virtual-host refusal. Framing errors stay
 * in {@link FrameProtocolException}, which keeps its dedicated {@code FRAME-ERROR}
 * mapping from T01.</p>
 */
public final class AmqpProtocolException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final int replyCode;
    private final String replyName;
    private final String replyText;
    private final int classId;
    private final int methodId;

    private AmqpProtocolException(int replyCode, String replyName, String detail,
                                  int classId, int methodId) {
        super(replyName + " (" + replyCode + "): " + detail);
        this.replyCode = replyCode;
        this.replyName = Objects.requireNonNull(replyName, "replyName");
        this.replyText = fitShortstr(replyName + " - " + Objects.requireNonNull(detail, "detail"));
        this.classId = unsignedShort(classId, "classId");
        this.methodId = unsignedShort(methodId, "methodId");
    }

    public static AmqpProtocolException accessRefused(String detail, int classId, int methodId) {
        return new AmqpProtocolException(AmqpConstants.REPLY_ACCESS_REFUSED,
                "ACCESS-REFUSED", detail, classId, methodId);
    }

    public static AmqpProtocolException notAllowed(String detail, int classId, int methodId) {
        return new AmqpProtocolException(AmqpConstants.REPLY_NOT_ALLOWED,
                "NOT-ALLOWED", detail, classId, methodId);
    }

    public static AmqpProtocolException syntaxError(String detail, int classId, int methodId) {
        return new AmqpProtocolException(AmqpConstants.REPLY_SYNTAX_ERROR,
                "SYNTAX-ERROR", detail, classId, methodId);
    }

    public static AmqpProtocolException commandInvalid(String detail, int classId, int methodId) {
        return new AmqpProtocolException(AmqpConstants.REPLY_COMMAND_INVALID,
                "COMMAND-INVALID", detail, classId, methodId);
    }

    public static AmqpProtocolException frameError(String detail, int classId, int methodId) {
        return new AmqpProtocolException(AmqpConstants.REPLY_FRAME_ERROR,
                AmqpConstants.REPLY_FRAME_ERROR_NAME, detail, classId, methodId);
    }

    public static AmqpProtocolException resourceError(String detail, int classId, int methodId) {
        return new AmqpProtocolException(AmqpConstants.REPLY_RESOURCE_ERROR,
                "RESOURCE-ERROR", detail, classId, methodId);
    }

    /** A connection-level CHANNEL-ERROR reply (for example, a channel number over the limit). */
    public static AmqpProtocolException channelError(String detail, int classId, int methodId) {
        return new AmqpProtocolException(AmqpConstants.REPLY_CHANNEL_ERROR,
                "CHANNEL-ERROR", detail, classId, methodId);
    }

    public static AmqpProtocolException unexpectedFrame(String detail, int classId, int methodId) {
        return new AmqpProtocolException(AmqpConstants.REPLY_UNEXPECTED_FRAME,
                "UNEXPECTED-FRAME", detail, classId, methodId);
    }

    public static AmqpProtocolException notImplemented(String detail, int classId, int methodId) {
        return new AmqpProtocolException(AmqpConstants.REPLY_NOT_IMPLEMENTED,
                "NOT-IMPLEMENTED", detail, classId, methodId);
    }

    public static AmqpProtocolException connectionForced(String detail) {
        return new AmqpProtocolException(AmqpConstants.REPLY_CONNECTION_FORCED,
                "CONNECTION-FORCED", detail, 0, 0);
    }

    public static AmqpProtocolException internalError(String detail) {
        return new AmqpProtocolException(AmqpConstants.REPLY_INTERNAL_ERROR,
                "INTERNAL-ERROR", detail, 0, 0);
    }

    public int replyCode() {
        return replyCode;
    }

    public String replyName() {
        return replyName;
    }

    /** The complete shortstr to put into connection.close. */
    public String replyText() {
        return replyText;
    }

    public int classId() {
        return classId;
    }

    public int methodId() {
        return methodId;
    }

    public AmqpFrame toConnectionCloseFrame() {
        return AmqpCommandCodec.encode(new AmqpCommand.ConnectionClose(
                replyCode, replyText, classId, methodId));
    }

    private static int unsignedShort(int value, String name) {
        if (value < 0 || value > 0xFFFF) {
            throw new IllegalArgumentException(name + " must be an unsigned short, got " + value);
        }
        return value;
    }

    private static String fitShortstr(String text) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        if (bytes.length <= 255) {
            return text;
        }
        int end = 255;
        while (end > 0 && (bytes[end] & 0xC0) == 0x80) {
            end--;
        }
        return new String(Arrays.copyOf(bytes, end), StandardCharsets.UTF_8);
    }
}
