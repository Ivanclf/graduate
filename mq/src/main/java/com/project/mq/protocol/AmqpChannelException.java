package com.project.mq.protocol;

import java.io.Serial;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * A channel-scoped AMQP exception. Unlike {@link AmqpProtocolException}, replying to
 * this error must use {@code channel.close} and leave the TCP connection and other
 * logical channels open.
 */
public final class AmqpChannelException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final int channel;
    private final int replyCode;
    private final String replyName;
    private final String replyText;
    private final int classId;
    private final int methodId;

    private AmqpChannelException(int channel, int replyCode, String replyName, String detail,
                                 int classId, int methodId) {
        super(replyName + " (" + replyCode + "): " + detail);
        this.channel = unsignedShort(channel, "channel");
        this.replyCode = replyCode;
        this.replyName = Objects.requireNonNull(replyName, "replyName");
        this.replyText = fitShortstr(replyName + " - " + Objects.requireNonNull(detail, "detail"));
        this.classId = unsignedShort(classId, "classId");
        this.methodId = unsignedShort(methodId, "methodId");
    }

    public static AmqpChannelException notFound(String detail, int channel, AmqpMethod method) {
        return new AmqpChannelException(channel, AmqpConstants.REPLY_NOT_FOUND,
                "NOT-FOUND", detail, method.classId(), method.methodId());
    }

    public static AmqpChannelException resourceLocked(String detail, int channel, AmqpMethod method) {
        return new AmqpChannelException(channel, AmqpConstants.REPLY_RESOURCE_LOCKED,
                "RESOURCE-LOCKED", detail, method.classId(), method.methodId());
    }

    public static AmqpChannelException preconditionFailed(String detail, int channel, AmqpMethod method) {
        return new AmqpChannelException(channel, AmqpConstants.REPLY_PRECONDITION_FAILED,
                "PRECONDITION-FAILED", detail, method.classId(), method.methodId());
    }

    public static AmqpChannelException accessRefused(String detail, int channel, AmqpMethod method) {
        return new AmqpChannelException(channel, AmqpConstants.REPLY_ACCESS_REFUSED,
                "ACCESS-REFUSED", detail, method.classId(), method.methodId());
    }

    public static AmqpChannelException notAllowed(String detail, int channel, AmqpMethod method) {
        return new AmqpChannelException(channel, AmqpConstants.REPLY_NOT_ALLOWED,
                "NOT-ALLOWED", detail, method.classId(), method.methodId());
    }

    public static AmqpChannelException notImplemented(String detail, int channel, AmqpMethod method) {
        return new AmqpChannelException(channel, AmqpConstants.REPLY_NOT_IMPLEMENTED,
                "NOT-IMPLEMENTED", detail, method.classId(), method.methodId());
    }

    public static AmqpChannelException frameError(String detail, int channel, AmqpMethod method) {
        return new AmqpChannelException(channel, AmqpConstants.REPLY_FRAME_ERROR,
                "FRAME-ERROR", detail, method.classId(), method.methodId());
    }

    public static AmqpChannelException resourceError(String detail, int channel, AmqpMethod method) {
        return new AmqpChannelException(channel, AmqpConstants.REPLY_RESOURCE_ERROR,
                "RESOURCE-ERROR", detail, method.classId(), method.methodId());
    }

    public static AmqpChannelException commandInvalid(String detail, int channel, AmqpMethod method) {
        return new AmqpChannelException(channel, AmqpConstants.REPLY_COMMAND_INVALID,
                "COMMAND-INVALID", detail, method.classId(), method.methodId());
    }

    public int channel() {
        return channel;
    }

    public int replyCode() {
        return replyCode;
    }

    public String replyName() {
        return replyName;
    }

    public String replyText() {
        return replyText;
    }

    public int classId() {
        return classId;
    }

    public int methodId() {
        return methodId;
    }

    public AmqpFrame toChannelCloseFrame() {
        return AmqpCommandCodec.encode(new AmqpCommand.ChannelClose(
                channel, replyCode, replyText, classId, methodId));
    }

    @Override
    public String getMessage() {
        return replyName + " (" + replyCode + "): " + replyText;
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
