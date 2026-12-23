package com.project.mq.protocol;

import java.io.Serial;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * A malformed frame, reported as AMQP's hard {@code FRAME-ERROR} reply code.
 *
 * <p>This stage exposes the failure to the caller as a typed exception. The connection layer
 * can call {@link #toConnectionCloseFrame()} to turn it into the standard connection.close
 * method frame carrying reply-code 501 and reply-text.</p>
 */
public final class FrameProtocolException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final int replyCode;
    private final String replyName;
    private final String replyText;

    private FrameProtocolException(int replyCode, String replyName, String replyText) {
        super(replyName + " (" + replyCode + "): " + replyText);
        this.replyCode = replyCode;
        this.replyName = Objects.requireNonNull(replyName, "replyName");
        this.replyText = Objects.requireNonNull(replyText, "replyText");
    }

    public static FrameProtocolException frameError(String replyText) {
        return new FrameProtocolException(AmqpConstants.REPLY_FRAME_ERROR,
                AmqpConstants.REPLY_FRAME_ERROR_NAME, replyText);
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

    /**
     * Encodes the standard connection.close(channel=0, reply-code=501, reply-text=this text,
     * class-id=0, method-id=0) response as one METHOD frame. The zero class/method ids mean
     * that the offending method is unknown, which is the case for a framing error.
     */
    public AmqpFrame toConnectionCloseFrame() {
        byte[] text = utf8Shortstr(replyText);
        ByteBuffer payload = ByteBuffer.allocate(4 + 2 + 1 + text.length + 2 + 2)
                .order(ByteOrder.BIG_ENDIAN);
        payload.putShort((short) AmqpMethod.CONNECTION_CLOSE.classId());
        payload.putShort((short) AmqpMethod.CONNECTION_CLOSE.methodId());
        payload.putShort((short) replyCode);
        payload.put((byte) text.length);
        payload.put(text);
        payload.putShort((short) 0);
        payload.putShort((short) 0);
        return new AmqpFrame(AmqpFrameType.METHOD, 0, payload.array());
    }

    private static byte[] utf8Shortstr(String text) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        if (bytes.length <= 255) {
            return bytes;
        }
        int end = 255;
        while (end > 0 && (bytes[end] & 0xC0) == 0x80) {
            end--;
        }
        return Arrays.copyOf(bytes, end);
    }
}
