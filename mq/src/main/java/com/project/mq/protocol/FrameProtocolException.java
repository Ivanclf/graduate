package com.project.mq.protocol;

import java.io.Serial;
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
        return AmqpCommandCodec.encode(new AmqpCommand.ConnectionClose(
                replyCode, AmqpCommandCodec.fitShortstr(replyText), 0, 0));
    }
}
