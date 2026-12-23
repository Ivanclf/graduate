package com.project.mq.storage;

import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * One complete AMQP content message as the original wire frames, without a METHOD frame.
 *
 * <p>The list is immutable and every frame retains its original channel, payload and
 * BODY chunk boundary. The header is still AMQP-encoded and is never converted into a
 * different message record format. The content-header body size must be accounted for
 * by the BODY frames; a partial message cannot be constructed.</p>
 */
public record MessageContent(List<AmqpFrame> frames) {

    public MessageContent {
        Objects.requireNonNull(frames, "frames");
        frames = List.copyOf(frames);
        if (frames.isEmpty()) {
            throw new IllegalArgumentException("a message needs an AMQP content HEADER frame");
        }
        AmqpFrame headerFrame = frames.get(0);
        if (headerFrame.type() != AmqpFrameType.HEADER) {
            throw new IllegalArgumentException("the first content frame must be HEADER, got "
                    + headerFrame.type());
        }
        if (headerFrame.channel() == 0) {
            throw new IllegalArgumentException("AMQP content must use a nonzero channel");
        }
        AmqpContentHeader header;
        try {
            header = AmqpContentHeader.decode(headerFrame);
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("invalid AMQP content HEADER payload", invalid);
        }
        long remaining = header.bodySize();
        for (int index = 1; index < frames.size(); index++) {
            AmqpFrame bodyFrame = frames.get(index);
            if (bodyFrame.type() != AmqpFrameType.BODY) {
                throw new IllegalArgumentException("content frame " + index + " must be BODY, got "
                        + bodyFrame.type());
            }
            if (bodyFrame.channel() != headerFrame.channel()) {
                throw new IllegalArgumentException("content HEADER and BODY frames must share channel "
                        + headerFrame.channel());
            }
            if (remaining == 0) {
                throw new IllegalArgumentException("a BODY frame follows content that the HEADER already completed");
            }
            if (bodyFrame.payloadSize() > remaining) {
                throw new IllegalArgumentException("BODY frames exceed content-header body-size "
                        + header.bodySize());
            }
            remaining -= bodyFrame.payloadSize();
        }
        if (remaining != 0) {
            throw new IllegalArgumentException("content is incomplete: " + remaining
                    + " BODY bytes are missing for content-header body-size " + header.bodySize());
        }
    }

    public AmqpFrame headerFrame() {
        return frames.get(0);
    }

    public List<AmqpFrame> bodyFrames() {
        return frames.subList(1, frames.size());
    }

    public byte[] headerPayload() {
        return headerFrame().payload();
    }

    /** The original BODY payload chunks concatenated; receiver framing is not rebuilt here. */
    public byte[] body() {
        long size = 0;
        for (AmqpFrame frame : bodyFrames()) {
            size += frame.payloadSize();
        }
        if (size > Integer.MAX_VALUE) {
            throw new IllegalStateException("body exceeds a single byte array");
        }
        byte[] body = new byte[(int) size];
        int offset = 0;
        for (AmqpFrame frame : bodyFrames()) {
            byte[] payload = frame.payload();
            System.arraycopy(payload, 0, body, offset, payload.length);
            offset += payload.length;
        }
        return body;
    }
}
