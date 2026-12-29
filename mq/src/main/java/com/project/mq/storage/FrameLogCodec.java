package com.project.mq.storage;

import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Copies complete AMQP content frames into and back out of the batch payload without
 * changing their layout or interpreting properties other than the existing header parser.
 */
final class FrameLogCodec {

    private FrameLogCodec() {
    }

    static byte[] encodePayload(List<MessageContent> messages, int maxBatchBytes) {
        int total = encodedPayloadSize(messages, maxBatchBytes);
        byte[] payload = new byte[total];
        encodePayloadInto(messages, maxBatchBytes, payload, 0);
        return payload;
    }

    static int encodedPayloadSize(List<MessageContent> messages, int maxBatchBytes) {
        long total = 0;
        for (MessageContent message : messages) {
            for (AmqpFrame frame : message.frames()) {
                requirePersistableFrame(frame);
                total += frame.wireSize();
                if (total > maxBatchBytes || total > Integer.MAX_VALUE) {
                    throw new IllegalArgumentException("batch payload exceeds the configured maximum "
                            + maxBatchBytes + " bytes");
                }
            }
        }
        return (int) total;
    }

    /** Writes the complete payload directly into the final batch storage without a second copy. */
    static void encodePayloadInto(List<MessageContent> messages, int maxBatchBytes,
                                  byte[] target, int offset) {
        int total = encodedPayloadSize(messages, maxBatchBytes);
        Objects.checkFromIndexSize(offset, total, target.length);
        int cursor = offset;
        for (MessageContent message : messages) {
            for (AmqpFrame frame : message.frames()) {
                target[cursor++] = (byte) frame.type().wireValue();
                target[cursor++] = (byte) (frame.channel() >>> 8);
                target[cursor++] = (byte) frame.channel();
                int size = frame.payloadSize();
                target[cursor++] = (byte) (size >>> 24);
                target[cursor++] = (byte) (size >>> 16);
                target[cursor++] = (byte) (size >>> 8);
                target[cursor++] = (byte) size;
                frame.copyPayload(0, target, cursor, size);
                cursor += size;
                target[cursor++] = (byte) AmqpConstants.FRAME_END;
            }
        }
        if (cursor != offset + total) {
            throw new IllegalStateException("AMQP batch payload length changed while encoding");
        }
    }

    private static void requirePersistableFrame(AmqpFrame frame) {
        if (frame.type() != AmqpFrameType.HEADER && frame.type() != AmqpFrameType.BODY) {
            throw new IllegalArgumentException("only AMQP content HEADER/BODY frames may be logged; got "
                    + frame.type());
        }
        if (frame.channel() == 0) {
            throw new IllegalArgumentException("AMQP content must not use channel 0");
        }
    }

    /**
     * Parses original wire frames bounded by the payload and message count. Any imbalance,
     * missing body bytes, trailing partial frame or wrong count rejects the whole batch.
     */
    static List<MessageContent> decodePayload(byte[] payload, int expectedMessageCount) {
        return parsePayload(payload, expectedMessageCount, true);
    }

    /** Recovery checks the same framing and message boundaries without retaining BODY copies. */
    static void validatePayload(byte[] payload, int expectedMessageCount) {
        parsePayload(payload, expectedMessageCount, false);
    }

    private static List<MessageContent> parsePayload(byte[] payload, int expectedMessageCount,
                                                     boolean materialize) {
        if (expectedMessageCount <= 0) {
            throw new IllegalArgumentException("messageCount must be positive");
        }
        int completed = 0;
        List<MessageContent> messages = new ArrayList<>();
        List<AmqpFrame> frames = new ArrayList<>();
        long bodyRemaining = -1;
        int messageChannel = -1;
        int position = 0;
        while (position < payload.length) {
            if (payload.length - position < AmqpConstants.FRAME_OVERHEAD) {
                throw new IllegalArgumentException("truncated AMQP frame header or frame-end at payload offset "
                        + position);
            }
            int typeValue = payload[position] & 0xFF;
            if (typeValue != AmqpConstants.FRAME_HEADER && typeValue != AmqpConstants.FRAME_BODY) {
                throw new IllegalArgumentException("logged payload frame type must be HEADER or BODY, got "
                        + typeValue + " at offset " + position);
            }
            int channel = ((payload[position + 1] & 0xFF) << 8) | (payload[position + 2] & 0xFF);
            if (channel == 0) {
                throw new IllegalArgumentException("logged content frame uses channel 0 at offset " + position);
            }
            long size = readUnsignedInt(payload, position + 3);
            long frameEnd = (long) position + 7 + size;
            if (size > payload.length - position - 8) {
                throw new IllegalArgumentException("AMQP frame size " + size + " exceeds remaining payload at "
                        + position);
            }
            if ((payload[(int) frameEnd] & 0xFF) != AmqpConstants.FRAME_END) {
                throw new IllegalArgumentException("invalid frame-end at payload offset " + frameEnd);
            }
            boolean header = typeValue == AmqpConstants.FRAME_HEADER;
            AmqpFrame frame = null;
            if (header || materialize) {
                frame = AmqpFrame.fromOwnedPayload(header ? AmqpFrameType.HEADER : AmqpFrameType.BODY,
                        channel, Arrays.copyOfRange(payload, position + 7, (int) frameEnd));
            }
            position = (int) frameEnd + 1;
            if (header) {
                if (bodyRemaining >= 0) {
                    throw new IllegalArgumentException("HEADER arrived before the previous message content ended");
                }
                bodyRemaining = AmqpContentHeader.decode(frame).bodySize();
                messageChannel = channel;
            } else {
                if (bodyRemaining < 0) {
                    throw new IllegalArgumentException("BODY arrived before its content HEADER");
                }
                if (channel != messageChannel) {
                    throw new IllegalArgumentException("content BODY channel " + channel
                            + " differs from HEADER channel " + messageChannel);
                }
                if (size > bodyRemaining) {
                    throw new IllegalArgumentException("content BODY frames exceed the HEADER body-size");
                }
                bodyRemaining -= size;
            }
            if (materialize) frames.add(frame);
            if (bodyRemaining == 0) {
                if (++completed > expectedMessageCount) {
                    throw new IllegalArgumentException("batch contains more messages than its envelope count "
                            + expectedMessageCount);
                }
                if (materialize) {
                    messages.add(new MessageContent(frames));
                    frames.clear();
                }
                bodyRemaining = -1;
            }
        }
        if (bodyRemaining >= 0) {
            throw new IllegalArgumentException("batch ended inside an AMQP message; " + bodyRemaining
                    + " BODY bytes remain");
        }
        if (completed != expectedMessageCount) {
            throw new IllegalArgumentException("batch envelope declares " + expectedMessageCount
                    + " messages but the frames encode " + completed);
        }
        return List.copyOf(messages);
    }

    private static long readUnsignedInt(byte[] bytes, int offset) {
        return ((long) (bytes[offset] & 0xFF) << 24)
                | ((long) (bytes[offset + 1] & 0xFF) << 16)
                | ((long) (bytes[offset + 2] & 0xFF) << 8)
                | (long) (bytes[offset + 3] & 0xFF);
    }
}
