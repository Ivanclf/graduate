package com.project.mq.storage;

import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Copies complete AMQP content frames into and back out of the batch payload without
 * changing their layout or interpreting properties other than the existing header parser.
 */
final class FrameLogCodec {

    private FrameLogCodec() {
    }

    static byte[] encodePayload(List<MessageContent> messages, int maxBatchBytes) {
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
        ByteBuffer payload = ByteBuffer.allocate((int) total);
        for (MessageContent message : messages) {
            for (AmqpFrame frame : message.frames()) {
                payload.put((byte) frame.type().wireValue());
                payload.putShort((short) frame.channel());
                payload.putInt(frame.payloadSize());
                payload.put(frame.payload());
                payload.put((byte) AmqpConstants.FRAME_END);
            }
        }
        return payload.array();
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
        if (expectedMessageCount <= 0) {
            throw new IllegalArgumentException("messageCount must be positive");
        }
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
            byte[] opaque = Arrays.copyOfRange(payload, position + 7, (int) frameEnd);
            AmqpFrame frame = new AmqpFrame(AmqpFrameType.find(typeValue).orElseThrow(), channel, opaque);
            position += 8 + (int) size;

            if (frame.type() == AmqpFrameType.HEADER) {
                if (!frames.isEmpty()) {
                    throw new IllegalArgumentException("HEADER arrived before the previous message content ended");
                }
                AmqpContentHeader header = AmqpContentHeader.decode(frame);
                frames.add(frame);
                bodyRemaining = header.bodySize();
                messageChannel = channel;
                if (bodyRemaining == 0) {
                    messages.add(new MessageContent(frames));
                    frames = new ArrayList<>();
                    messageChannel = -1;
                    bodyRemaining = -1;
                }
            } else {
                if (frames.isEmpty()) {
                    throw new IllegalArgumentException("BODY arrived before its content HEADER");
                }
                if (channel != messageChannel) {
                    throw new IllegalArgumentException("content BODY channel " + channel
                            + " differs from HEADER channel " + messageChannel);
                }
                if (size > bodyRemaining) {
                    throw new IllegalArgumentException("content BODY frames exceed the HEADER body-size");
                }
                frames.add(frame);
                bodyRemaining -= size;
                if (bodyRemaining == 0) {
                    messages.add(new MessageContent(frames));
                    frames = new ArrayList<>();
                    messageChannel = -1;
                    bodyRemaining = -1;
                }
            }
            if (messages.size() > expectedMessageCount) {
                throw new IllegalArgumentException("batch contains more messages than its envelope count "
                        + expectedMessageCount);
            }
        }
        if (!frames.isEmpty()) {
            throw new IllegalArgumentException("batch ended inside an AMQP message; " + bodyRemaining
                    + " BODY bytes remain");
        }
        if (messages.size() != expectedMessageCount) {
            throw new IllegalArgumentException("batch envelope declares " + expectedMessageCount
                    + " messages but the frames encode " + messages.size());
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
