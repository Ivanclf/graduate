package com.project.mq.benchmark;

import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpFrameType;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * A deterministic AMQP content message with a disk-backed BODY copy for T10.
 *
 * <p>The spool file has an arbitrary 16-byte prefix, then the original HEADER frame and
 * source BODY frames, including their wire headers and frame-end octets. This deliberately
 * mirrors the framed data stored by {@code QueueLog}; {@link #bodySlices()} points only at
 * BODY payload bytes and skips every embedded wire octet. A target frame-max may therefore
 * split one source payload or concatenate several source payloads without copying them into
 * a target frame.</p>
 *
 * <p>The in-memory body is retained separately for the copy baseline. File offsets are
 * immutable and are valid as long as the spool file exists.</p>
 */
final class FileBackedMessage {

    private static final int CHANNEL = 1;
    private static final int BODY_PATTERN_MULTIPLIER = 31;
    private static final int BODY_PATTERN_INCREMENT = 17;

    record PayloadSlice(long position, long length) {
        PayloadSlice {
            if (position < 0) {
                throw new IllegalArgumentException("payload slice position must be nonnegative: " + position);
            }
            if (length <= 0) {
                throw new IllegalArgumentException("payload slice length must be positive: " + length);
            }
            if (position > Long.MAX_VALUE - length) {
                throw new IllegalArgumentException("payload slice exceeds the signed file-offset range");
            }
        }
    }

    record BodyFramePlan(int logicalOffset, int payloadLength, List<PayloadSlice> slices) {
        BodyFramePlan {
            if (logicalOffset < 0 || payloadLength <= 0) {
                throw new IllegalArgumentException("body frame needs a nonnegative offset and positive length");
            }
            Objects.requireNonNull(slices, "slices");
            slices = List.copyOf(slices);
            long covered = 0;
            for (PayloadSlice slice : slices) {
                covered = Math.addExact(covered, slice.length());
            }
            if (covered != payloadLength) {
                throw new IllegalArgumentException("payload slices cover " + covered
                        + " bytes but the output frame declares " + payloadLength);
            }
        }
    }

    private final Path file;
    private final int sourceFrameMax;
    private final byte[] headerPayload;
    private final byte[] body;
    private final List<PayloadSlice> bodySlices;

    private FileBackedMessage(Path file, int sourceFrameMax, byte[] headerPayload, byte[] body,
                              List<PayloadSlice> bodySlices) {
        this.file = Objects.requireNonNull(file, "file");
        this.sourceFrameMax = sourceFrameMax;
        this.headerPayload = Objects.requireNonNull(headerPayload, "headerPayload");
        this.body = Objects.requireNonNull(body, "body");
        this.bodySlices = List.copyOf(bodySlices);
    }

    /**
     * Writes the deterministic fixture as a spool file and returns both its in-memory
     * baseline and the payload ranges needed by the FileRegion path.
     */
    static FileBackedMessage write(Path file, int bodyBytes, int sourceFrameMax) throws IOException {
        Objects.requireNonNull(file, "file");
        if (bodyBytes < 0) {
            throw new IllegalArgumentException("bodyBytes must be nonnegative: " + bodyBytes);
        }
        if (sourceFrameMax < AmqpConstants.FRAME_MIN_SIZE) {
            throw new IllegalArgumentException("sourceFrameMax must be at least "
                    + AmqpConstants.FRAME_MIN_SIZE + ", got " + sourceFrameMax);
        }
        byte[] body = new byte[bodyBytes];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) ((i * BODY_PATTERN_MULTIPLIER + BODY_PATTERN_INCREMENT) ^ (i >>> 8));
        }
        byte[] header = headerPayload(bodyBytes);
        List<PayloadSlice> slices = new ArrayList<>();
        try (FileChannel channel = FileChannel.open(file,
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            byte[] prefix = new byte[16];
            for (int i = 0; i < prefix.length; i++) {
                prefix[i] = (byte) (0xA0 + i);
            }
            writeFully(channel, ByteBuffer.wrap(prefix));
            writeFully(channel, frame(AmqpFrameType.HEADER, CHANNEL, header));
            int sourceMaxPayload = sourceFrameMax - AmqpConstants.FRAME_OVERHEAD;
            int offset = 0;
            while (offset < body.length) {
                int length = Math.min(sourceMaxPayload, body.length - offset);
                ByteBuffer frame = frame(AmqpFrameType.BODY, CHANNEL,
                        ByteBuffer.wrap(body, offset, length));
                long payloadPosition = channel.position() + AmqpConstants.FRAME_HEADER_SIZE;
                writeFully(channel, frame);
                slices.add(new PayloadSlice(payloadPosition, length));
                offset += length;
            }
        }
        return new FileBackedMessage(file, sourceFrameMax, header, body, slices);
    }

    Path file() {
        return file;
    }

    int sourceFrameMax() {
        return sourceFrameMax;
    }

    byte[] headerPayload() {
        return headerPayload;
    }

    byte[] body() {
        return body;
    }

    int bodyBytes() {
        return body.length;
    }

    List<PayloadSlice> bodySlices() {
        return bodySlices;
    }

    /**
     * Plans output BODY frames for a negotiated frame-max. Every source payload slice is
     * consumed exactly once and in order; a target frame can span several source frames
     * because embedded source framing is skipped rather than transferred.
     */
    List<BodyFramePlan> planBodyFrames(int frameMax) {
        return planBodyFrames(bodySlices, body.length, frameMax);
    }

    static List<BodyFramePlan> planBodyFrames(List<PayloadSlice> sourceSlices, int bodyBytes,
                                               int frameMax) {
        Objects.requireNonNull(sourceSlices, "sourceSlices");
        if (bodyBytes < 0) {
            throw new IllegalArgumentException("bodyBytes must be nonnegative: " + bodyBytes);
        }
        if (frameMax < AmqpConstants.FRAME_MIN_SIZE) {
            throw new IllegalArgumentException("frameMax must be at least "
                    + AmqpConstants.FRAME_MIN_SIZE + ", got " + frameMax);
        }
        long covered = 0;
        for (PayloadSlice source : sourceSlices) {
            covered = Math.addExact(covered, source.length());
        }
        if (covered != bodyBytes) {
            throw new IllegalArgumentException("source payload slices cover " + covered
                    + " bytes but the message declares " + bodyBytes);
        }
        if (bodyBytes == 0) {
            if (!sourceSlices.isEmpty()) {
                throw new IllegalArgumentException("zero-byte body cannot have payload slices");
            }
            return List.of();
        }
        int maxPayload = frameMax - AmqpConstants.FRAME_OVERHEAD;
        List<BodyFramePlan> plans = new ArrayList<>((bodyBytes + maxPayload - 1) / maxPayload);
        for (int offset = 0; offset < bodyBytes; ) {
            int payloadLength = Math.min(maxPayload, bodyBytes - offset);
            int frameEnd = offset + payloadLength;
            List<PayloadSlice> pieces = new ArrayList<>();
            long sourceStart = 0;
            for (PayloadSlice source : sourceSlices) {
                long sourceEnd = sourceStart + source.length();
                long overlapStart = Math.max(offset, sourceStart);
                long overlapEnd = Math.min(frameEnd, sourceEnd);
                if (overlapEnd > overlapStart) {
                    pieces.add(new PayloadSlice(source.position() + overlapStart - sourceStart,
                            overlapEnd - overlapStart));
                }
                sourceStart = sourceEnd;
                if (sourceStart >= frameEnd) {
                    break;
                }
            }
            if (pieces.isEmpty()) {
                throw new IllegalArgumentException("source payload slices do not cover body range "
                        + offset + ".." + frameEnd);
            }
            plans.add(new BodyFramePlan(offset, payloadLength, pieces));
            offset = frameEnd;
        }
        return List.copyOf(plans);
    }

    private static byte[] headerPayload(int bodyBytes) {
        if (bodyBytes < 0) {
            throw new IllegalArgumentException("bodyBytes must be nonnegative: " + bodyBytes);
        }
        // class-id=60 basic, weight=0, body-size=bodyBytes, flags=delivery-mode, mode=2.
        ByteBuffer header = ByteBuffer.allocate(15);
        header.putShort((short) 60);
        header.putShort((short) 0);
        header.putLong(bodyBytes);
        header.putShort((short) 0x1000);
        header.put((byte) 2);
        return header.array();
    }

    private static ByteBuffer frame(AmqpFrameType type, int channel, byte[] payload) {
        return frame(type, channel, ByteBuffer.wrap(payload));
    }

    private static ByteBuffer frame(AmqpFrameType type, int channel, ByteBuffer payload) {
        ByteBuffer frame = ByteBuffer.allocate(AmqpConstants.FRAME_OVERHEAD + payload.remaining());
        frame.put((byte) type.wireValue());
        frame.putShort((short) channel);
        frame.putInt(payload.remaining());
        frame.put(payload.duplicate());
        frame.put((byte) AmqpConstants.FRAME_END);
        frame.flip();
        return frame;
    }

    private static void writeFully(FileChannel channel, ByteBuffer source) throws IOException {
        while (source.hasRemaining()) {
            channel.write(source);
        }
    }
}
