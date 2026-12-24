package com.project.mq.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static com.project.mq.protocol.AmqpConstants.DEFAULT_FRAME_MAX;
import static com.project.mq.protocol.AmqpConstants.FRAME_END;
import static com.project.mq.protocol.AmqpConstants.FRAME_HEADER_SIZE;
import static com.project.mq.protocol.AmqpConstants.FRAME_OVERHEAD;
import static com.project.mq.protocol.AmqpConstants.REPLY_FRAME_ERROR;
import static com.project.mq.protocol.AmqpConstants.REPLY_FRAME_ERROR_NAME;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AmqpFrameCodecTest {

    @Test
    void heartbeatHasTheDocumentedEightByteWireFormat() {
        AmqpFrame heartbeat = AmqpFrame.heartbeat();

        assertEquals(AmqpFrameType.HEARTBEAT, heartbeat.type());
        assertEquals(0, heartbeat.channel());
        assertEquals(0, heartbeat.payloadSize());

        byte[] wire = encode(heartbeat, DEFAULT_FRAME_MAX);

        assertArrayEquals(new byte[]{
                0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, (byte) 0xCE
        }, wire);
        assertEquals(8, wire.length);
        assertEquals(8L, heartbeat.wireSize());
        assertEquals(List.of(heartbeat), decodeWhole(wire, DEFAULT_FRAME_MAX));
    }

    @Test
    void methodHeaderAndBodyFramesRoundTripWithBigEndianHeaderFields() {
        byte[] methodPayload = new byte[]{0x00, 0x0A, 0x00, 0x0A, 0x00, 0x00, 0x00, 0x00};
        byte[] headerPayload = new byte[]{(byte) 0x00, (byte) 0x3C, (byte) 0x00, (byte) 0x00};
        byte[] bodyPayload = new byte[300];
        new Random(0x4242L).nextBytes(bodyPayload);

        List<AmqpFrame> expected = List.of(
                new AmqpFrame(AmqpFrameType.METHOD, 0, methodPayload),
                new AmqpFrame(AmqpFrameType.HEADER, 1, headerPayload),
                new AmqpFrame(AmqpFrameType.BODY, 0xFFFF, bodyPayload)
        );
        byte[] wire = concatenate(expected.stream()
                .map(frame -> encode(frame, DEFAULT_FRAME_MAX))
                .toArray(byte[][]::new));

        assertEquals(expected, decodeWhole(wire, DEFAULT_FRAME_MAX));
        assertEquals(0xFFFF, decodeWhole(wire, DEFAULT_FRAME_MAX).get(2).channel());
    }

    @Test
    void framePayloadIsDefensivelyCopied() {
        byte[] source = new byte[]{0x11, 0x22, 0x33};
        AmqpFrame frame = new AmqpFrame(AmqpFrameType.BODY, 1, source);

        source[0] = 0x7F;
        byte[] firstRead = frame.payload();
        firstRead[1] = 0x7F;

        assertArrayEquals(new byte[]{0x11, 0x22, 0x33}, frame.payload());
    }

    @Test
    void constructorRejectsInvalidFrameShapes() {
        assertThrows(IllegalArgumentException.class,
                () -> new AmqpFrame(AmqpFrameType.BODY, -1, new byte[0]));
        assertThrows(IllegalArgumentException.class,
                () -> new AmqpFrame(AmqpFrameType.BODY, 0x1_0000, new byte[0]));
        assertThrows(IllegalArgumentException.class,
                () -> new AmqpFrame(AmqpFrameType.HEARTBEAT, 1, new byte[0]));
        assertThrows(IllegalArgumentException.class,
                () -> new AmqpFrame(AmqpFrameType.HEARTBEAT, 0, new byte[]{0x00}));
    }

    @Test
    void unknownFrameTypeIsRejectedWithFrameError() {
        FrameProtocolException error = decodeError(
                new byte[]{(byte) 0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}, DEFAULT_FRAME_MAX);

        assertFrameError(error);
    }

    @Test
    void oversizedPayloadIsRejectedWithFrameErrorFromTheHeaderAlone() {
        // frame-max=16 includes the 8-byte framing overhead, therefore max payload is 8.
        byte[] sevenByteHeaderDeclaringNinePayloadBytes =
                new byte[]{0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x09};

        FrameProtocolException error = decodeError(sevenByteHeaderDeclaringNinePayloadBytes, 16);

        assertFrameError(error);
        assertTrue(error.replyText().contains("9"), error.replyText());
    }

    @Test
    void hugeUnsignedSizeIsRejectedWithoutAllocatingItsPayload() {
        byte[] headerDeclaringFourGiB =
                new byte[]{0x02, 0x00, 0x01, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF};

        FrameProtocolException error = decodeError(headerDeclaringFourGiB, DEFAULT_FRAME_MAX);

        assertFrameError(error);
    }

    @Test
    void frameAtTheSizeLimitIsAcceptedButOneMoreByteIsRejected() {
        int frameMax = 16;
        byte[] payloadAtLimit = new byte[frameMax - FRAME_OVERHEAD];
        Arrays.fill(payloadAtLimit, (byte) 0x5A);
        AmqpFrame atLimit = new AmqpFrame(AmqpFrameType.BODY, 1, payloadAtLimit);

        byte[] wire = encode(atLimit, frameMax);

        assertEquals(frameMax, wire.length);
        assertEquals(List.of(atLimit), decodeWhole(wire, frameMax));
        Throwable thrown = assertThrows(Throwable.class,
                () -> encode(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[payloadAtLimit.length + 1]),
                        frameMax));
        assertFrameError(findFrameError(thrown));
    }

    @Test
    void encoderCanApplyTheNegotiatedLimitAfterConstruction() {
        AmqpFrameEncoder encoder = new AmqpFrameEncoder(DEFAULT_FRAME_MAX);
        EmbeddedChannel negotiated = new EmbeddedChannel(encoder);
        try {
            assertEquals(DEFAULT_FRAME_MAX, encoder.maxFrameSize());
            assertTrue(negotiated.writeOutbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[1_000])));
            ByteBuf encoded = negotiated.readOutbound();
            try {
                assertEquals(1_008, encoded.readableBytes());
            } finally {
                encoded.release();
            }

            encoder.setMaxFrameSize(64);
            assertEquals(64, encoder.maxFrameSize());
            AmqpFrame exactlyAtLimit = new AmqpFrame(AmqpFrameType.BODY, 1,
                    new byte[64 - FRAME_OVERHEAD]);
            assertTrue(negotiated.writeOutbound(exactlyAtLimit));
            ByteBuf smaller = negotiated.readOutbound();
            try {
                assertEquals(64, smaller.readableBytes());
            } finally {
                smaller.release();
            }
            Throwable thrown = assertThrows(Throwable.class,
                    () -> negotiated.writeOutbound(new AmqpFrame(AmqpFrameType.BODY, 1,
                            new byte[64 - FRAME_OVERHEAD + 1])));
            assertFrameError(findFrameError(thrown));
        } finally {
            negotiated.finishAndReleaseAll();
        }
        assertThrows(IllegalArgumentException.class, () -> encoder.setMaxFrameSize(FRAME_OVERHEAD - 1));
    }

    @Test
    void wrongFrameEndOctetIsRejectedWithFrameError() {
        byte[] wire = encode(AmqpFrame.heartbeat(), DEFAULT_FRAME_MAX);
        wire[wire.length - 1] = (byte) 0xCF;

        FrameProtocolException error = decodeError(wire, DEFAULT_FRAME_MAX);

        assertFrameError(error);
        assertTrue(error.replyText().contains("CF"), error.replyText());
    }

    @Test
    void wrongEndOctetOfNonEmptyPayloadIsCheckedOnlyWhenTheWholeFrameHasArrived() {
        byte[] wire = encode(new AmqpFrame(AmqpFrameType.BODY, 7, new byte[]{0x13, 0x37, 0x42}),
                DEFAULT_FRAME_MAX);
        wire[wire.length - 1] = (byte) 0x00;

        EmbeddedChannel channel = new EmbeddedChannel(new AmqpFrameDecoder(DEFAULT_FRAME_MAX));
        Throwable thrown = null;
        try {
            assertFalse(channel.writeInbound(Unpooled.wrappedBuffer(
                    Arrays.copyOf(wire, wire.length - 1))));
            channel.checkException();
            assertNull(channel.readInbound());

            thrown = captureFailure(() -> {
                channel.writeInbound(Unpooled.wrappedBuffer(new byte[]{0x00}));
                channel.checkException();
            });
        } finally {
            try {
                channel.finishAndReleaseAll();
            } catch (Throwable finishFailure) {
                if (thrown == null) {
                    thrown = finishFailure;
                } else {
                    thrown.addSuppressed(finishFailure);
                }
            }
        }
        assertFrameError(findFrameError(thrown));
    }

    @Test
    void heartbeatWithNonZeroChannelIsRejectedWithFrameError() {
        FrameProtocolException error = decodeError(
                new byte[]{0x08, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, (byte) 0xCE},
                DEFAULT_FRAME_MAX);

        assertFrameError(error);
        assertTrue(error.replyText().contains("channel"), error.replyText());
    }

    @Test
    void heartbeatWithPayloadIsRejectedWithFrameError() {
        FrameProtocolException error = decodeError(
                new byte[]{0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01},
                DEFAULT_FRAME_MAX);

        assertFrameError(error);
        assertTrue(error.replyText().contains("payload"), error.replyText());
    }

    @Test
    void incompleteHeaderIsBufferedWithoutOutputUntilFinalByteArrives() {
        byte[] wire = encode(AmqpFrame.heartbeat(), DEFAULT_FRAME_MAX);
        EmbeddedChannel channel = new EmbeddedChannel(new AmqpFrameDecoder(DEFAULT_FRAME_MAX));
        try {
            for (int i = 0; i < FRAME_HEADER_SIZE - 1; i++) {
                assertFalse(channel.writeInbound(Unpooled.wrappedBuffer(new byte[]{wire[i]})));
                channel.checkException();
                assertNull(channel.readInbound());
            }

            assertFalse(channel.writeInbound(Unpooled.wrappedBuffer(new byte[]{wire[6]})));
            assertNull(channel.readInbound());
            assertTrue(channel.writeInbound(Unpooled.wrappedBuffer(new byte[]{wire[7]})));
            assertEquals(AmqpFrame.heartbeat(), channel.readInbound());
            channel.checkException();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void decoderCanApplyTheNegotiatedLimitImmediatelyAfterTuneOkInTheSameRead() {
        AmqpFrameDecoder decoder = new AmqpFrameDecoder(DEFAULT_FRAME_MAX);
        decoder.setMaxFrameSize(8192);
        assertEquals(8192, decoder.maxFrameSize());
        assertThrows(IllegalArgumentException.class, () -> decoder.setMaxFrameSize(FRAME_OVERHEAD - 1));

        AmqpFrame tuneOk = AmqpCommandCodec.encode(new AmqpCommand.ConnectionTuneOk(2047, 8192, 0));
        byte[] wire = new byte[encode(tuneOk, DEFAULT_FRAME_MAX).length + 7];
        byte[] tuneWire = encode(tuneOk, DEFAULT_FRAME_MAX);
        System.arraycopy(tuneWire, 0, wire, 0, tuneWire.length);
        byte[] oversizedHeader = new byte[]{0x02, 0x00, 0x01, 0x00, 0x00, 0x20, 0x08};
        System.arraycopy(oversizedHeader, 0, wire, tuneWire.length, oversizedHeader.length);

        FrameProtocolException error = decodeError(wire, DEFAULT_FRAME_MAX);
        assertFrameError(error);
        assertTrue(error.replyText().contains("8200"), error.replyText());
    }

    @Test
    void framesConcatenatedInOneReadAreAllEmittedInOrder() {
        List<AmqpFrame> expected = sampleFrames();
        byte[] wire = concatenate(expected.stream()
                .map(frame -> encode(frame, DEFAULT_FRAME_MAX))
                .toArray(byte[][]::new));

        assertEquals(expected, decodeWhole(wire, DEFAULT_FRAME_MAX));
    }

    @Test
    void everySingleSplitPointAndOneByteChunksMatchWholeBufferDecoding() {
        List<AmqpFrame> expected = sampleFrames();
        byte[] wire = concatenate(expected.stream()
                .map(frame -> encode(frame, DEFAULT_FRAME_MAX))
                .toArray(byte[][]::new));

        assertEquals(expected, decodeWhole(wire, DEFAULT_FRAME_MAX));

        for (int cut = 1; cut < wire.length; cut++) {
            assertEquals(expected, decodeInChunks(wire, List.of(cut, wire.length - cut)),
                    "two-way split at byte " + cut);
        }

        int[] oneByteAtATime = new int[wire.length];
        Arrays.fill(oneByteAtATime, 1);
        assertEquals(expected, decodeInChunks(wire, oneByteAtATime), "one-byte chunks");
    }

    @Test
    void randomlyFragmentedStreamsDecodeExactlyLikeTheWholeBuffer() {
        List<AmqpFrame> expected = sampleFrames();
        byte[] wire = concatenate(expected.stream()
                .map(frame -> encode(frame, DEFAULT_FRAME_MAX))
                .toArray(byte[][]::new));
        List<AmqpFrame> whole = decodeWhole(wire, DEFAULT_FRAME_MAX);
        assertEquals(expected, whole);

        Random random = new Random(0x5431_01L);
        for (int trial = 0; trial < 300; trial++) {
            List<Integer> chunks = new ArrayList<>();
            int remaining = wire.length;
            while (remaining > 0) {
                int chunk = 1 + random.nextInt(Math.min(37, remaining));
                chunks.add(chunk);
                remaining -= chunk;
            }

            assertEquals(whole, decodeInChunks(wire, chunks),
                    "trial " + trial + ", chunk sizes " + chunks);
        }
    }

    @Test
    void frameErrorMessageCanBeReturnedAsConnectionCloseWithReplyCode501() {
        FrameProtocolException error = FrameProtocolException.frameError("bad frame end");
        AmqpFrame response = error.toConnectionCloseFrame();

        assertEquals(AmqpFrameType.METHOD, response.type());
        assertEquals(0, response.channel());
        ByteBuf payload = Unpooled.wrappedBuffer(response.payload());
        try {
            assertEquals(AmqpMethod.CONNECTION_CLOSE.classId(), payload.readUnsignedShort());
            assertEquals(AmqpMethod.CONNECTION_CLOSE.methodId(), payload.readUnsignedShort());
            assertEquals(REPLY_FRAME_ERROR, payload.readUnsignedShort());
            int replyTextLength = payload.readUnsignedByte();
            assertEquals("bad frame end",
                    payload.readCharSequence(replyTextLength, StandardCharsets.US_ASCII).toString());
            assertEquals(0, payload.readUnsignedShort());
            assertEquals(0, payload.readUnsignedShort());
            assertFalse(payload.isReadable());
        } finally {
            payload.release();
        }

        assertEquals(List.of(response),
                decodeWhole(encode(response, DEFAULT_FRAME_MAX), DEFAULT_FRAME_MAX));
    }

    private static void assertFrameError(FrameProtocolException error) {
        assertNotNull(error, "a FrameProtocolException was expected in the cause chain");
        assertEquals(REPLY_FRAME_ERROR, error.replyCode());
        assertEquals(REPLY_FRAME_ERROR_NAME, error.replyName());
        assertTrue(error.getMessage().startsWith("FRAME-ERROR (501): "), error.getMessage());
    }

    private static List<AmqpFrame> sampleFrames() {
        Random random = new Random(0x5151L);
        return List.of(
                new AmqpFrame(AmqpFrameType.METHOD, 0,
                        new byte[]{0x00, 0x0A, 0x00, 0x0A, 0x00, 0x00, 0x00, 0x00}),
                AmqpFrame.heartbeat(),
                new AmqpFrame(AmqpFrameType.HEADER, 1, new byte[]{(byte) 0x00, (byte) 0x3C, 0x00, 0x00}),
                new AmqpFrame(AmqpFrameType.BODY, 1, payload(random, 300)),
                new AmqpFrame(AmqpFrameType.METHOD, 0x07FF, payload(random, 19)),
                AmqpFrame.heartbeat(),
                new AmqpFrame(AmqpFrameType.BODY, 0x07FF, new byte[0])
        );
    }

    private static byte[] payload(Random random, int length) {
        byte[] payload = new byte[length];
        random.nextBytes(payload);
        return payload;
    }

    private static List<AmqpFrame> decodeWhole(byte[] wire, int maxFrameSize) {
        EmbeddedChannel channel = new EmbeddedChannel(new AmqpFrameDecoder(maxFrameSize));
        try {
            channel.writeInbound(Unpooled.wrappedBuffer(wire));
            channel.checkException();
            return drain(channel);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static List<AmqpFrame> decodeInChunks(byte[] wire, List<Integer> chunkSizes) {
        int[] sizes = chunkSizes.stream().mapToInt(Integer::intValue).toArray();
        return decodeInChunks(wire, sizes);
    }

    private static List<AmqpFrame> decodeInChunks(byte[] wire, int[] chunkSizes) {
        EmbeddedChannel channel = new EmbeddedChannel(new AmqpFrameDecoder(DEFAULT_FRAME_MAX));
        List<AmqpFrame> decoded = new ArrayList<>();
        try {
            int offset = 0;
            for (int chunkSize : chunkSizes) {
                byte[] piece = Arrays.copyOfRange(wire, offset, offset + chunkSize);
                channel.writeInbound(Unpooled.wrappedBuffer(piece));
                channel.checkException();
                decoded.addAll(drain(channel));
                offset += chunkSize;
            }
            assertEquals(wire.length, offset);
            return decoded;
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static List<AmqpFrame> drain(EmbeddedChannel channel) {
        List<AmqpFrame> decoded = new ArrayList<>();
        for (AmqpFrame frame = channel.readInbound(); frame != null; frame = channel.readInbound()) {
            decoded.add(frame);
        }
        return decoded;
    }

    private static FrameProtocolException decodeError(byte[] wire, int maxFrameSize) {
        EmbeddedChannel channel = new EmbeddedChannel(new AmqpFrameDecoder(maxFrameSize));
        Throwable thrown = null;
        try {
            final EmbeddedChannel activeChannel = channel;
            thrown = captureFailure(() -> {
                activeChannel.writeInbound(Unpooled.wrappedBuffer(wire));
                activeChannel.checkException();
            });
        } finally {
            try {
                channel.finishAndReleaseAll();
            } catch (Throwable finishFailure) {
                if (thrown == null) {
                    thrown = finishFailure;
                } else {
                    thrown.addSuppressed(finishFailure);
                }
            }
        }
        assertNotNull(thrown, "malformed frame should fail through the Netty pipeline");
        return findFrameError(thrown);
    }

    private static Throwable captureFailure(ThrowingRunnable action) {
        try {
            action.run();
            return null;
        } catch (Throwable failure) {
            return failure;
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static FrameProtocolException findFrameError(Throwable thrown) {
        for (Throwable current = thrown; current != null; current = current.getCause()) {
            if (current instanceof FrameProtocolException frameError) {
                return frameError;
            }
        }
        return null;
    }

    private static byte[] encode(AmqpFrame frame, int maxFrameSize) {
        EmbeddedChannel channel = new EmbeddedChannel(new AmqpFrameEncoder(maxFrameSize));
        try {
            assertTrue(channel.writeOutbound(frame));
            ByteBuf out = channel.readOutbound();
            try {
                byte[] wire = new byte[out.readableBytes()];
                out.readBytes(wire);
                return wire;
            } finally {
                out.release();
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static byte[] concatenate(byte[][] parts) {
        int length = Arrays.stream(parts).mapToInt(part -> part.length).sum();
        byte[] result = new byte[length];
        int offset = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, result, offset, part.length);
            offset += part.length;
        }
        return result;
    }
}
