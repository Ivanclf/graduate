package com.project.mq.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AmqpProtocolHeaderTest {

    private static final byte[] VALID = {
            'A', 'M', 'Q', 'P', 0x00, 0x00, 0x09, 0x01
    };

    @Test
    void protocolHeaderIsTheFixedEightByteAmqp091Greeting() {
        AmqpProtocolHeader header = AmqpProtocolHeader.AMQP_0_9_1;

        assertArrayEquals(VALID, header.wireBytes());
        assertEquals(8, AmqpProtocolHeader.SIZE);
        assertTrue(header.isSupported());
        assertTrue(AmqpProtocolHeader.AMQP_0_9_1.toString().contains("AMQP 0-9-1"));
    }

    @Test
    void protocolHeaderDefensivelyCopiesItsWireBytesAndValidatesLength() {
        byte[] source = VALID.clone();
        AmqpProtocolHeader header = new AmqpProtocolHeader(source);
        source[7] = 0x02;
        byte[] firstRead = header.wireBytes();
        firstRead[0] = 'X';

        assertArrayEquals(VALID, header.wireBytes());
        assertThrows(IllegalArgumentException.class,
                () -> new AmqpProtocolHeader(Arrays.copyOf(VALID, 7)));
        assertThrows(IllegalArgumentException.class,
                () -> new AmqpProtocolHeader(Arrays.copyOf(VALID, 9)));
    }

    @Test
    void otherEightByteGreetingIsRecognizedAsUnsupported() {
        byte[] wrongVersion = {'A', 'M', 'Q', 'P', 0x00, 0x00, 0x09, 0x02};

        AmqpProtocolHeader header = new AmqpProtocolHeader(wrongVersion);

        assertFalse(header.isSupported());
        assertArrayEquals(wrongVersion, header.wireBytes());

        byte[] garbage = "NOT-AMQP".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        assertFalse(new AmqpProtocolHeader(garbage).isSupported());
    }

    @Test
    void decoderWaitsForEveryHeaderByteBeforeEmitting() {
        EmbeddedChannel channel = new EmbeddedChannel(new AmqpProtocolHeaderDecoder());
        try {
            assertFalse(channel.writeInbound(Unpooled.wrappedBuffer(Arrays.copyOf(VALID, 7))));
            assertNull(channel.readInbound(), "a seven-byte protocol header is still incomplete");

            ByteBuf lastByte = Unpooled.wrappedBuffer(new byte[]{VALID[7]});
            assertTrue(channel.writeInbound(lastByte));
            AmqpProtocolHeader header = channel.readInbound();
            assertNotNull(header);
            assertTrue(header.isSupported());
            assertArrayEquals(VALID, header.wireBytes());
            assertNull(channel.readInbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void headerAndFollowingHeartbeatInOneReadBothReachTheFrameDecoder() {
        EmbeddedChannel channel = new EmbeddedChannel(
                new AmqpProtocolHeaderDecoder(), new AmqpFrameDecoder());
        try {
            byte[] heartbeat = encodeFrame(AmqpFrame.heartbeat());
            byte[] wire = new byte[VALID.length + heartbeat.length];
            System.arraycopy(VALID, 0, wire, 0, VALID.length);
            System.arraycopy(heartbeat, 0, wire, VALID.length, heartbeat.length);

            assertTrue(channel.writeInbound(Unpooled.wrappedBuffer(wire)));

            AmqpProtocolHeader header = channel.readInbound();
            AmqpFrame frame = channel.readInbound();
            assertNotNull(header);
            assertTrue(header.isSupported());
            assertEquals(AmqpFrame.heartbeat(), frame);
            assertNull(channel.readInbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void decoderAlsoWaitsForAllEightBytesBeforeReportingAnUnsupportedGreeting() {
        EmbeddedChannel channel = new EmbeddedChannel(new AmqpProtocolHeaderDecoder());
        try {
            byte[] wrong = {'A', 'M', 'Q', 'P', 0x00, 0x00, 0x09, 0x02};
            assertFalse(channel.writeInbound(Unpooled.wrappedBuffer(Arrays.copyOf(wrong, 5))));
            assertNull(channel.readInbound());
            assertTrue(channel.writeInbound(Unpooled.wrappedBuffer(Arrays.copyOfRange(wrong, 5, 8))));

            AmqpProtocolHeader header = channel.readInbound();
            assertNotNull(header);
            assertFalse(header.isSupported());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static byte[] encodeFrame(AmqpFrame frame) {
        EmbeddedChannel encoder = new EmbeddedChannel(new AmqpFrameEncoder());
        try {
            encoder.writeOutbound(frame);
            ByteBuf encoded = encoder.readOutbound();
            try {
                byte[] bytes = new byte[encoded.readableBytes()];
                encoded.readBytes(bytes);
                return bytes;
            } finally {
                encoded.release();
            }
        } finally {
            encoder.finishAndReleaseAll();
        }
    }
}
