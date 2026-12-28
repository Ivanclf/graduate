package com.project.mq.protocol;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProtocolCompatibilityTest {

    @Test
    void contentHeaderAcceptsAmqpSignedShortFieldType() {
        byte[] table = new byte[]{1, 'x', 'U', 0, 5};
        ByteBuffer payload = ByteBuffer.allocate(14 + 4 + table.length)
                .putShort((short) 60).putShort((short) 0).putLong(0).putShort((short) 0x2000);
        payload.putInt(table.length).put(table);

        AmqpContentHeader header = AmqpContentHeader.parse(payload.array());

        assertEquals(0, header.bodySize());
        assertArrayEquals(payload.array(), AmqpContentHeader.decode(
                new AmqpFrame(AmqpFrameType.HEADER, 1, payload.array())).rawPayload());
    }

    @Test
    void framePayloadRemainsDefensivelyCopied() {
        byte[] source = {1, 2, 3};
        AmqpFrame frame = new AmqpFrame(AmqpFrameType.BODY, 1, source);
        source[0] = 9;
        byte[] first = frame.payload();
        first[1] = 9;

        assertArrayEquals(new byte[]{1, 2, 3}, frame.payload());
    }

    @Test
    void fieldTableComparisonTreatsRawByteArraysAndAmqpBytesEqually() {
        Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("x-meta-bytes", new byte[]{1, 2, 3});
        var declare = new AmqpCommand.QueueDeclare(1, 0, "q", false, false, false, false, false, raw);
        var decoded = (AmqpCommand.QueueDeclare) AmqpCommandCodec.decode(AmqpCommandCodec.encode(declare));

        assertTrue(AmqpCommandCodec.fieldTableEquals(raw, decoded.arguments()));
        assertEquals(AmqpCommandCodec.fieldTableHash(raw),
                AmqpCommandCodec.fieldTableHash(decoded.arguments()));
    }
}
