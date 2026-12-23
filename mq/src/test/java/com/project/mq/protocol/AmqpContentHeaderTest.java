package com.project.mq.protocol;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AmqpContentHeaderTest {

    @Test
    void rejectsMalformedHeadersTableEntriesInsteadOfTreatingThemAsOpaque() {
        byte[][] malformedTables = {
                tableEntry("b", (char) 0xFF, new byte[0]),
                tableEntry("c", 't', new byte[0]),
                tableEntry("d", 'l', new byte[]{0, 0, 0, 0, 0, 0, 0}),
                tableEntry("e", 'A', concat(int32(1), new byte[]{'t'})),
                tableEntry("f", 'F', new byte[]{1})
        };

        for (byte[] table : malformedTables) {
            FrameProtocolException failure = assertThrows(FrameProtocolException.class,
                    () -> AmqpContentHeader.parse(headerWithTable(table)));
            assertEquals(AmqpConstants.REPLY_FRAME_ERROR, failure.replyCode());
            assertTrue(failure.getMessage().contains("headers"), failure.getMessage());
        }
    }

    @Test
    void acceptsEveryStandardFieldTableValueTypeWithoutChangingTheRawHeader() {
        ByteArrayOutputStream table = new ByteArrayOutputStream();
        field(table, "bool", 't', new byte[]{1});
        field(table, "boolTrueNonOne", 't', new byte[]{2});
        field(table, "boolFalse", 't', new byte[]{0});
        field(table, "boolTrueFF", 't', new byte[]{(byte) 0xFF});
        field(table, "i8", 'b', new byte[]{(byte) 0x80});
        field(table, "u8", 'B', new byte[]{(byte) 0xFF});
        field(table, "i16", 's', new byte[]{(byte) 0x80, 0});
        field(table, "u16", 'u', new byte[]{(byte) 0xFF, (byte) 0xFF});
        field(table, "i32", 'I', int32(Integer.MIN_VALUE));
        field(table, "u32", 'i', int32(-1));
        field(table, "i64", 'l', long64(Long.MIN_VALUE));
        field(table, "u64", 'L', long64(-1L));
        field(table, "float", 'f', int32(Float.floatToRawIntBits(1.5f)));
        field(table, "double", 'd', long64(Double.doubleToRawLongBits(2.5)));
        field(table, "decimal", 'D', new byte[]{2, 0, 0, 0, 7});
        field(table, "string", 'S', concat(int32(2), "ok".getBytes(StandardCharsets.UTF_8)));
        field(table, "array", 'A', concat(int32(5), new byte[]{'I'}, int32(42)));
        field(table, "timestamp", 'T', long64(1_700_000_000_000L));
        byte[] nested = tableEntry("nested", 'V', new byte[0]);
        field(table, "table", 'F', concat(int32(nested.length), nested));
        field(table, "void", 'V', new byte[0]);
        field(table, "bytes", 'x', concat(int32(3), new byte[]{(byte) 0xFF, 0, 0x7F}));

        byte[] raw = headerWithTable(table.toByteArray());
        AmqpContentHeader header = AmqpContentHeader.parse(raw);

        assertEquals(0, header.bodySize());
        assertEquals(0, header.deliveryMode());
        assertArrayEquals(raw, header.rawPayload());
    }

    @Test
    void tableBooleansDecodedInMethodsAlsoTreatAnyNonzeroOctetAsTrue() {
        byte[] payload = {
                0, 50, 0, 10, // queue.declare
                0, 0, // ticket
                1, 'q', // queue name
                0, // flags: none set
                0, 0, 0, 7, // arguments table length
                4, 'f', 'l', 'a', 'g', 't', 2
        };
        AmqpCommand.QueueDeclare command = (AmqpCommand.QueueDeclare) AmqpCommandCodec.decode(
                new AmqpFrame(AmqpFrameType.METHOD, 1, payload));

        assertEquals(Boolean.TRUE, command.arguments().get("flag"));
    }

    private static void field(ByteArrayOutputStream table, String key, char tag, byte[] value) {
        table.writeBytes(tableEntry(key, tag, value));
    }

    private static byte[] tableEntry(String key, char tag, byte[] value) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        out.write(keyBytes.length);
        out.writeBytes(keyBytes);
        out.write(tag);
        out.writeBytes(value);
        return out.toByteArray();
    }

    private static byte[] headerWithTable(byte[] table) {
        return ByteBuffer.allocate(18 + table.length)
                .putShort((short) 60)
                .putShort((short) 0)
                .putLong(0)
                .putShort((short) 0x2000)
                .putInt(table.length)
                .put(table)
                .array();
    }

    private static byte[] int32(int value) {
        return ByteBuffer.allocate(4).putInt(value).array();
    }

    private static byte[] long64(long value) {
        return ByteBuffer.allocate(8).putLong(value).array();
    }

    private static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }
}
