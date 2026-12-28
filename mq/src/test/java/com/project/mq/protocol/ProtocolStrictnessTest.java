package com.project.mq.protocol;

import com.project.mq.protocol.AmqpCommand.ConnectionStartOk;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Regression tests for strict UTF-8 identifiers and complete field-table support. */
class ProtocolStrictnessTest {

    @Test
    void malformedUtf8QueueNamesAreRejectedAsSyntaxErrorsInsteadOfCollapsing() {
        for (byte[] name : new byte[][]{{(byte) 0xFE}, {(byte) 0xFF}, {0x61, (byte) 0xC3},
                {(byte) 0xED, (byte) 0xA0, (byte) 0x80}}) {
            byte[] payload = queueDeclarePayload(name);
            AmqpProtocolException error = assertThrows(AmqpProtocolException.class,
                    () -> AmqpCommandCodec.decode(new AmqpFrame(AmqpFrameType.METHOD, 1, payload)));
            assertEquals(AmqpConstants.REPLY_SYNTAX_ERROR, error.replyCode());
            assertTrue(error.getMessage().contains("UTF-8"), error.getMessage());
        }
        byte[] first = queueDeclarePayload(new byte[]{(byte) 0xFE});
        byte[] second = queueDeclarePayload(new byte[]{(byte) 0xFF});
        assertTrue(!Arrays.equals(first, second));
    }

    @Test
    void malformedUtf8TableKeysAndNestedTableEntriesAreRejected() {
        // connection.start-ok: client-properties table, mechanism, response, locale.
        assertInvalidTableEntry(new byte[]{1, (byte) 0xFE, 't', 1});
        assertInvalidTableEntry(new byte[]{1, 'x', 'F', 0, 0, 0, 4, 1, (byte) 0xC3, 't', 1});
    }

    @Test
    void binaryLongstrTableValueIsAcceptedAndPreserved() {
        byte[] raw = {(byte) 0xFF, 0x00, 0x7F};
        byte[] entry = new byte[1 + 1 + 1 + 4 + raw.length];
        int cursor = 0;
        entry[cursor++] = 1;
        entry[cursor++] = 'x';
        entry[cursor++] = 'S';
        entry[cursor++] = 0;
        entry[cursor++] = 0;
        entry[cursor++] = 0;
        entry[cursor++] = (byte) raw.length;
        System.arraycopy(raw, 0, entry, cursor, raw.length);

        ConnectionStartOk startOk = decodeStartOkWithTable(entry);
        AmqpBytes value = assertInstanceOf(AmqpBytes.class, startOk.clientProperties().get("x"));
        assertArrayEquals(raw, value.bytes());
        ConnectionStartOk reencoded = assertInstanceOf(ConnectionStartOk.class,
                AmqpCommandCodec.decode(AmqpCommandCodec.encode(startOk)));
        assertTrue(AmqpCommandCodec.fieldTableEquals(startOk.clientProperties(),
                reencoded.clientProperties()));
    }

    @Test
    void equivalentNumericTableValuesCompareEqualAcrossWireWidths() {
        Map<String, Object> first = new LinkedHashMap<>();
        first.put("int", 10);
        first.put("long", 10L);
        first.put("float", 1.5f);
        first.put("double", 1.5d);
        first.put("array", List.of(10, 1.5f));
        Map<String, Object> second = new LinkedHashMap<>();
        second.put("int", 10L);
        second.put("long", 10);
        second.put("float", 1.5d);
        second.put("double", 1.5f);
        second.put("array", List.of(10L, 1.5d));

        assertTrue(AmqpCommandCodec.fieldTableEquals(first, second),
                "equivalent integer and floating widths must compare equal");
        assertEquals(AmqpCommandCodec.fieldTableHash(first), AmqpCommandCodec.fieldTableHash(second));
        first.put("int", 11);
        assertTrue(!AmqpCommandCodec.fieldTableEquals(first, second));
    }

    @Test
    void allStandardFieldTableTagsRoundTrip() {
        Map<String, Object> arguments = new LinkedHashMap<>();
        arguments.put("string", "hello-消息");
        arguments.put("bool", true);
        arguments.put("byte", (byte) -5);
        arguments.put("short", (short) -1234);
        arguments.put("int", -42);
        arguments.put("long", 1234567890123L);
        arguments.put("float", 1.5f);
        arguments.put("double", -2.25d);
        arguments.put("decimal", new BigDecimal("12.34"));
        arguments.put("bytes", new byte[]{1, 2, 3});
        arguments.put("array", List.of("a", 7, new byte[]{9}));
        arguments.put("nested", Map.of("flag", false));
        arguments.put("void", null);

        QueueDeclare declared = new QueueDeclare(1, 0, "tables", false, false, false,
                false, false, arguments);
        AmqpCommand decoded = AmqpCommandCodec.decode(AmqpCommandCodec.encode(declared));
        QueueDeclare roundTripped = assertInstanceOf(QueueDeclare.class, decoded);
        assertEquals("tables", roundTripped.queue());
        Map<String, Object> table = roundTripped.arguments();
        assertEquals("hello-消息", table.get("string"));
        assertEquals(true, table.get("bool"));
        assertEquals((byte) -5, ((Number) table.get("byte")).byteValue());
        assertEquals((short) -1234, ((Number) table.get("short")).shortValue());
        assertEquals(-42, table.get("int"));
        assertEquals(1234567890123L, table.get("long"));
        assertEquals(1.5f, table.get("float"));
        assertEquals(-2.25d, table.get("double"));
        assertEquals(new BigDecimal("12.34"), table.get("decimal"));
        assertArrayEquals(new byte[]{1, 2, 3},
                ((com.project.mq.protocol.AmqpBytes) table.get("bytes")).bytes());
        List<?> array = assertInstanceOf(List.class, table.get("array"));
        assertEquals("a", array.get(0));
        assertEquals(7, array.get(1));
        assertArrayEquals(new byte[]{9},
                ((com.project.mq.protocol.AmqpBytes) array.get(2)).bytes());
        Map<?, ?> nested = assertInstanceOf(Map.class, table.get("nested"));
        assertEquals(false, nested.get("flag"));
        assertTrue(table.containsKey("void"));
        assertNull(table.get("void"));

        // Encoding the decoded command again must be byte-for-byte stable.
        AmqpCommand second = AmqpCommandCodec.decode(AmqpCommandCodec.encode(roundTripped));
        assertArrayEquals(AmqpCommandCodec.encode(roundTripped).payload(),
                AmqpCommandCodec.encode(second).payload());
    }

    @Test
    void writerAndReaderAgreeOnArrayOfNestedTables() {
        List<Object> entries = new ArrayList<>();
        entries.add("plain");
        entries.add(List.of(1, "two"));
        entries.add(Map.of("k", "v"));
        Map<String, Object> arguments = new LinkedHashMap<>();
        arguments.put("nested-arrays", entries);
        QueueDeclare declared = new QueueDeclare(1, 0, "arrays", false, false, false,
                false, false, arguments);
        QueueDeclare decoded = assertInstanceOf(QueueDeclare.class,
                AmqpCommandCodec.decode(AmqpCommandCodec.encode(declared)));
        List<?> top = assertInstanceOf(List.class, decoded.arguments().get("nested-arrays"));
        assertEquals("plain", top.get(0));
        assertEquals(List.of(1, "two"), top.get(1));
        assertEquals(Map.of("k", "v"), top.get(2));
    }

    @Test
    void byteArrayTableValuesCompareAndHashByContent() {
        Map<String, Object> first = new LinkedHashMap<>();
        first.put("bytes", new byte[]{1, 2, 3});
        first.put("array", List.of(new byte[]{4, 5}, Map.of("nested", new byte[]{6})));
        Map<String, Object> second = new LinkedHashMap<>();
        second.put("bytes", new byte[]{1, 2, 3});
        second.put("array", List.of(new byte[]{4, 5}, Map.of("nested", new byte[]{6})));
        assertTrue(AmqpCommandCodec.fieldTableEquals(first, second),
                "two independently decoded byte[] values must compare equal by content");
        assertEquals(AmqpCommandCodec.fieldTableHash(first), AmqpCommandCodec.fieldTableHash(second));
        second.put("bytes", new byte[]{1, 2, 4});
        assertTrue(!AmqpCommandCodec.fieldTableEquals(first, second));

        QueueDeclare declared = new QueueDeclare(1, 0, "bytes", false, true, false,
                false, false, first);
        QueueDeclare decoded = assertInstanceOf(QueueDeclare.class,
                AmqpCommandCodec.decode(AmqpCommandCodec.encode(declared)));
        assertTrue(AmqpCommandCodec.fieldTableEquals(declared.arguments(), decoded.arguments()));
        assertArrayEquals(new byte[]{1, 2, 3},
                ((com.project.mq.protocol.AmqpBytes) decoded.arguments().get("bytes")).bytes());
        QueueDeclare secondDecoding = assertInstanceOf(QueueDeclare.class,
                AmqpCommandCodec.decode(AmqpCommandCodec.encode(declared)));
        assertEquals(decoded, secondDecoding,
                "decoded commands with byte-string table values must compare equal by content");
    }

    private static void assertInvalidTableEntry(byte[] tableBody) {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        writeShort(payload, 10);
        writeShort(payload, 11);
        writeInt(payload, tableBody.length);
        payload.writeBytes(tableBody);
        payload.writeBytes(new byte[]{5, 'P', 'L', 'A', 'I', 'N'});
        writeInt(payload, 1);
        payload.write(0);
        payload.writeBytes(new byte[]{5, 'e', 'n', '_', 'U', 'S'});
        AmqpProtocolException error = assertThrows(AmqpProtocolException.class,
                () -> AmqpCommandCodec.decode(new AmqpFrame(AmqpFrameType.METHOD, 0, payload.toByteArray())));
        assertEquals(AmqpConstants.REPLY_SYNTAX_ERROR, error.replyCode(),
                "invalid UTF-8 must fail with SYNTAX-ERROR: " + error.getMessage());
        // A valid same-shape table decodes, proving the failure is the identifier bytes.
        ByteArrayOutputStream valid = new ByteArrayOutputStream();
        writeShort(valid, 10);
        writeShort(valid, 11);
        writeInt(valid, 4);
        valid.writeBytes(new byte[]{1, 'x', 't', 1});
        valid.writeBytes(new byte[]{5, 'P', 'L', 'A', 'I', 'N'});
        writeInt(valid, 1);
        valid.write(0);
        valid.writeBytes(new byte[]{5, 'e', 'n', '_', 'U', 'S'});
        ConnectionStartOk startOk = assertInstanceOf(ConnectionStartOk.class,
                AmqpCommandCodec.decode(new AmqpFrame(AmqpFrameType.METHOD, 0, valid.toByteArray())));
        assertEquals("PLAIN", startOk.mechanism());
        assertEquals(Map.of("x", true), startOk.clientProperties());
    }

    private static ConnectionStartOk decodeStartOkWithTable(byte[] tableBody) {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        writeShort(payload, 10);
        writeShort(payload, 11);
        writeInt(payload, tableBody.length);
        payload.writeBytes(tableBody);
        payload.writeBytes(new byte[]{5, 'P', 'L', 'A', 'I', 'N'});
        writeInt(payload, 0);
        payload.writeBytes(new byte[]{5, 'e', 'n', '_', 'U', 'S'});
        return assertInstanceOf(ConnectionStartOk.class,
                AmqpCommandCodec.decode(new AmqpFrame(AmqpFrameType.METHOD, 0, payload.toByteArray())));
    }

    private static byte[] queueDeclarePayload(byte[] queueName) {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        writeShort(payload, 50);
        writeShort(payload, 10);
        writeShort(payload, 0);
        payload.write(queueName.length);
        payload.writeBytes(queueName);
        payload.write(0);
        writeInt(payload, 0);
        return payload.toByteArray();
    }

    private static void writeShort(ByteArrayOutputStream out, int value) {
        out.write((value >>> 8) & 0xFF);
        out.write(value & 0xFF);
    }

    private static void writeInt(ByteArrayOutputStream out, long value) {
        out.write((int) ((value >>> 24) & 0xFF));
        out.write((int) ((value >>> 16) & 0xFF));
        out.write((int) ((value >>> 8) & 0xFF));
        out.write((int) (value & 0xFF));
    }
}
