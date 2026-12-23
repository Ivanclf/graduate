package com.project.mq.protocol;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static com.project.mq.protocol.AmqpCommand.ChannelClose;
import static com.project.mq.protocol.AmqpCommand.ChannelCloseOk;
import static com.project.mq.protocol.AmqpCommand.ChannelOpen;
import static com.project.mq.protocol.AmqpCommand.ChannelOpenOk;
import static com.project.mq.protocol.AmqpCommand.ConnectionClose;
import static com.project.mq.protocol.AmqpCommand.ConnectionCloseOk;
import static com.project.mq.protocol.AmqpCommand.ConnectionOpen;
import static com.project.mq.protocol.AmqpCommand.ConnectionOpenOk;
import static com.project.mq.protocol.AmqpCommand.ConnectionStart;
import static com.project.mq.protocol.AmqpCommand.ConnectionStartOk;
import static com.project.mq.protocol.AmqpCommand.ConnectionTune;
import static com.project.mq.protocol.AmqpCommand.ConnectionTuneOk;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AmqpCommandCodecTest {

    private static final byte[] PLAIN_GUEST = new byte[]{
            0x00, 'g', 'u', 'e', 's', 't', 0x00, 'g', 'u', 'e', 's', 't'
    };

    @Test
    void documentedConnectionMethodsHaveExactBigEndianPayloads() {
        assertPayload(hex(
                "000A000A", "0009", "00000000",
                "00000005", "504C41494E", "00000005", "656E5F5553"),
                new ConnectionStart(0, 9, Map.of(), "PLAIN", "en_US"));
        assertPayload(hex(
                "000A000B", "00000000", "05", "504C41494E",
                "0000000C", "006775657374006775657374", "05", "656E5F5553"),
                new ConnectionStartOk(Map.of(), "PLAIN", PLAIN_GUEST, "en_US"));
        assertPayload(hex("000A001E", "07FF", "00020000", "003C"),
                new ConnectionTune(2047, 131_072L, 60));
        assertPayload(hex("000A001F", "07FF", "00020000", "003C"),
                new ConnectionTuneOk(2047, 131_072L, 60));
        assertPayload(hex("000A0028", "01", "2F", "00", "00"),
                new ConnectionOpen("/", "", false));
        assertPayload(hex("000A0029", "00"), new ConnectionOpenOk(""));
        assertPayload(hex("000A0032", "00C8", "02", "4F4B", "0000", "0000"),
                new ConnectionClose(200, "OK", 0, 0));
        assertPayload(hex("000A0033"), new ConnectionCloseOk());
    }

    @Test
    void channelMethodsHaveExactBigEndianPayloads() {
        assertPayload(hex("0014000A", "00"), new ChannelOpen(1, ""));
        assertPayload(hex("0014000B", "00000000"), new ChannelOpenOk(1, ""));
        assertPayload(hex("00140028", "00C8", "02", "4F4B", "0000", "0000"),
                new ChannelClose(2, 200, "OK", 0, 0));
        assertPayload(hex("00140029"), new ChannelCloseOk(2));
    }

    @Test
    void allT02CommandsRoundTripThroughTheirWirePayload() {
        List<AmqpCommand> commands = List.of(
                new ConnectionStart(0, 9, Map.of(), "PLAIN AMQPLAIN", "en_US"),
                new ConnectionStartOk(Map.of("product", "client"), "PLAIN", PLAIN_GUEST, "en_US"),
                new ConnectionTune(2047, 131_072L, 60),
                new ConnectionTuneOk(1024, 65_536L, 2),
                new ConnectionOpen("/", "", true),
                new ConnectionOpenOk("mq.local"),
                new ConnectionClose(403, "ACCESS-REFUSED - bad login", 10, 11),
                new ConnectionCloseOk(),
                new ChannelOpen(7, "out-of-band"),
                new ChannelOpenOk(7, "channel-id"),
                new ChannelClose(7, 504, "CHANNEL-ERROR - details", 20, 40),
                new ChannelCloseOk(7)
        );

        for (AmqpCommand command : commands) {
            AmqpFrame frame = AmqpCommandCodec.encode(command);
            assertEquals(AmqpFrameType.METHOD, frame.type());
            assertEquals(command.channel(), frame.channel());
            assertEquals(command, AmqpCommandCodec.decode(frame), command.method().amqpName());
        }
    }

    @Test
    void nestedTablesAndLongStringsRoundTripWithAmqpFieldTypes() {
        Map<String, Object> capabilities = new LinkedHashMap<>();
        capabilities.put("publisher_confirms", true);
        capabilities.put("basic.nack", false);
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("product", "RabbitMQ");
        properties.put("version", "5.37.1");
        properties.put("count", 42);
        properties.put("long-count", 5_000_000_000L);
        properties.put("capabilities", capabilities);

        ConnectionStart start = new ConnectionStart(0, 9, properties, "PLAIN", "en_US");
        ConnectionStart decoded = (ConnectionStart) AmqpCommandCodec.decode(
                AmqpCommandCodec.encode(start));

        assertEquals(properties, decoded.serverProperties());
        assertEquals("RabbitMQ", decoded.serverProperties().get("product"));
        assertEquals(Integer.valueOf(42), decoded.serverProperties().get("count"));
        assertEquals(Long.valueOf(5_000_000_000L), decoded.serverProperties().get("long-count"));
        assertEquals(Boolean.TRUE, ((Map<?, ?>) decoded.serverProperties()
                .get("capabilities")).get("publisher_confirms"));
    }

    @Test
    void tableAndCredentialBytesAreDefensivelyCopiedAndReadOnly() {
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("flag", true);
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("nested", nested);
        byte[] response = PLAIN_GUEST.clone();
        ConnectionStartOk command = new ConnectionStartOk(source, "PLAIN", response, "en_US");

        source.put("later", "mutation");
        nested.put("other", false);
        response[0] = 'X';
        byte[] firstRead = command.response();
        firstRead[1] = 'X';

        assertArrayEquals(PLAIN_GUEST, command.response());
        assertFalse(command.clientProperties().containsKey("later"));
        assertThrows(UnsupportedOperationException.class,
                () -> command.clientProperties().put("x", "y"));
        @SuppressWarnings("unchecked")
        Map<String, Object> decodedNested =
                (Map<String, Object>) command.clientProperties().get("nested");
        assertFalse(decodedNested.containsKey("other"));
        assertThrows(UnsupportedOperationException.class, () -> decodedNested.put("x", "y"));
    }

    @Test
    void everyFieldBearingCommandRejectsTruncationAsSyntaxError() {
        List<AmqpCommand> commands = List.of(
                new ConnectionStart(0, 9, Map.of(), "PLAIN", "en_US"),
                new ConnectionStartOk(Map.of(), "PLAIN", PLAIN_GUEST, "en_US"),
                new ConnectionTune(2047, 131_072L, 60),
                new ConnectionTuneOk(2047, 131_072L, 60),
                new ConnectionOpen("/", "", false),
                new ConnectionOpenOk(""),
                new ConnectionClose(200, "OK", 0, 0),
                new ChannelOpen(1, ""),
                new ChannelOpenOk(1, ""),
                new ChannelClose(1, 200, "OK", 0, 0),
                new ChannelCloseOk(1)
        );
        for (AmqpCommand command : commands) {
            AmqpFrame valid = AmqpCommandCodec.encode(command);
            byte[] truncated = java.util.Arrays.copyOf(valid.payload(), valid.payload().length - 1);
            AmqpFrame frame = new AmqpFrame(AmqpFrameType.METHOD, valid.channel(), truncated);

            AmqpProtocolException error = assertThrows(AmqpProtocolException.class,
                    () -> AmqpCommandCodec.decode(frame), command.method().amqpName());
            assertReply(error, 502, "SYNTAX-ERROR");
        }
    }

    @Test
    void trailingBytesAfterMethodArgumentsAreASyntaxError() {
        for (AmqpCommand command : List.of(
                new ConnectionTuneOk(2047, 131_072L, 60),
                new ConnectionOpen("/", "", false),
                new ChannelOpen(1, ""),
                new ConnectionCloseOk())) {
            AmqpFrame valid = AmqpCommandCodec.encode(command);
            byte[] oversized = java.util.Arrays.copyOf(valid.payload(), valid.payload().length + 1);
            AmqpProtocolException error = assertThrows(AmqpProtocolException.class,
                    () -> AmqpCommandCodec.decode(
                            new AmqpFrame(AmqpFrameType.METHOD, valid.channel(), oversized)));
            assertReply(error, 502, "SYNTAX-ERROR");
        }
    }

    @Test
    void unknownOrT02UnsupportedMethodsReturnNotImplemented540() {
        for (byte[] payload : List.of(
                new byte[]{0x00, 0x32, 0x00, 0x0A},   // queue.declare, a valid but not-yet-served method
                new byte[]{0x00, 0x63, 0x00, 0x01})) { // unknown class 99
            AmqpProtocolException error = assertThrows(AmqpProtocolException.class,
                    () -> AmqpCommandCodec.decode(
                            new AmqpFrame(AmqpFrameType.METHOD, 0, payload)));
            assertReply(error, 540, "NOT-IMPLEMENTED");
        }

        AmqpProtocolException shortHeader = assertThrows(AmqpProtocolException.class,
                () -> AmqpCommandCodec.decode(new AmqpFrame(AmqpFrameType.METHOD, 0, new byte[]{0, 10, 0})));
        assertReply(shortHeader, 502, "SYNTAX-ERROR");
    }

    @Test
    void connectionMethodsMustUseChannelZeroAndChannelMethodsMustUseNonzeroChannel() {
        AmqpFrame validTune = AmqpCommandCodec.encode(new ConnectionTune(2047, 131_072L, 60));
        AmqpProtocolException connectionOnChannelOne = assertThrows(AmqpProtocolException.class,
                () -> AmqpCommandCodec.decode(new AmqpFrame(AmqpFrameType.METHOD, 1, validTune.payload())));
        assertReply(connectionOnChannelOne, 503, "COMMAND-INVALID");
        assertEquals(AmqpMethod.CONNECTION_TUNE.classId(), connectionOnChannelOne.classId());
        assertEquals(AmqpMethod.CONNECTION_TUNE.methodId(), connectionOnChannelOne.methodId());

        AmqpFrame validChannelOpen = AmqpCommandCodec.encode(new ChannelOpen(1, ""));
        AmqpProtocolException channelOpenOnZero = assertThrows(AmqpProtocolException.class,
                () -> AmqpCommandCodec.decode(
                        new AmqpFrame(AmqpFrameType.METHOD, 0, validChannelOpen.payload())));
        assertReply(channelOpenOnZero, 503, "COMMAND-INVALID");
        assertEquals(AmqpMethod.CHANNEL_OPEN.classId(), channelOpenOnZero.classId());
        assertEquals(AmqpMethod.CHANNEL_OPEN.methodId(), channelOpenOnZero.methodId());
    }

    @Test
    void constructorsRejectOutOfRangeWireFieldsAndOverlongShortStrings() {
        assertThrows(IllegalArgumentException.class, () -> new ChannelOpen(0, ""));
        assertThrows(IllegalArgumentException.class, () -> new ChannelOpen(65_536, ""));
        assertThrows(IllegalArgumentException.class, () -> new ChannelOpenOk(0, ""));
        assertThrows(IllegalArgumentException.class, () -> new ConnectionTune(65_536, 131_072L, 60));
        assertThrows(IllegalArgumentException.class, () -> new ConnectionTune(1, -1L, 60));
        assertThrows(IllegalArgumentException.class, () -> new ConnectionTune(1, 0x1_0000_0000L, 60));
        assertThrows(IllegalArgumentException.class, () -> new ConnectionTune(1, 131_072L, 65_536));
        assertThrows(IllegalArgumentException.class,
                () -> new ConnectionOpen("x".repeat(256), "", false));
        assertThrows(IllegalArgumentException.class,
                () -> new ConnectionClose(65_536, "bad", 0, 0));
        assertThrows(IllegalArgumentException.class,
                () -> new ConnectionOpen("x".repeat(256), "", false));
    }

    @Test
    void protocolExceptionCarriesStandardConnectionCloseResponse() {
        AmqpProtocolException error = AmqpProtocolException.accessRefused(
                "bad credentials", 10, 11);

        assertReply(error, 403, "ACCESS-REFUSED");
        AmqpFrame frame = error.toConnectionCloseFrame();
        assertEquals(AmqpFrameType.METHOD, frame.type());
        assertEquals(0, frame.channel());
        ConnectionClose close = (ConnectionClose) AmqpCommandCodec.decode(frame);
        assertEquals(403, close.replyCode());
        assertEquals(error.replyText(), close.replyText());
        assertEquals(10, close.classId());
        assertEquals(11, close.methodId());
    }

    @Test
    void aStringValueThatLooksLikeAnotherTagIsStillOneValue() {
        // Type tags belong to the enclosing table entry, not to the UTF-8 payload.
        Map<String, Object> properties = Map.of("untrusted", "t\u0000Snot-a-tag");
        ConnectionStart start = new ConnectionStart(0, 9, properties, "PLAIN", "en_US");
        ConnectionStart decoded = (ConnectionStart) AmqpCommandCodec.decode(
                AmqpCommandCodec.encode(start));

        assertEquals("t\u0000Snot-a-tag", decoded.serverProperties().get("untrusted"));
        assertEquals(1, decoded.serverProperties().size());
        assertEquals("PLAIN", decoded.mechanisms());
    }

    @Test
    void supportedFieldTableNestingRoundTripsAtTheLimit() {
        Map<String, Object> properties = nestedTable(32);

        ConnectionStartOk decoded = (ConnectionStartOk) AmqpCommandCodec.decode(
                AmqpCommandCodec.encode(new ConnectionStartOk(properties, "PLAIN", PLAIN_GUEST, "en_US")));

        assertEquals(properties, decoded.clientProperties());
    }

    @Test
    void fieldTableNestingBeyondTheLimitIsARejectedSyntaxError() {
        for (int depth : new int[]{33, 5_000}) {
            AmqpFrame frame = new AmqpFrame(AmqpFrameType.METHOD, 0, nestedStartOkPayload(depth));

            AmqpProtocolException error = assertThrows(AmqpProtocolException.class,
                    () -> AmqpCommandCodec.decode(frame), "depth=" + depth);

            assertReply(error, 502, "SYNTAX-ERROR");
            assertTrue(error.replyText().contains("nesting"), error.replyText());
        }
    }

    @Test
    void tableConstructorsRejectDeepOrCyclicInputWithIllegalArgumentException() {
        IllegalArgumentException tooDeep = assertThrows(IllegalArgumentException.class,
                () -> new ConnectionStartOk(nestedTable(33), "PLAIN", PLAIN_GUEST, "en_US"));
        assertTrue(tooDeep.getMessage().contains("nesting"), tooDeep.getMessage());

        Map<String, Object> cyclic = new LinkedHashMap<>();
        cyclic.put("self", cyclic);
        assertThrows(IllegalArgumentException.class,
                () -> new ConnectionStartOk(cyclic, "PLAIN", PLAIN_GUEST, "en_US"));
    }

    private static void assertPayload(String expectedHex, AmqpCommand command) {
        AmqpFrame frame = AmqpCommandCodec.encode(command);
        assertEquals(AmqpFrameType.METHOD, frame.type());
        assertEquals(command.channel(), frame.channel());
        assertEquals(expectedHex, HexFormat.of().withUpperCase().formatHex(frame.payload()),
                command.method().amqpName());
        assertEquals(command, AmqpCommandCodec.decode(frame));
    }

    private static String hex(String... pieces) {
        return String.join("", pieces).toUpperCase(Locale.ROOT);
    }

    private static Map<String, Object> nestedTable(int depth) {
        Map<String, Object> table = new LinkedHashMap<>();
        for (int level = 0; level < depth; level++) {
            Map<String, Object> parent = new LinkedHashMap<>();
            parent.put("level", table);
            table = parent;
        }
        return table;
    }

    /**
     * Builds the raw bytes independently of the production Writer and record constructors,
     * so decoder-only depth handling is exercised even if construction is already guarded.
     */
    private static byte[] nestedStartOkPayload(int depth) {
        byte[] table = {0, 0, 0, 0};
        for (int level = 0; level < depth; level++) {
            ByteArrayOutputStream parent = new ByteArrayOutputStream();
            writeUnsignedInt(parent, table.length + 3);
            parent.write(1);
            parent.write('a');
            parent.write('F');
            parent.write(table, 0, table.length);
            table = parent.toByteArray();
        }

        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        payload.write(0);
        payload.write(10);
        payload.write(0);
        payload.write(11);
        payload.write(table, 0, table.length);
        payload.write(5);
        payload.writeBytes("PLAIN".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        writeUnsignedInt(payload, PLAIN_GUEST.length);
        payload.write(PLAIN_GUEST, 0, PLAIN_GUEST.length);
        payload.write(5);
        payload.writeBytes("en_US".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        return payload.toByteArray();
    }

    private static void writeUnsignedInt(ByteArrayOutputStream out, int value) {
        out.write((value >>> 24) & 0xFF);
        out.write((value >>> 16) & 0xFF);
        out.write((value >>> 8) & 0xFF);
        out.write(value & 0xFF);
    }

    private static void assertReply(AmqpProtocolException error, int code, String name) {
        assertEquals(code, error.replyCode());
        assertEquals(name, error.replyName());
        assertTrue(error.replyText().startsWith(name + " - "), error.replyText());
        assertTrue(error.getMessage().contains(name + " (" + code + ")"), error.getMessage());
    }
}
