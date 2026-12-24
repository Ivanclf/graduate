package com.project.mq.protocol;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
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
import static com.project.mq.protocol.AmqpCommand.ConfirmSelect;
import static com.project.mq.protocol.AmqpCommand.ConfirmSelectOk;
import static com.project.mq.protocol.AmqpCommand.BasicAck;
import static com.project.mq.protocol.AmqpCommand.BasicCancel;
import static com.project.mq.protocol.AmqpCommand.BasicCancelOk;
import static com.project.mq.protocol.AmqpCommand.BasicConsume;
import static com.project.mq.protocol.AmqpCommand.BasicConsumeOk;
import static com.project.mq.protocol.AmqpCommand.BasicDeliver;
import static com.project.mq.protocol.AmqpCommand.BasicGet;
import static com.project.mq.protocol.AmqpCommand.BasicGetEmpty;
import static com.project.mq.protocol.AmqpCommand.BasicGetOk;
import static com.project.mq.protocol.AmqpCommand.BasicNack;
import static com.project.mq.protocol.AmqpCommand.BasicPublish;
import static com.project.mq.protocol.AmqpCommand.BasicQos;
import static com.project.mq.protocol.AmqpCommand.BasicQosOk;
import static com.project.mq.protocol.AmqpCommand.BasicReject;
import static com.project.mq.protocol.AmqpCommand.BasicReturn;
import static com.project.mq.protocol.AmqpCommand.ExchangeDeclare;
import static com.project.mq.protocol.AmqpCommand.QueueDeclare;
import static com.project.mq.protocol.AmqpCommand.QueueDeclareOk;
import static com.project.mq.protocol.AmqpCommand.QueueDelete;
import static com.project.mq.protocol.AmqpCommand.QueueDeleteOk;
import static com.project.mq.protocol.AmqpCommand.QueuePurge;
import static com.project.mq.protocol.AmqpCommand.QueuePurgeOk;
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
    void queueMethodsPackFiveBitsIntoOneOctetAndUseTheSpecifiedFieldOrder() {
        assertPayload(hex("0032000A", "0000", "0171", "02", "00000000"),
                new QueueDeclare(1, 0, "q", false, true, false, false, false, Map.of()));
        assertPayload(hex("0032000B", "0171", "00000002", "00000003"),
                new QueueDeclareOk(1, "q", 2, 3));
        assertPayload(hex("0032001E", "0000", "0171", "00"),
                new QueuePurge(1, 0, "q", false));
        assertPayload(hex("0032001F", "00000002"), new QueuePurgeOk(1, 2));
        assertPayload(hex("00320028", "0000", "0171", "02"),
                new QueueDelete(1, 0, "q", false, true, false));
        assertPayload(hex("00320029", "00000002"), new QueueDeleteOk(1, 2));
    }

    @Test
    void basicMethodsPackBitsAndUnsignedFieldsInSpecifiedOrder() {
        assertPayload(hex("003C000A", "00000000", "000A", "00"),
                new BasicQos(1, 0, 10, false));
        assertPayload(hex("003C000B"), new BasicQosOk(1));
        assertPayload(hex("003C0014", "0000", "0171", "04", "74616731", "02", "00000000"),
                new BasicConsume(1, 0, "q", "tag1", false, true, false, false, Map.of()));
        assertPayload(hex("003C0015", "04", "74616731"), new BasicConsumeOk(1, "tag1"));
        assertPayload(hex("003C001E", "04", "74616731", "00"),
                new BasicCancel(1, "tag1", false));
        assertPayload(hex("003C001F", "04", "74616731"), new BasicCancelOk(1, "tag1"));
        assertPayload(hex("003C0028", "0000", "00", "0171", "01"),
                new BasicPublish(1, 0, "", "q", true, false));
        assertPayload(hex("003C0032", "0138", "08", "4E4F2D524F555445", "00", "0171"),
                new BasicReturn(1, 312, "NO-ROUTE", "", "q"));
        assertPayload(hex("003C003C", "04", "74616731", "0102030405060708", "01", "00", "0171"),
                new BasicDeliver(1, "tag1", 0x0102030405060708L, true, "", "q"));
        assertPayload(hex("003C0046", "0000", "0171", "00"),
                new BasicGet(1, 0, "q", false));
        assertPayload(hex("003C0047", "0000000000000002", "01", "00", "0171", "00000003"),
                new BasicGetOk(1, 2, true, "", "q", 3));
        assertPayload(hex("003C0048", "00"), new BasicGetEmpty(1, ""));
        assertPayload(hex("003C0050", "0000000000000002", "01"),
                new BasicAck(1, 2, true));
        assertPayload(hex("003C005A", "0000000000000002", "01"),
                new BasicReject(1, 2, true));
        assertPayload(hex("003C0078", "0000000000000002", "03"),
                new BasicNack(1, 2, true, true));
    }

    @Test
    void exchangeDeclareIsDecodedEvenThoughT03OnlyRejectsItExplicitly() {
        assertPayload(hex("0028000A", "0000", "026578", "06", "646972656374", "02", "00000000"),
                new ExchangeDeclare(1, 0, "ex", "direct",
                        false, true, false, false, false, Map.of()));
    }

    @Test
    void confirmSelectAndOkUseTheAmqpClass85WireShapes() {
        assertPayload(hex("0055000A", "00"), new ConfirmSelect(1, false));
        assertPayload(hex("0055000A", "01"), new ConfirmSelect(2, true));
        assertPayload(hex("0055000B"), new ConfirmSelectOk(1));
        assertEquals(new ConfirmSelect(7, true),
                AmqpCommandCodec.decode(AmqpCommandCodec.encode(new ConfirmSelect(7, true))));
        assertEquals(new ConfirmSelectOk(7),
                AmqpCommandCodec.decode(AmqpCommandCodec.encode(new ConfirmSelectOk(7))));
    }

    @Test
    void allT03QueueAndBasicCommandsRoundTrip() {
        Map<String, Object> arguments = new LinkedHashMap<>();
        arguments.put("x-max-length", 10L);
        arguments.put("nested", Map.of("enabled", true));
        List<AmqpCommand> commands = List.of(
                new QueueDeclare(3, 0, "q", false, true, true, false, false, arguments),
                new QueueDeclareOk(3, "q", 0xFFFF_FFFFL, 4),
                new QueuePurge(3, 0, "q", true),
                new QueuePurgeOk(3, 7),
                new QueueDelete(3, 0, "q", true, true, true),
                new QueueDeleteOk(3, 7),
                new BasicQos(3, 0, 65_535, true),
                new BasicQosOk(3),
                new BasicConsume(3, 0, "q", "consumer", true, false, true, true, arguments),
                new BasicConsumeOk(3, "consumer"),
                new BasicCancel(3, "consumer", true),
                new BasicCancelOk(3, "consumer"),
                new BasicPublish(3, 0, "", "q", true, true),
                new BasicReturn(3, 312, "NO-ROUTE", "", "q"),
                new BasicDeliver(3, "consumer", Long.MAX_VALUE, true, "", "q"),
                new BasicGet(3, 0, "q", true),
                new BasicGetOk(3, Long.MAX_VALUE, true, "", "q", 0xFFFF_FFFFL),
                new BasicGetEmpty(3, "cluster"),
                new BasicAck(3, Long.MAX_VALUE, true),
                new BasicReject(3, Long.MAX_VALUE, false),
                new BasicNack(3, Long.MAX_VALUE, true, false),
                new ExchangeDeclare(3, 0, "ex", "direct", false, true, false, false, true, arguments));
        for (AmqpCommand command : commands) {
            AmqpFrame frame = AmqpCommandCodec.encode(command);
            assertEquals(command.channel(), frame.channel());
            assertEquals(command, AmqpCommandCodec.decode(frame), command.method().amqpName());
        }
    }

    @Test
    void everyT03FieldBearingCommandRejectsTruncationAndTrailingBytesAsSyntaxError() {
        List<AmqpCommand> commands = List.of(
                new QueueDeclare(1, 0, "q", false, false, false, false, false, Map.of()),
                new QueueDeclareOk(1, "q", 1, 2),
                new QueuePurge(1, 0, "q", false),
                new QueuePurgeOk(1, 1),
                new QueueDelete(1, 0, "q", false, false, false),
                new QueueDeleteOk(1, 1),
                new BasicQos(1, 0, 1, false),
                new BasicConsume(1, 0, "q", "tag", false, false, false, false, Map.of()),
                new BasicConsumeOk(1, "tag"),
                new BasicCancel(1, "tag", false),
                new BasicCancelOk(1, "tag"),
                new BasicPublish(1, 0, "", "q", false, false),
                new BasicReturn(1, 312, "NO-ROUTE", "", "q"),
                new BasicDeliver(1, "tag", 1, false, "", "q"),
                new BasicGet(1, 0, "q", false),
                new BasicGetOk(1, 1, false, "", "q", 0),
                new BasicGetEmpty(1, ""),
                new BasicAck(1, 1, false),
                new BasicReject(1, 1, true),
                new BasicNack(1, 1, false, true),
                new ExchangeDeclare(1, 0, "ex", "direct", false, false, false, false, false, Map.of()));
        for (AmqpCommand command : commands) {
            AmqpFrame valid = AmqpCommandCodec.encode(command);
            byte[] truncated = java.util.Arrays.copyOf(valid.payload(), valid.payload().length - 1);
            AmqpProtocolException shortError = assertThrows(AmqpProtocolException.class,
                    () -> AmqpCommandCodec.decode(
                            new AmqpFrame(AmqpFrameType.METHOD, valid.channel(), truncated)),
                    command.method().amqpName() + " truncated");
            assertReply(shortError, 502, "SYNTAX-ERROR");

            byte[] oversized = java.util.Arrays.copyOf(valid.payload(), valid.payload().length + 1);
            AmqpProtocolException trailingError = assertThrows(AmqpProtocolException.class,
                    () -> AmqpCommandCodec.decode(
                            new AmqpFrame(AmqpFrameType.METHOD, valid.channel(), oversized)),
                    command.method().amqpName() + " trailing");
            assertReply(trailingError, 502, "SYNTAX-ERROR");
        }
    }

    @Test
    void t03FieldsRejectInvalidRangesAndReservedBitPadding() {
        Map<String, Object> nullValue = new LinkedHashMap<>();
        nullValue.put("nullValue", null);
        assertThrows(NullPointerException.class,
                () -> new QueueDeclare(1, 0, "q", false, false, false, false, false, nullValue));
        assertThrows(IllegalArgumentException.class,
                () -> new QueueDeclare(1, 0, "q".repeat(256), false, false, false, false, false, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new QueueDeclareOk(1, "q", -1, 0));
        assertThrows(IllegalArgumentException.class, () -> new QueuePurgeOk(1, 0x1_0000_0000L));
        assertThrows(IllegalArgumentException.class,
                () -> new BasicQos(1, -1, 0, false));
        assertThrows(IllegalArgumentException.class,
                () -> new BasicQos(1, 0, 65_536, false));
        assertThrows(IllegalArgumentException.class,
                () -> new BasicConsume(1, 0, "q", "tag", false, false, false, false,
                        Map.of("unsupported", new Object())));
        assertThrows(IllegalArgumentException.class,
                () -> new BasicDeliver(1, "tag", -1, false, "", "q"));
        assertThrows(IllegalArgumentException.class,
                () -> new BasicAck(0, 1, false));

        AmqpFrame publish = AmqpCommandCodec.encode(new BasicPublish(1, 0, "", "q", false, false));
        byte[] payload = publish.payload();
        payload[payload.length - 1] = 0x04; // reserved bit 2 is not defined for basic.publish
        AmqpProtocolException padding = assertThrows(AmqpProtocolException.class,
                () -> AmqpCommandCodec.decode(new AmqpFrame(AmqpFrameType.METHOD, 1, payload)));
        assertReply(padding, 502, "SYNTAX-ERROR");
    }

    @Test
    void t03ChannelScopedMethodsMustUseANonzeroChannel() {
        for (AmqpCommand command : List.of(
                new QueueDeclare(1, 0, "q", false, false, false, false, false, Map.of()),
                new BasicPublish(1, 0, "", "q", false, false),
                new BasicAck(1, 1, false),
                new ExchangeDeclare(1, 0, "ex", "direct", false, false, false, false, false, Map.of()))) {
            AmqpFrame valid = AmqpCommandCodec.encode(command);
            AmqpProtocolException error = assertThrows(AmqpProtocolException.class,
                    () -> AmqpCommandCodec.decode(
                            new AmqpFrame(AmqpFrameType.METHOD, 0, valid.payload())));
            assertReply(error, 503, "COMMAND-INVALID");
            assertEquals(command.method().classId(), error.classId());
            assertEquals(command.method().methodId(), error.methodId());
        }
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
    void unknownOrStillUnsupportedMethodsReturnNotImplemented540() {
        for (byte[] payload : List.of(
                new byte[]{0x00, 0x3C, 0x00, 0x6E},   // basic.recover: known but outside T03
                new byte[]{0x00, 0x63, 0x00, 0x01})) { // unknown class 99
            AmqpProtocolException error = assertThrows(AmqpProtocolException.class,
                    () -> AmqpCommandCodec.decode(
                            new AmqpFrame(AmqpFrameType.METHOD, 1, payload)));
            assertReply(error, 540, "NOT-IMPLEMENTED");
        }

        AmqpProtocolException shortHeader = assertThrows(AmqpProtocolException.class,
                () -> AmqpCommandCodec.decode(new AmqpFrame(AmqpFrameType.METHOD, 0, new byte[]{0, 10, 0})));
        assertReply(shortHeader, 502, "SYNTAX-ERROR");
    }

    @Test
    void connectionMethodsMustUseChannelZeroAndChannelMethodsMustUseNonzeroChannel() {
        List<AmqpCommand> connectionMethods = List.of(
                new ConnectionStart(0, 9, Map.of(), "PLAIN", "en_US"),
                new ConnectionStartOk(Map.of(), "PLAIN", new byte[0], "en_US"),
                new ConnectionTune(2047, 131_072L, 60),
                new ConnectionTuneOk(2047, 131_072L, 60),
                new ConnectionOpen("/", "", false),
                new ConnectionOpenOk(""),
                new ConnectionClose(200, "OK", 0, 0),
                new ConnectionCloseOk());
        for (AmqpCommand command : connectionMethods) {
            AmqpFrame valid = AmqpCommandCodec.encode(command);
            AmqpProtocolException connectionOnChannelOne = assertThrows(AmqpProtocolException.class,
                    () -> AmqpCommandCodec.decode(new AmqpFrame(AmqpFrameType.METHOD, 1, valid.payload())),
                    command.method().amqpName());
            assertReply(connectionOnChannelOne, 503, "COMMAND-INVALID");
            assertEquals(command.method().classId(), connectionOnChannelOne.classId());
            assertEquals(command.method().methodId(), connectionOnChannelOne.methodId());
        }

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
    void shortstrReplyClippingDoesNotSplitAMultibyteCodePoint() {
        String fitted = AmqpCommandCodec.fitShortstr("a" + "错".repeat(100));

        assertEquals("a" + "错".repeat(84), fitted);
        assertEquals(253, fitted.getBytes(StandardCharsets.UTF_8).length);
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
