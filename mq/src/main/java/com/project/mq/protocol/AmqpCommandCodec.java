package com.project.mq.protocol;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Wire codec for the strongly typed T02 commands in {@link AmqpCommand}.
 *
 * <p>A METHOD frame payload starts with big-endian class-id and method-id, followed by
 * the arguments in the order declared by {@code amqp-rabbitmq-0.9.1.json}. All
 * multi-byte integers are big-endian; strings and tables use the AMQP wire
 * representations documented in {@code doc/amqp.md}. The codec rejects truncated,
 * trailing or otherwise malformed arguments as SYNTAX-ERROR and valid methods outside
 * the T02 subset as NOT-IMPLEMENTED. Field-table nesting is also bounded by the local
 * {@link AmqpConstants#MAX_FIELD_TABLE_NESTING_DEPTH} safety limit.</p>
 */
public final class AmqpCommandCodec {

    private AmqpCommandCodec() {
    }

    public static AmqpFrame encode(AmqpCommand command) {
        Objects.requireNonNull(command, "command");
        Writer out = new Writer();
        out.writeShort(command.method().classId());
        out.writeShort(command.method().methodId());
        switch (command) {
            case AmqpCommand.ConnectionStart c -> {
                out.writeOctet(c.versionMajor());
                out.writeOctet(c.versionMinor());
                out.writeTable(c.serverProperties());
                out.writeLongstr(c.mechanisms());
                out.writeLongstr(c.locales());
            }
            case AmqpCommand.ConnectionStartOk c -> {
                out.writeTable(c.clientProperties());
                out.writeShortstr(c.mechanism());
                out.writeLongstr(c.response());
                out.writeShortstr(c.locale());
            }
            case AmqpCommand.ConnectionTune c -> {
                out.writeShort(c.channelMax());
                out.writeUnsignedInt(c.frameMax());
                out.writeShort(c.heartbeat());
            }
            case AmqpCommand.ConnectionTuneOk c -> {
                out.writeShort(c.channelMax());
                out.writeUnsignedInt(c.frameMax());
                out.writeShort(c.heartbeat());
            }
            case AmqpCommand.ConnectionOpen c -> {
                out.writeShortstr(c.virtualHost());
                out.writeShortstr(c.capabilities());
                out.writeOctet(c.insist() ? 1 : 0);
            }
            case AmqpCommand.ConnectionOpenOk c -> out.writeShortstr(c.knownHosts());
            case AmqpCommand.ConnectionClose c -> {
                out.writeShort(c.replyCode());
                out.writeShortstr(c.replyText());
                out.writeShort(c.classId());
                out.writeShort(c.methodId());
            }
            case AmqpCommand.ConnectionCloseOk ignored -> {
                // No arguments.
            }
            case AmqpCommand.ChannelOpen c -> out.writeShortstr(c.outOfBand());
            case AmqpCommand.ChannelOpenOk c -> out.writeLongstr(c.channelId());
            case AmqpCommand.ChannelClose c -> {
                out.writeShort(c.replyCode());
                out.writeShortstr(c.replyText());
                out.writeShort(c.classId());
                out.writeShort(c.methodId());
            }
            case AmqpCommand.ChannelCloseOk ignored -> {
                // No arguments.
            }
            case AmqpCommand.QueueDeclare c -> {
                out.writeShort(c.ticket());
                out.writeShortstr(c.queue());
                out.writeBits(c.passive(), c.durable(), c.exclusive(), c.autoDelete(), c.noWait());
                out.writeTable(c.arguments());
            }
            case AmqpCommand.QueueDeclareOk c -> {
                out.writeShortstr(c.queue());
                out.writeUnsignedInt(c.messageCount());
                out.writeUnsignedInt(c.consumerCount());
            }
            case AmqpCommand.QueuePurge c -> {
                out.writeShort(c.ticket());
                out.writeShortstr(c.queue());
                out.writeBits(c.noWait());
            }
            case AmqpCommand.QueuePurgeOk c -> out.writeUnsignedInt(c.messageCount());
            case AmqpCommand.QueueDelete c -> {
                out.writeShort(c.ticket());
                out.writeShortstr(c.queue());
                out.writeBits(c.ifUnused(), c.ifEmpty(), c.noWait());
            }
            case AmqpCommand.QueueDeleteOk c -> out.writeUnsignedInt(c.messageCount());
            case AmqpCommand.BasicQos c -> {
                out.writeUnsignedInt(c.prefetchSize());
                out.writeShort(c.prefetchCount());
                out.writeBits(c.global());
            }
            case AmqpCommand.BasicQosOk ignored -> {
                // No arguments.
            }
            case AmqpCommand.BasicConsume c -> {
                out.writeShort(c.ticket());
                out.writeShortstr(c.queue());
                out.writeShortstr(c.consumerTag());
                out.writeBits(c.noLocal(), c.noAck(), c.exclusive(), c.noWait());
                out.writeTable(c.arguments());
            }
            case AmqpCommand.BasicConsumeOk c -> out.writeShortstr(c.consumerTag());
            case AmqpCommand.BasicCancel c -> {
                out.writeShortstr(c.consumerTag());
                out.writeBits(c.noWait());
            }
            case AmqpCommand.BasicCancelOk c -> out.writeShortstr(c.consumerTag());
            case AmqpCommand.BasicPublish c -> {
                out.writeShort(c.ticket());
                out.writeShortstr(c.exchange());
                out.writeShortstr(c.routingKey());
                out.writeBits(c.mandatory(), c.immediate());
            }
            case AmqpCommand.BasicReturn c -> {
                out.writeShort(c.replyCode());
                out.writeShortstr(c.replyText());
                out.writeShortstr(c.exchange());
                out.writeShortstr(c.routingKey());
            }
            case AmqpCommand.BasicDeliver c -> {
                out.writeShortstr(c.consumerTag());
                out.writeLong(c.deliveryTag());
                out.writeBits(c.redelivered());
                out.writeShortstr(c.exchange());
                out.writeShortstr(c.routingKey());
            }
            case AmqpCommand.BasicGet c -> {
                out.writeShort(c.ticket());
                out.writeShortstr(c.queue());
                out.writeBits(c.noAck());
            }
            case AmqpCommand.BasicGetOk c -> {
                out.writeLong(c.deliveryTag());
                out.writeBits(c.redelivered());
                out.writeShortstr(c.exchange());
                out.writeShortstr(c.routingKey());
                out.writeUnsignedInt(c.messageCount());
            }
            case AmqpCommand.BasicGetEmpty c -> out.writeShortstr(c.clusterId());
            case AmqpCommand.BasicAck c -> {
                out.writeLong(c.deliveryTag());
                out.writeBits(c.multiple());
            }
            case AmqpCommand.BasicReject c -> {
                out.writeLong(c.deliveryTag());
                out.writeBits(c.requeue());
            }
            case AmqpCommand.BasicNack c -> {
                out.writeLong(c.deliveryTag());
                out.writeBits(c.multiple(), c.requeue());
            }
            case AmqpCommand.ConfirmSelect c -> out.writeBits(c.noWait());
            case AmqpCommand.ConfirmSelectOk ignored -> {
                // No arguments.
            }
            case AmqpCommand.ExchangeDeclare c -> {
                out.writeShort(c.ticket());
                out.writeShortstr(c.exchange());
                out.writeShortstr(c.type());
                out.writeBits(c.passive(), c.durable(), c.autoDelete(), c.internal(), c.noWait());
                out.writeTable(c.arguments());
            }
        }
        // toByteArray() already returns a fresh array that nothing else references; adopt
        // it instead of paying for a second full-frame defensive copy in AmqpFrame.
        return AmqpFrame.fromOwnedPayload(AmqpFrameType.METHOD, command.channel(), out.toByteArray());
    }

    public static AmqpCommand decode(AmqpFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (frame.type() != AmqpFrameType.METHOD) {
            throw new IllegalArgumentException(
                    "AMQP commands are METHOD frames, got " + frame.type());
        }

        Reader in = new Reader(frame.payloadView());
        if (in.remaining() < 4) {
            throw AmqpProtocolException.syntaxError(
                    "Malformed method frame: class-id and method-id need four bytes", 0, 0);
        }
        int classId = in.readUnsignedShort();
        int methodId = in.readUnsignedShort();
        Optional<AmqpMethod> found = AmqpMethod.findById(classId, methodId);
        if (found.isEmpty()) {
            throw AmqpProtocolException.notImplemented(
                    "Method (" + classId + ", " + methodId + ") is unknown", classId, methodId);
        }
        AmqpMethod method = found.get();

        // All methods in AMQP class 10 (connection.*) share CONNECTION_START.classId().
        if (method.classId() == AmqpMethod.CONNECTION_START.classId() && frame.channel() != 0) {
            throw AmqpProtocolException.commandInvalid(
                    method.amqpName() + " must use connection channel 0", method.classId(), method.methodId());
        }
        if (method.classId() != AmqpMethod.CONNECTION_START.classId() && frame.channel() == 0) {
            throw AmqpProtocolException.commandInvalid(
                    method.amqpName() + " must use a nonzero channel", method.classId(), method.methodId());
        }

        try {
            AmqpCommand command = switch (method) {
                case CONNECTION_START -> new AmqpCommand.ConnectionStart(
                        in.readOctet(), in.readOctet(), in.readTable(),
                        in.readLongstr(), in.readLongstr());
                case CONNECTION_START_OK -> new AmqpCommand.ConnectionStartOk(
                        in.readTable(), in.readShortstr(), in.readLongstrBytes(), in.readShortstr());
                case CONNECTION_TUNE -> new AmqpCommand.ConnectionTune(
                        in.readUnsignedShort(), in.readUnsignedInt(), in.readUnsignedShort());
                case CONNECTION_TUNE_OK -> new AmqpCommand.ConnectionTuneOk(
                        in.readUnsignedShort(), in.readUnsignedInt(), in.readUnsignedShort());
                case CONNECTION_OPEN -> new AmqpCommand.ConnectionOpen(
                        in.readShortstr(), in.readShortstr(), in.readSingleBit());
                case CONNECTION_OPEN_OK -> new AmqpCommand.ConnectionOpenOk(in.readShortstr());
                case CONNECTION_CLOSE -> new AmqpCommand.ConnectionClose(
                        in.readUnsignedShort(), in.readShortstr(),
                        in.readUnsignedShort(), in.readUnsignedShort());
                case CONNECTION_CLOSE_OK -> new AmqpCommand.ConnectionCloseOk();
                case CHANNEL_OPEN -> new AmqpCommand.ChannelOpen(frame.channel(), in.readShortstr());
                case CHANNEL_OPEN_OK -> new AmqpCommand.ChannelOpenOk(frame.channel(), in.readLongstr());
                case CHANNEL_CLOSE -> new AmqpCommand.ChannelClose(
                        frame.channel(), in.readUnsignedShort(), in.readShortstr(),
                        in.readUnsignedShort(), in.readUnsignedShort());
                case CHANNEL_CLOSE_OK -> new AmqpCommand.ChannelCloseOk(frame.channel());
                case QUEUE_DECLARE -> {
                    int ticket = in.readUnsignedShort();
                    String queue = in.readShortstr();
                    int bits = in.readBits(5);
                    yield new AmqpCommand.QueueDeclare(frame.channel(), ticket, queue,
                            bit(bits, 0), bit(bits, 1), bit(bits, 2), bit(bits, 3), bit(bits, 4),
                            in.readTable());
                }
                case QUEUE_DECLARE_OK -> new AmqpCommand.QueueDeclareOk(frame.channel(),
                        in.readShortstr(), in.readUnsignedInt(), in.readUnsignedInt());
                case QUEUE_PURGE -> {
                    int ticket = in.readUnsignedShort();
                    String queue = in.readShortstr();
                    yield new AmqpCommand.QueuePurge(frame.channel(), ticket, queue, bit(in.readBits(1), 0));
                }
                case QUEUE_PURGE_OK -> new AmqpCommand.QueuePurgeOk(frame.channel(), in.readUnsignedInt());
                case QUEUE_DELETE -> {
                    int ticket = in.readUnsignedShort();
                    String queue = in.readShortstr();
                    int bits = in.readBits(3);
                    yield new AmqpCommand.QueueDelete(frame.channel(), ticket, queue,
                            bit(bits, 0), bit(bits, 1), bit(bits, 2));
                }
                case QUEUE_DELETE_OK -> new AmqpCommand.QueueDeleteOk(frame.channel(), in.readUnsignedInt());
                case BASIC_QOS -> {
                    long prefetchSize = in.readUnsignedInt();
                    int prefetchCount = in.readUnsignedShort();
                    yield new AmqpCommand.BasicQos(frame.channel(), prefetchSize, prefetchCount,
                            bit(in.readBits(1), 0));
                }
                case BASIC_QOS_OK -> new AmqpCommand.BasicQosOk(frame.channel());
                case BASIC_CONSUME -> {
                    int ticket = in.readUnsignedShort();
                    String queue = in.readShortstr();
                    String consumerTag = in.readShortstr();
                    int bits = in.readBits(4);
                    yield new AmqpCommand.BasicConsume(frame.channel(), ticket, queue, consumerTag,
                            bit(bits, 0), bit(bits, 1), bit(bits, 2), bit(bits, 3), in.readTable());
                }
                case BASIC_CONSUME_OK -> new AmqpCommand.BasicConsumeOk(frame.channel(), in.readShortstr());
                case BASIC_CANCEL -> {
                    String consumerTag = in.readShortstr();
                    yield new AmqpCommand.BasicCancel(frame.channel(), consumerTag,
                            bit(in.readBits(1), 0));
                }
                case BASIC_CANCEL_OK -> new AmqpCommand.BasicCancelOk(frame.channel(), in.readShortstr());
                case BASIC_PUBLISH -> {
                    int ticket = in.readUnsignedShort();
                    String exchange = in.readShortstr();
                    String routingKey = in.readShortstr();
                    int bits = in.readBits(2);
                    yield new AmqpCommand.BasicPublish(frame.channel(), ticket, exchange, routingKey,
                            bit(bits, 0), bit(bits, 1));
                }
                case BASIC_RETURN -> new AmqpCommand.BasicReturn(frame.channel(), in.readUnsignedShort(),
                        in.readShortstr(), in.readShortstr(), in.readShortstr());
                case BASIC_DELIVER -> new AmqpCommand.BasicDeliver(frame.channel(), in.readShortstr(),
                        in.readLong(), bit(in.readBits(1), 0), in.readShortstr(), in.readShortstr());
                case BASIC_GET -> {
                    int ticket = in.readUnsignedShort();
                    String queue = in.readShortstr();
                    yield new AmqpCommand.BasicGet(frame.channel(), ticket, queue,
                            bit(in.readBits(1), 0));
                }
                case BASIC_GET_OK -> new AmqpCommand.BasicGetOk(frame.channel(), in.readLong(),
                        bit(in.readBits(1), 0), in.readShortstr(), in.readShortstr(), in.readUnsignedInt());
                case BASIC_GET_EMPTY -> new AmqpCommand.BasicGetEmpty(frame.channel(), in.readShortstr());
                case BASIC_ACK -> new AmqpCommand.BasicAck(frame.channel(), in.readLong(),
                        bit(in.readBits(1), 0));
                case BASIC_REJECT -> new AmqpCommand.BasicReject(frame.channel(), in.readLong(),
                        bit(in.readBits(1), 0));
                case BASIC_NACK -> {
                    long deliveryTag = in.readLong();
                    int bits = in.readBits(2);
                    yield new AmqpCommand.BasicNack(frame.channel(), deliveryTag,
                            bit(bits, 0), bit(bits, 1));
                }
                case CONFIRM_SELECT -> new AmqpCommand.ConfirmSelect(frame.channel(),
                        bit(in.readBits(1), 0));
                case CONFIRM_SELECT_OK -> new AmqpCommand.ConfirmSelectOk(frame.channel());
                case EXCHANGE_DECLARE -> {
                    int ticket = in.readUnsignedShort();
                    String exchange = in.readShortstr();
                    String type = in.readShortstr();
                    int bits = in.readBits(5);
                    yield new AmqpCommand.ExchangeDeclare(frame.channel(), ticket, exchange, type,
                            bit(bits, 0), bit(bits, 1), bit(bits, 2), bit(bits, 3), bit(bits, 4),
                            in.readTable());
                }
                default -> throw AmqpProtocolException.notImplemented(
                        method.amqpName() + " is not implemented by the T03 server", classId, methodId);
            };
            in.requireFullyConsumed(method.amqpName());
            return command;
        } catch (IllegalArgumentException malformed) {
            throw AmqpProtocolException.syntaxError(
                    "Malformed " + method.amqpName() + " payload: " + malformed.getMessage(),
                    classId, methodId);
        }
    }

    private static final class Writer {
        private byte[] buffer = new byte[32];
        private int size;

        private void ensure(int extra) {
            int needed = size + extra;
            if (needed < 0) {
                throw new IllegalArgumentException("AMQP method payload is too large");
            }
            if (needed > buffer.length) {
                int capacity = Math.max(needed, buffer.length + (buffer.length >> 1) + 8);
                buffer = Arrays.copyOf(buffer, capacity);
            }
        }

        void writeOctet(int value) {
            if (value < 0 || value > 0xFF) {
                throw new IllegalArgumentException("octet out of range: " + value);
            }
            ensure(1);
            buffer[size++] = (byte) value;
        }

        void writeShort(int value) {
            if (value < 0 || value > 0xFFFF) {
                throw new IllegalArgumentException("unsigned short out of range: " + value);
            }
            ensure(2);
            buffer[size++] = (byte) (value >>> 8);
            buffer[size++] = (byte) value;
        }

        void writeUnsignedInt(long value) {
            if (value < 0 || value > 0xFFFF_FFFFL) {
                throw new IllegalArgumentException("unsigned int out of range: " + value);
            }
            ensure(4);
            buffer[size++] = (byte) (value >>> 24);
            buffer[size++] = (byte) (value >>> 16);
            buffer[size++] = (byte) (value >>> 8);
            buffer[size++] = (byte) value;
        }

        void writeShortstr(String value) {
            byte[] utf8 = Objects.requireNonNull(value, "shortstr").getBytes(StandardCharsets.UTF_8);
            if (utf8.length > 255) {
                throw new IllegalArgumentException("shortstr exceeds 255 bytes: " + utf8.length);
            }
            writeOctet(utf8.length);
            writeBytes(utf8);
        }

        /** AMQP bit fields are packed least-significant bit first and padded with zeroes. */
        void writeBits(boolean... bits) {
            if (bits.length < 1 || bits.length > 8) {
                throw new IllegalArgumentException("invalid AMQP bit-field width: " + bits.length);
            }
            int packed = 0;
            for (int index = 0; index < bits.length; index++) {
                if (bits[index]) {
                    packed |= 1 << index;
                }
            }
            writeOctet(packed);
        }

        void writeLongstr(String value) {
            writeLongstr(Objects.requireNonNull(value, "longstr").getBytes(StandardCharsets.UTF_8));
        }

        void writeLongstr(byte[] value) {
            writeUnsignedInt(value.length);
            writeBytes(value);
        }

        void writeBytes(byte[] value) {
            ensure(value.length);
            System.arraycopy(value, 0, buffer, size, value.length);
            size += value.length;
        }

        void writeTable(Map<String, Object> table) {
            writeTable(table, 0);
        }

        private void writeTable(Map<String, Object> table, int depth) {
            requireFieldTableDepth(depth);
            Writer body = new Writer();
            for (Map.Entry<String, Object> entry : table.entrySet()) {
                body.writeShortstr(entry.getKey());
                writeFieldValue(body, entry.getValue(), depth);
            }
            byte[] encoded = body.toByteArray();
            writeUnsignedInt(encoded.length);
            writeBytes(encoded);
        }

        private void writeFieldValue(Writer target, Object value, int depth) {
            if (value instanceof String string) {
                target.writeOctet('S');
                target.writeLongstr(string);
            } else if (value == null) {
                target.writeOctet('V');
            } else if (value instanceof Boolean flag) {
                target.writeOctet('t');
                target.writeOctet(flag ? 1 : 0);
            } else if (value instanceof Byte number) {
                target.writeOctet('b');
                target.writeOctet(number & 0xFF);
            } else if (value instanceof Short number) {
                target.writeOctet('s');
                target.writeShort(number & 0xFFFF);
            } else if (value instanceof Integer number) {
                target.writeOctet('I');
                target.writeUnsignedInt(number & 0xFFFF_FFFFL);
            } else if (value instanceof Long number) {
                target.writeOctet('l');
                target.writeLong(number);
            } else if (value instanceof Float number) {
                target.writeOctet('f');
                target.writeUnsignedInt(Float.floatToRawIntBits(number) & 0xFFFF_FFFFL);
            } else if (value instanceof Double number) {
                target.writeOctet('d');
                target.writeLong(Double.doubleToRawLongBits(number));
            } else if (value instanceof BigDecimal number) {
                if (number.scale() < 0 || number.scale() > 255
                        || number.unscaledValue().bitLength() > 31) {
                    throw new IllegalArgumentException(
                            "AMQP decimal does not fit an unsigned octet scale and signed 32-bit value: "
                                    + number);
                }
                target.writeOctet('D');
                target.writeOctet(number.scale());
                target.writeUnsignedInt(number.unscaledValue().intValue() & 0xFFFF_FFFFL);
            } else if (value instanceof byte[] bytes) {
                target.writeOctet('x');
                target.writeLongstr(bytes);
            } else if (value instanceof AmqpBytes bytes) {
                target.writeOctet('x');
                target.writeLongstr(bytes.bytes());
            } else if (value instanceof List<?> list) {
                target.writeOctet('A');
                Writer array = new Writer();
                for (Object item : list) {
                    writeFieldValue(array, item, depth + 1);
                }
                byte[] encodedArray = array.toByteArray();
                target.writeUnsignedInt(encodedArray.length);
                target.writeBytes(encodedArray);
            } else if (value instanceof Map<?, ?> nested) {
                target.writeOctet('F');
                @SuppressWarnings("unchecked")
                Map<String, Object> stringKeyed = (Map<String, Object>) nested;
                target.writeTable(stringKeyed, depth + 1);
            } else {
                throw new IllegalArgumentException("Unsupported AMQP table value: " + value);
            }
        }

        void writeLong(long value) {
            ensure(8);
            buffer[size++] = (byte) (value >>> 56);
            buffer[size++] = (byte) (value >>> 48);
            buffer[size++] = (byte) (value >>> 40);
            buffer[size++] = (byte) (value >>> 32);
            buffer[size++] = (byte) (value >>> 24);
            buffer[size++] = (byte) (value >>> 16);
            buffer[size++] = (byte) (value >>> 8);
            buffer[size++] = (byte) value;
        }

        byte[] toByteArray() {
            // Returning the backing array when it is exactly full avoids a copy; the frame
            // adopts ownership through AmqpFrame.fromOwnedPayload and never mutates it.
            return size == buffer.length ? buffer : Arrays.copyOf(buffer, size);
        }
    }

    private static final class Reader {
        private final byte[] bytes;
        // Most hot methods (basic.ack/nack/reject/get) carry no strings; allocate the strict
        // decoder only when a string field is actually decoded.
        private CharsetDecoder utf8;
        private int position;

        Reader(byte[] bytes) {
            this.bytes = Objects.requireNonNull(bytes, "bytes");
        }

        int remaining() {
            return bytes.length - position;
        }

        private void require(int count) {
            if (count < 0 || count > remaining()) {
                throw new IllegalArgumentException("truncated AMQP payload at offset " + position
                        + ": need " + count + " bytes, have " + remaining());
            }
        }

        int readOctet() {
            require(1);
            return bytes[position++] & 0xFF;
        }

        int readUnsignedShort() {
            require(2);
            int value = ((bytes[position] & 0xFF) << 8) | (bytes[position + 1] & 0xFF);
            position += 2;
            return value;
        }

        private CharsetDecoder utf8() {
            CharsetDecoder decoder = utf8;
            if (decoder == null) {
                decoder = StandardCharsets.UTF_8.newDecoder()
                        .onMalformedInput(CodingErrorAction.REPORT)
                        .onUnmappableCharacter(CodingErrorAction.REPORT);
                utf8 = decoder;
            }
            return decoder;
        }

        long readUnsignedInt() {
            require(4);
            long value = ((long) (bytes[position] & 0xFF) << 24)
                    | ((long) (bytes[position + 1] & 0xFF) << 16)
                    | ((long) (bytes[position + 2] & 0xFF) << 8)
                    | (long) (bytes[position + 3] & 0xFF);
            position += 4;
            return value;
        }

        long readLong() {
            require(8);
            long value = 0;
            for (int i = 0; i < 8; i++) {
                value = (value << 8) | (bytes[position++] & 0xFF);
            }
            return value;
        }

        String readShortstr() {
            int length = readOctet();
            require(length);
            // AMQP identifiers are UTF-8 strings. Decoding must not silently replace
            // malformed bytes with U+FFFD: two distinct wire names would otherwise collapse
            // onto the same Java string and therefore onto the same queue key.
            String value = decodeUtf8(position, length);
            position += length;
            return value;
        }

        byte[] readLongstrBytes() {
            int length = readLengthPrefixedSize("longstr");
            byte[] value = new byte[length];
            System.arraycopy(bytes, position, value, 0, value.length);
            position += value.length;
            return value;
        }

        String readLongstr() {
            int length = readLengthPrefixedSize("longstr");
            String value = decodeUtf8(position, length);
            position += length;
            return value;
        }

        /**
         * A field-table 'S' value is a byte string, not an identifier. Keep valid UTF-8 as
         * a String for queue-argument API compatibility, but preserve arbitrary bytes
         * instead of rejecting legal RabbitMQ clients that send binary longstr values.
         */
        private Object readLongstrValue() {
            int length = readLengthPrefixedSize("longstr");
            int start = position;
            position += length;
            CharsetDecoder decoder = utf8();
            decoder.reset();
            try {
                return decoder.decode(ByteBuffer.wrap(bytes, start, length)).toString();
            } catch (CharacterCodingException binary) {
                byte[] raw = new byte[length];
                System.arraycopy(bytes, start, raw, 0, length);
                return new AmqpBytes(raw);
            }
        }

        private int readLengthPrefixedSize(String what) {
            long length = readUnsignedInt();
            if (length > Integer.MAX_VALUE || length > remaining()) {
                throw new IllegalArgumentException(
                        "invalid " + what + " length " + length + ", only " + remaining()
                                + " bytes remain");
            }
            return (int) length;
        }

        private String decodeUtf8(int offset, int length) {
            CharsetDecoder decoder = utf8();
            decoder.reset();
            try {
                return decoder.decode(ByteBuffer.wrap(bytes, offset, length)).toString();
            } catch (CharacterCodingException malformed) {
                throw new IllegalArgumentException(
                        "invalid UTF-8 sequence at offset " + offset + " (" + length + " bytes)",
                        malformed);
            }
        }

        boolean readSingleBit() {
            return bit(readBits(1), 0);
        }

        int readBits(int count) {
            if (count < 1 || count > 8) {
                throw new IllegalArgumentException("invalid AMQP bit-field width: " + count);
            }
            int packed = readOctet();
            int paddingMask = 0xFF & ~((1 << count) - 1);
            if ((packed & paddingMask) != 0) {
                throw new IllegalArgumentException("reserved bit padding must be zero, got 0x"
                        + Integer.toHexString(packed));
            }
            return packed;
        }

        Map<String, Object> readTable() {
            return readTable(0);
        }

        private Map<String, Object> readTable(int depth) {
            requireFieldTableDepth(depth);
            int length = readLengthPrefixedSize("table");
            int end = position + length;
            Map<String, Object> table = new LinkedHashMap<>();
            while (position < end) {
                String key = readShortstr();
                int tag = readOctet();
                Object value = readFieldValue(tag, depth);
                if (position > end) {
                    throw new IllegalArgumentException("field-table entry overruns its declared length");
                }
                table.put(key, value);
            }
            if (position != end) {
                throw new IllegalArgumentException("field-table length does not end on an entry boundary");
            }
            return table;
        }

        /**
         * Decodes one AMQP 0-9-1 field value. The returned Java representation is
         * deliberately value-oriented (small integers widen to Integer/Long, decimals to
         * BigDecimal); only the wire tag distinguishes e.g. 'I' from 'i'.
         */
        private Object readFieldValue(int tag, int depth) {
            return switch (tag) {
                case 't' -> readBoolean();
                case 'b' -> (int) (byte) readOctet();
                case 'B' -> readOctet();
                case 's', 'U' -> (int) (short) readUnsignedShort();
                case 'u' -> readUnsignedShort();
                case 'I' -> (int) readUnsignedInt();
                case 'i' -> readUnsignedInt();
                case 'l', 'L', 'T' -> readLong();
                case 'f' -> Float.intBitsToFloat((int) readUnsignedInt());
                case 'd' -> Double.longBitsToDouble(readLong());
                case 'D' -> {
                    int scale = readOctet();
                    int unscaled = (int) readUnsignedInt();
                    yield new BigDecimal(BigInteger.valueOf(unscaled), scale);
                }
                case 'S' -> readLongstrValue();
                case 'x' -> readLongstrBytes();
                case 'A' -> readArray(depth + 1);
                case 'F' -> readTable(depth + 1);
                case 'V' -> null;
                default -> throw new IllegalArgumentException(
                        "unsupported AMQP field-table type tag 0x" + Integer.toHexString(tag));
            };
        }

        private List<Object> readArray(int depth) {
            requireFieldTableDepth(depth);
            int length = readLengthPrefixedSize("field array");
            int end = position + length;
            List<Object> values = new ArrayList<>();
            while (position < end) {
                int tag = readOctet();
                values.add(readFieldValue(tag, depth));
            }
            if (position != end) {
                throw new IllegalArgumentException("field-array length does not end on an entry boundary");
            }
            return values;
        }

        private boolean readBoolean() {
            // AMQP encodes booleans as an octet: zero is false and any nonzero value is true.
            return readOctet() != 0;
        }

        void requireFullyConsumed(String methodName) {
            if (remaining() != 0) {
                throw new IllegalArgumentException(
                        "unexpected trailing bytes after " + methodName + ": " + remaining());
            }
        }
    }

    private static boolean bit(int packed, int index) {
        return (packed & (1 << index)) != 0;
    }

    /** Clips a shortstr reply to 255 UTF-8 bytes without splitting a code point. */
    static String fitShortstr(String text) {
        Objects.requireNonNull(text, "text");
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        if (bytes.length <= 255) {
            return text;
        }
        int end = 255;
        while (end > 0 && (bytes[end] & 0xC0) == 0x80) {
            end--;
        }
        return new String(bytes, 0, end, StandardCharsets.UTF_8);
    }

    /**
     * Deep equality for decoded AMQP field tables. {@code byte[]} ('x') values have
     * identity equality in {@code Map.equals}, which would make two identical decoded
     * declarations compare unequal; arrays, lists and nested tables are compared by
     * content instead.
     */
    public static boolean fieldTableEquals(Map<String, ?> left, Map<String, ?> right) {
        if (left == right) {
            return true;
        }
        if (left == null || right == null || left.size() != right.size()) {
            return false;
        }
        for (Map.Entry<String, ?> entry : left.entrySet()) {
            if (!right.containsKey(entry.getKey())
                    || !fieldValueEquals(entry.getValue(), right.get(entry.getKey()))) {
                return false;
            }
        }
        return true;
    }

    /** Content-based hash companion for {@link #fieldTableEquals(Map, Map)}. */
    public static int fieldTableHash(Map<String, ?> table) {
        int hash = 0;
        for (Map.Entry<String, ?> entry : table.entrySet()) {
            hash += entry.getKey().hashCode() ^ fieldValueHash(entry.getValue());
        }
        return hash;
    }

    private static boolean fieldValueEquals(Object left, Object right) {
        if (left == right) {
            return true;
        }
        if (left == null || right == null) {
            return false;
        }
        byte[] leftBytes = byteArrayValue(left);
        byte[] rightBytes = byteArrayValue(right);
        if (leftBytes != null || rightBytes != null) {
            return leftBytes != null && rightBytes != null
                    && java.util.Arrays.equals(leftBytes, rightBytes);
        }
        if (isIntegralNumber(left) && isIntegralNumber(right)) {
            return ((Number) left).longValue() == ((Number) right).longValue();
        }
        if (isFloatingNumber(left) && isFloatingNumber(right)) {
            return Double.compare(((Number) left).doubleValue(),
                    ((Number) right).doubleValue()) == 0;
        }
        if (left instanceof List<?> leftList && right instanceof List<?> rightList) {
            if (leftList.size() != rightList.size()) {
                return false;
            }
            for (int index = 0; index < leftList.size(); index++) {
                if (!fieldValueEquals(leftList.get(index), rightList.get(index))) {
                    return false;
                }
            }
            return true;
        }
        if (left instanceof Map<?, ?> leftMap && right instanceof Map<?, ?> rightMap) {
            if (leftMap.size() != rightMap.size()) {
                return false;
            }
            for (Map.Entry<?, ?> entry : leftMap.entrySet()) {
                if (!rightMap.containsKey(entry.getKey())
                        || !fieldValueEquals(entry.getValue(), rightMap.get(entry.getKey()))) {
                    return false;
                }
            }
            return true;
        }
        return left.equals(right);
    }

    private static int fieldValueHash(Object value) {
        if (value == null) {
            return 0;
        }
        if (value instanceof byte[] bytes) {
            return java.util.Arrays.hashCode(bytes);
        }
        if (value instanceof AmqpBytes bytes) {
            return bytes.hashCode();
        }
        if (isIntegralNumber(value)) {
            return Long.hashCode(((Number) value).longValue());
        }
        if (isFloatingNumber(value)) {
            return Double.hashCode(((Number) value).doubleValue());
        }
        if (value instanceof List<?> list) {
            int hash = 1;
            for (Object item : list) {
                hash = 31 * hash + fieldValueHash(item);
            }
            return hash;
        }
        if (value instanceof Map<?, ?> map) {
            int hash = 0;
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                hash += entry.getKey().hashCode() ^ fieldValueHash(entry.getValue());
            }
            return hash;
        }
        return value.hashCode();
    }

    private static byte[] byteArrayValue(Object value) {
        if (value instanceof byte[] bytes) {
            return bytes;
        }
        if (value instanceof AmqpBytes bytes) {
            return bytes.bytes();
        }
        return null;
    }

    private static boolean isIntegralNumber(Object value) {
        return value instanceof Byte || value instanceof Short
                || value instanceof Integer || value instanceof Long;
    }

    private static boolean isFloatingNumber(Object value) {
        return value instanceof Float || value instanceof Double;
    }

    private static void requireFieldTableDepth(int depth) {
        if (depth > AmqpConstants.MAX_FIELD_TABLE_NESTING_DEPTH) {
            throw new IllegalArgumentException("field-table nesting depth " + depth
                    + " exceeds local limit " + AmqpConstants.MAX_FIELD_TABLE_NESTING_DEPTH);
        }
    }
}
