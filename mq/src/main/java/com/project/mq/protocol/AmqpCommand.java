package com.project.mq.protocol;

import java.nio.charset.StandardCharsets;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Typed AMQP 0-9-1 commands needed for T02 connection handshake and channel control.
 *
 * <p>This is deliberately a small, strongly typed subset rather than a general-purpose
 * method argument map. Later tasks can add their own method records next to these.
 * Connection-class commands always use channel 0; channel-class commands carry their
 * positive logical channel number. Field-table arguments and clientProperties expose
 * AMQP {@code 'x'} byte-string values as immutable {@link AmqpBytes} values (content-based
 * equality) rather than mutable {@code byte[]} arrays.</p>
 */
public sealed interface AmqpCommand {

    AmqpMethod method();

    /** Connection-class commands use channel 0; channel-scoped records override this accessor. */
    default int channel() {
        return 0;
    }

    record ConnectionStart(int versionMajor, int versionMinor,
                           Map<String, Object> serverProperties,
                           String mechanisms, String locales) implements AmqpCommand {
        public ConnectionStart {
            unsignedOctet(versionMajor, "versionMajor");
            unsignedOctet(versionMinor, "versionMinor");
            serverProperties = immutableTable(serverProperties, "serverProperties");
            Objects.requireNonNull(mechanisms, "mechanisms");
            Objects.requireNonNull(locales, "locales");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CONNECTION_START;
        }
    }

    record ConnectionStartOk(Map<String, Object> clientProperties, String mechanism,
                             byte[] response, String locale) implements AmqpCommand {
        public ConnectionStartOk {
            clientProperties = immutableTable(clientProperties, "clientProperties");
            mechanism = requireShortstr(mechanism, "mechanism");
            response = Objects.requireNonNull(response, "response").clone();
            locale = requireShortstr(locale, "locale");
        }

        @Override
        public byte[] response() {
            return response.clone();
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CONNECTION_START_OK;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof ConnectionStartOk that)) {
                return false;
            }
            return clientProperties.equals(that.clientProperties)
                    && mechanism.equals(that.mechanism)
                    && Arrays.equals(response, that.response)
                    && locale.equals(that.locale);
        }

        @Override
        public int hashCode() {
            int result = clientProperties.hashCode();
            result = 31 * result + mechanism.hashCode();
            result = 31 * result + Arrays.hashCode(response);
            result = 31 * result + locale.hashCode();
            return result;
        }
    }

    record ConnectionTune(int channelMax, long frameMax, int heartbeat) implements AmqpCommand {
        public ConnectionTune {
            unsignedShort(channelMax, "channelMax");
            unsignedInt(frameMax, "frameMax");
            unsignedShort(heartbeat, "heartbeat");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CONNECTION_TUNE;
        }
    }

    record ConnectionTuneOk(int channelMax, long frameMax, int heartbeat) implements AmqpCommand {
        public ConnectionTuneOk {
            unsignedShort(channelMax, "channelMax");
            unsignedInt(frameMax, "frameMax");
            unsignedShort(heartbeat, "heartbeat");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CONNECTION_TUNE_OK;
        }
    }

    record ConnectionOpen(String virtualHost, String capabilities, boolean insist)
            implements AmqpCommand {
        public ConnectionOpen {
            virtualHost = requireShortstr(virtualHost, "virtualHost");
            capabilities = requireShortstr(capabilities, "capabilities");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CONNECTION_OPEN;
        }
    }

    record ConnectionOpenOk(String knownHosts) implements AmqpCommand {
        public ConnectionOpenOk {
            knownHosts = requireShortstr(knownHosts, "knownHosts");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CONNECTION_OPEN_OK;
        }
    }

    record ConnectionClose(int replyCode, String replyText, int classId, int methodId)
            implements AmqpCommand {
        public ConnectionClose {
            unsignedShort(replyCode, "replyCode");
            replyText = requireShortstr(replyText, "replyText");
            unsignedShort(classId, "classId");
            unsignedShort(methodId, "methodId");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CONNECTION_CLOSE;
        }
    }

    record ConnectionCloseOk() implements AmqpCommand {
        @Override
        public AmqpMethod method() {
            return AmqpMethod.CONNECTION_CLOSE_OK;
        }
    }

    record ChannelOpen(int channel, String outOfBand) implements AmqpCommand {
        public ChannelOpen {
            requireChannel(channel);
            outOfBand = requireShortstr(outOfBand, "outOfBand");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CHANNEL_OPEN;
        }
    }

    record ChannelOpenOk(int channel, String channelId) implements AmqpCommand {
        public ChannelOpenOk {
            requireChannel(channel);
            Objects.requireNonNull(channelId, "channelId");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CHANNEL_OPEN_OK;
        }
    }

    record ChannelClose(int channel, int replyCode, String replyText,
                        int classId, int methodId) implements AmqpCommand {
        public ChannelClose {
            requireChannel(channel);
            unsignedShort(replyCode, "replyCode");
            replyText = requireShortstr(replyText, "replyText");
            unsignedShort(classId, "classId");
            unsignedShort(methodId, "methodId");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CHANNEL_CLOSE;
        }
    }

    record ChannelCloseOk(int channel) implements AmqpCommand {
        public ChannelCloseOk {
            requireChannel(channel);
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CHANNEL_CLOSE_OK;
        }
    }

    record QueueDeclare(int channel, int ticket, String queue, boolean passive, boolean durable,
                        boolean exclusive, boolean autoDelete, boolean noWait,
                        Map<String, Object> arguments) implements AmqpCommand {
        public QueueDeclare {
            requireChannel(channel);
            unsignedShort(ticket, "ticket");
            queue = requireShortstr(queue, "queue");
            arguments = immutableTable(arguments, "arguments");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.QUEUE_DECLARE;
        }
    }

    record QueueDeclareOk(int channel, String queue, long messageCount, long consumerCount)
            implements AmqpCommand {
        public QueueDeclareOk {
            requireChannel(channel);
            queue = requireShortstr(queue, "queue");
            messageCount = unsignedInt(messageCount, "messageCount");
            consumerCount = unsignedInt(consumerCount, "consumerCount");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.QUEUE_DECLARE_OK;
        }
    }

    record QueuePurge(int channel, int ticket, String queue, boolean noWait) implements AmqpCommand {
        public QueuePurge {
            requireChannel(channel);
            unsignedShort(ticket, "ticket");
            queue = requireShortstr(queue, "queue");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.QUEUE_PURGE;
        }
    }

    record QueuePurgeOk(int channel, long messageCount) implements AmqpCommand {
        public QueuePurgeOk {
            requireChannel(channel);
            messageCount = unsignedInt(messageCount, "messageCount");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.QUEUE_PURGE_OK;
        }
    }

    record QueueDelete(int channel, int ticket, String queue, boolean ifUnused, boolean ifEmpty,
                       boolean noWait) implements AmqpCommand {
        public QueueDelete {
            requireChannel(channel);
            unsignedShort(ticket, "ticket");
            queue = requireShortstr(queue, "queue");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.QUEUE_DELETE;
        }
    }

    record QueueDeleteOk(int channel, long messageCount) implements AmqpCommand {
        public QueueDeleteOk {
            requireChannel(channel);
            messageCount = unsignedInt(messageCount, "messageCount");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.QUEUE_DELETE_OK;
        }
    }

    record BasicQos(int channel, long prefetchSize, int prefetchCount, boolean global)
            implements AmqpCommand {
        public BasicQos {
            requireChannel(channel);
            prefetchSize = unsignedInt(prefetchSize, "prefetchSize");
            prefetchCount = unsignedShort(prefetchCount, "prefetchCount");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_QOS;
        }
    }

    record BasicQosOk(int channel) implements AmqpCommand {
        public BasicQosOk {
            requireChannel(channel);
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_QOS_OK;
        }
    }

    record BasicConsume(int channel, int ticket, String queue, String consumerTag,
                        boolean noLocal, boolean noAck, boolean exclusive, boolean noWait,
                        Map<String, Object> arguments) implements AmqpCommand {
        public BasicConsume {
            requireChannel(channel);
            unsignedShort(ticket, "ticket");
            queue = requireShortstr(queue, "queue");
            consumerTag = requireShortstr(consumerTag, "consumerTag");
            arguments = immutableTable(arguments, "arguments");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_CONSUME;
        }
    }

    record BasicConsumeOk(int channel, String consumerTag) implements AmqpCommand {
        public BasicConsumeOk {
            requireChannel(channel);
            consumerTag = requireShortstr(consumerTag, "consumerTag");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_CONSUME_OK;
        }
    }

    record BasicCancel(int channel, String consumerTag, boolean noWait) implements AmqpCommand {
        public BasicCancel {
            requireChannel(channel);
            consumerTag = requireShortstr(consumerTag, "consumerTag");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_CANCEL;
        }
    }

    record BasicCancelOk(int channel, String consumerTag) implements AmqpCommand {
        public BasicCancelOk {
            requireChannel(channel);
            consumerTag = requireShortstr(consumerTag, "consumerTag");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_CANCEL_OK;
        }
    }

    record BasicPublish(int channel, int ticket, String exchange, String routingKey,
                        boolean mandatory, boolean immediate) implements AmqpCommand {
        public BasicPublish {
            requireChannel(channel);
            unsignedShort(ticket, "ticket");
            exchange = requireShortstr(exchange, "exchange");
            routingKey = requireShortstr(routingKey, "routingKey");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_PUBLISH;
        }
    }

    record BasicReturn(int channel, int replyCode, String replyText, String exchange,
                       String routingKey) implements AmqpCommand {
        public BasicReturn {
            requireChannel(channel);
            unsignedShort(replyCode, "replyCode");
            replyText = requireShortstr(replyText, "replyText");
            exchange = requireShortstr(exchange, "exchange");
            routingKey = requireShortstr(routingKey, "routingKey");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_RETURN;
        }
    }

    record BasicDeliver(int channel, String consumerTag, long deliveryTag, boolean redelivered,
                        String exchange, String routingKey) implements AmqpCommand {
        public BasicDeliver {
            requireChannel(channel);
            consumerTag = requireShortstr(consumerTag, "consumerTag");
            deliveryTag = unsignedDeliveryTag(deliveryTag, "deliveryTag");
            exchange = requireShortstr(exchange, "exchange");
            routingKey = requireShortstr(routingKey, "routingKey");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_DELIVER;
        }
    }

    record BasicGet(int channel, int ticket, String queue, boolean noAck) implements AmqpCommand {
        public BasicGet {
            requireChannel(channel);
            unsignedShort(ticket, "ticket");
            queue = requireShortstr(queue, "queue");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_GET;
        }
    }

    record BasicGetOk(int channel, long deliveryTag, boolean redelivered, String exchange,
                      String routingKey, long messageCount) implements AmqpCommand {
        public BasicGetOk {
            requireChannel(channel);
            deliveryTag = unsignedDeliveryTag(deliveryTag, "deliveryTag");
            exchange = requireShortstr(exchange, "exchange");
            routingKey = requireShortstr(routingKey, "routingKey");
            messageCount = unsignedInt(messageCount, "messageCount");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_GET_OK;
        }
    }

    record BasicGetEmpty(int channel, String clusterId) implements AmqpCommand {
        public BasicGetEmpty {
            requireChannel(channel);
            clusterId = requireShortstr(clusterId, "clusterId");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_GET_EMPTY;
        }
    }

    record BasicAck(int channel, long deliveryTag, boolean multiple) implements AmqpCommand {
        public BasicAck {
            requireChannel(channel);
            deliveryTag = unsignedDeliveryTag(deliveryTag, "deliveryTag");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_ACK;
        }
    }

    record BasicReject(int channel, long deliveryTag, boolean requeue) implements AmqpCommand {
        public BasicReject {
            requireChannel(channel);
            deliveryTag = unsignedDeliveryTag(deliveryTag, "deliveryTag");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_REJECT;
        }
    }

    record BasicNack(int channel, long deliveryTag, boolean multiple, boolean requeue)
            implements AmqpCommand {
        public BasicNack {
            requireChannel(channel);
            deliveryTag = unsignedDeliveryTag(deliveryTag, "deliveryTag");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.BASIC_NACK;
        }
    }

    /** Enables publisher confirms for this channel; delivery tags are one-based publish ordinals. */
    record ConfirmSelect(int channel, boolean noWait) implements AmqpCommand {
        public ConfirmSelect {
            requireChannel(channel);
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CONFIRM_SELECT;
        }
    }

    record ConfirmSelectOk(int channel) implements AmqpCommand {
        public ConfirmSelectOk {
            requireChannel(channel);
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.CONFIRM_SELECT_OK;
        }
    }

    record ExchangeDeclare(int channel, int ticket, String exchange, String type,
                           boolean passive, boolean durable, boolean autoDelete, boolean internal,
                           boolean noWait, Map<String, Object> arguments) implements AmqpCommand {
        public ExchangeDeclare {
            requireChannel(channel);
            unsignedShort(ticket, "ticket");
            exchange = requireShortstr(exchange, "exchange");
            type = requireShortstr(type, "type");
            arguments = immutableTable(arguments, "arguments");
        }

        @Override
        public AmqpMethod method() {
            return AmqpMethod.EXCHANGE_DECLARE;
        }
    }

    private static int unsignedOctet(int value, String name) {
        if (value < 0 || value > 0xFF) {
            throw new IllegalArgumentException(name + " must fit an unsigned octet, got " + value);
        }
        return value;
    }

    private static int unsignedShort(int value, String name) {
        if (value < 0 || value > 0xFFFF) {
            throw new IllegalArgumentException(name + " must fit an unsigned short, got " + value);
        }
        return value;
    }

    private static long unsignedInt(long value, String name) {
        if (value < 0 || value > 0xFFFF_FFFFL) {
            throw new IllegalArgumentException(name + " must fit an unsigned 32-bit long, got " + value);
        }
        return value;
    }

    private static long unsignedDeliveryTag(long value, String name) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " exceeds local signed 64-bit range: " + value);
        }
        return value;
    }

    private static int requireChannel(int channel) {
        if (channel < 1 || channel > AmqpConstants.MAX_CHANNEL_ID) {
            throw new IllegalArgumentException(
                    "channel methods require a channel in [1, 65535], got " + channel);
        }
        return channel;
    }

    private static String requireShortstr(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.getBytes(StandardCharsets.UTF_8).length > 255) {
            throw new IllegalArgumentException(name + " exceeds the 255-byte shortstr limit");
        }
        return value;
    }

    /**
     * Makes a recursively unmodifiable copy of a table. T02's peer-properties use strings,
     * booleans, signed 32-bit integers, signed 64-bit integers and nested tables.
     */
    private static Map<String, Object> immutableTable(Map<String, ?> source, String name) {
        return immutableTable(source, name, 0);
    }

    private static Map<String, Object> immutableTable(Map<String, ?> source, String name, int depth) {
        if (depth > AmqpConstants.MAX_FIELD_TABLE_NESTING_DEPTH) {
            throw new IllegalArgumentException(name + " field-table nesting depth " + depth
                    + " exceeds local limit " + AmqpConstants.MAX_FIELD_TABLE_NESTING_DEPTH);
        }
        Objects.requireNonNull(source, name);
        Map<String, Object> copy = new LinkedHashMap<>();
        for (Map.Entry<String, ?> entry : source.entrySet()) {
            String key = Objects.requireNonNull(entry.getKey(), name + " key");
            if (key.getBytes(StandardCharsets.UTF_8).length > 255) {
                throw new IllegalArgumentException(name + " key exceeds the 255-byte shortstr limit");
            }
            Object value = entry.getValue();
            if (value instanceof Map<?, ?> nested) {
                @SuppressWarnings("unchecked")
                Map<String, ?> stringKeyed = (Map<String, ?>) nested;
                value = immutableTable(stringKeyed, name + "." + key, depth + 1);
            } else if (value instanceof List<?> list) {
                value = immutableList(list, name + "." + key, depth + 1);
            } else if (value instanceof byte[] bytes) {
                value = new AmqpBytes(bytes);
            } else if (value instanceof AmqpBytes bytes) {
                value = new AmqpBytes(bytes.bytes());
            } else if (value != null && !(value instanceof String || value instanceof Boolean
                    || value instanceof Byte || value instanceof Short
                    || value instanceof Integer || value instanceof Long
                    || value instanceof Float || value instanceof Double
                    || value instanceof BigDecimal)) {
                throw new IllegalArgumentException("Unsupported AMQP table value for " + name + "."
                        + key + ": " + value.getClass().getName());
            }
            copy.put(key, value);
        }
        return Collections.unmodifiableMap(copy);
    }

    private static List<Object> immutableList(List<?> source, String name, int depth) {
        if (depth > AmqpConstants.MAX_FIELD_TABLE_NESTING_DEPTH) {
            throw new IllegalArgumentException(name + " field-table nesting depth " + depth
                    + " exceeds local limit " + AmqpConstants.MAX_FIELD_TABLE_NESTING_DEPTH);
        }
        List<Object> copy = new ArrayList<>(source.size());
        for (Object item : source) {
            if (item instanceof Map<?, ?> nested) {
                @SuppressWarnings("unchecked")
                Map<String, ?> stringKeyed = (Map<String, ?>) nested;
                copy.add(immutableTable(stringKeyed, name, depth + 1));
            } else if (item instanceof List<?> nested) {
                copy.add(immutableList(nested, name, depth + 1));
            } else if (item instanceof byte[] bytes) {
                copy.add(new AmqpBytes(bytes));
            } else if (item instanceof AmqpBytes bytes) {
                copy.add(new AmqpBytes(bytes.bytes()));
            } else if (item == null || item instanceof String || item instanceof Boolean
                    || item instanceof Byte || item instanceof Short
                    || item instanceof Integer || item instanceof Long
                    || item instanceof Float || item instanceof Double
                    || item instanceof BigDecimal) {
                copy.add(item);
            } else {
                throw new IllegalArgumentException("Unsupported AMQP table array value for " + name
                        + ": " + item.getClass().getName());
            }
        }
        return Collections.unmodifiableList(copy);
    }
}
