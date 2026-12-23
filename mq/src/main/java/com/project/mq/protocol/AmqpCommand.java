package com.project.mq.protocol;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Typed AMQP 0-9-1 commands needed for T02 connection handshake and channel control.
 *
 * <p>This is deliberately a small, strongly typed subset rather than a general-purpose
 * method argument map. Later tasks can add their own method records next to these.
 * Connection-class commands always use channel 0; channel-class commands carry their
 * positive logical channel number.</p>
 */
public sealed interface AmqpCommand {

    AmqpMethod method();

    int channel();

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

        @Override
        public int channel() {
            return 0;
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
        public int channel() {
            return 0;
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

        @Override
        public int channel() {
            return 0;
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

        @Override
        public int channel() {
            return 0;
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

        @Override
        public int channel() {
            return 0;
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

        @Override
        public int channel() {
            return 0;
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

        @Override
        public int channel() {
            return 0;
        }
    }

    record ConnectionCloseOk() implements AmqpCommand {
        @Override
        public AmqpMethod method() {
            return AmqpMethod.CONNECTION_CLOSE_OK;
        }

        @Override
        public int channel() {
            return 0;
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
            Object value = Objects.requireNonNull(entry.getValue(), name + "." + key);
            if (value instanceof Map<?, ?> nested) {
                @SuppressWarnings("unchecked")
                Map<String, ?> stringKeyed = (Map<String, ?>) nested;
                value = immutableTable(stringKeyed, name + "." + key, depth + 1);
            } else if (!(value instanceof String || value instanceof Boolean
                    || value instanceof Integer || value instanceof Long)) {
                throw new IllegalArgumentException("Unsupported AMQP table value for " + name + "."
                        + key + ": " + value.getClass().getName());
            }
            copy.put(key, value);
        }
        return Collections.unmodifiableMap(copy);
    }
}
