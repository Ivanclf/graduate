package com.project.mq.server;

import com.project.mq.protocol.AmqpConstants;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.QueueLog;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;

/**
 * Configuration for the local AMQP server. Defaults are the standard AMQP port and the
 * RabbitMQ tune defaults recorded in {@code doc/amqp.md}; every value can be overridden
 * with {@code mq.amqp.*} Spring properties or application arguments. The handshake
 * deadline and connection limit bound resources held by pre-auth connections.
 */
@ConfigurationProperties(prefix = "mq.amqp")
public class AmqpServerProperties {

    private String host = "127.0.0.1";
    private int port = 5672;
    private int channelMax = 2047;
    private int frameMax = AmqpConstants.DEFAULT_FRAME_MAX;
    private int heartbeat = 60;
    private Duration handshakeTimeout = Duration.ofSeconds(10);
    private int maxConnections = 1024;
    private int maxMessageSize = 16 * 1024 * 1024;
    private String username = "guest";
    private String password = "guest";
    private String virtualHost = "/";
    private Path storageDirectory;
    private long storageSegmentBytes = LogConfig.DEFAULT_MAX_SEGMENT_BYTES;
    private long storageIndexIntervalBytes = LogConfig.DEFAULT_INDEX_INTERVAL_BYTES;
    private boolean reuseInboundBody = true;
    private boolean directBodyEncoding;
    private int deliveryBatchCount = 16;

    public boolean isReuseInboundBody() { return reuseInboundBody; }
    public void setReuseInboundBody(boolean value) { reuseInboundBody = value; }
    public boolean isDirectBodyEncoding() { return directBodyEncoding; }
    public void setDirectBodyEncoding(boolean value) { directBodyEncoding = value; }
    public int getDeliveryBatchCount() { return deliveryBatchCount; }
    public void setDeliveryBatchCount(int value) {
        if (value < 1 || value > 16) throw new IllegalArgumentException("deliveryBatchCount must be 1..16");
        deliveryBatchCount = value;
    }

    private int confirmBatchCount = 1;
    private int confirmBatchBytes = 256 * 1024;
    private Duration confirmBatchWait = Duration.ofMillis(2);
    private boolean multipleConfirms;

    private int storageMaxBatchBytes = LogConfig.DEFAULT_MAX_BATCH_BYTES;
    private long memoryHighWatermarkBytes = 64L * 1024 * 1024;
    private long memoryLowWatermarkBytes = 32L * 1024 * 1024;
    private long storageHighWatermarkBytes = 32L * 1024 * 1024;
    private long storageLowWatermarkBytes = 24L * 1024 * 1024;
    private Duration memoryMonitorInterval = Duration.ofSeconds(1);
    private Duration maxReadPause = Duration.ofSeconds(60);
    private Duration pendingContentTimeout = Duration.ofSeconds(60);
    private Duration pendingContentMaxDuration = Duration.ofMinutes(5);

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public int getChannelMax() {
        return channelMax;
    }

    public void setChannelMax(int channelMax) {
        this.channelMax = channelMax;
    }

    public int getFrameMax() {
        return frameMax;
    }

    public void setFrameMax(int frameMax) {
        this.frameMax = frameMax;
    }

    public int getHeartbeat() {
        return heartbeat;
    }

    public void setHeartbeat(int heartbeat) {
        this.heartbeat = heartbeat;
    }

    public Duration getHandshakeTimeout() {
        return handshakeTimeout;
    }

    public void setHandshakeTimeout(Duration handshakeTimeout) {
        this.handshakeTimeout = handshakeTimeout;
    }

    public int getMaxConnections() {
        return maxConnections;
    }

    public void setMaxConnections(int maxConnections) {
        this.maxConnections = maxConnections;
    }

    public int getMaxMessageSize() {
        return maxMessageSize;
    }

    public void setMaxMessageSize(int maxMessageSize) {
        this.maxMessageSize = maxMessageSize;
    }

    public String getUsername() {
        return username;
    }

    public void setUsername(String username) {
        this.username = username;
    }

    public String getPassword() {
        return password;
    }

    public void setPassword(String password) {
        this.password = password;
    }

    public String getVirtualHost() {
        return virtualHost;
    }

    public void setVirtualHost(String virtualHost) {
        this.virtualHost = virtualHost;
    }

    /**
     * T05 prototype log root. Null keeps the broker purely in-memory, including for
     * durable queue declarations; setting a directory appends persistent messages only.
     */
    public Path getStorageDirectory() {
        return storageDirectory;
    }

    public void setStorageDirectory(Path storageDirectory) {
        this.storageDirectory = storageDirectory;
    }

    public long getStorageSegmentBytes() {
        return storageSegmentBytes;
    }

    public void setStorageSegmentBytes(long storageSegmentBytes) {
        this.storageSegmentBytes = storageSegmentBytes;
    }

    public long getStorageIndexIntervalBytes() {
        return storageIndexIntervalBytes;
    }

    public void setStorageIndexIntervalBytes(long storageIndexIntervalBytes) {
        this.storageIndexIntervalBytes = storageIndexIntervalBytes;
    }

    public int getConfirmBatchCount() { return confirmBatchCount; }
    public void setConfirmBatchCount(int count) { confirmBatchCount = count; }
    public int getConfirmBatchBytes() { return confirmBatchBytes; }
    public void setConfirmBatchBytes(int bytes) { confirmBatchBytes = bytes; }
    public Duration getConfirmBatchWait() { return confirmBatchWait; }
    public void setConfirmBatchWait(Duration wait) { confirmBatchWait = wait; }
    public boolean isMultipleConfirms() { return multipleConfirms; }
    public void setMultipleConfirms(boolean multiple) { multipleConfirms = multiple; }

    public int getStorageMaxBatchBytes() {
        return storageMaxBatchBytes;
    }

    public void setStorageMaxBatchBytes(int storageMaxBatchBytes) {
        this.storageMaxBatchBytes = storageMaxBatchBytes;
    }

    /**
     * Accounted message memory (payloads plus a fixed per-message estimate) at which
     * publisher-only connections stop being read. {@link #getMemoryLowWatermarkBytes()}
     * is the lower mark at which they are read again; the gap prevents small settlements
     * from immediately re-crossing the high mark.
     */
    public long getMemoryHighWatermarkBytes() {
        return memoryHighWatermarkBytes;
    }

    public void setMemoryHighWatermarkBytes(long memoryHighWatermarkBytes) {
        this.memoryHighWatermarkBytes = memoryHighWatermarkBytes;
    }

    public long getMemoryLowWatermarkBytes() {
        return memoryLowWatermarkBytes;
    }

    public void setMemoryLowWatermarkBytes(long memoryLowWatermarkBytes) {
        this.memoryLowWatermarkBytes = memoryLowWatermarkBytes;
    }

    /**
     * Retained data-plus-index bytes of durable queue logs at which publisher-only
     * connections stop being read. It is independent of retained in-memory messages:
     * acknowledged data can remain on disk until a whole reclamation boundary is met,
     * and a low disk limit can deliberately protect a host with a larger heap.
     */
    public long getStorageHighWatermarkBytes() {
        return storageHighWatermarkBytes;
    }

    public void setStorageHighWatermarkBytes(long storageHighWatermarkBytes) {
        this.storageHighWatermarkBytes = storageHighWatermarkBytes;
    }

    public long getStorageLowWatermarkBytes() {
        return storageLowWatermarkBytes;
    }

    public void setStorageLowWatermarkBytes(long storageLowWatermarkBytes) {
        this.storageLowWatermarkBytes = storageLowWatermarkBytes;
    }

    /**
     * Period between {@code MQ_MEMORY_SAMPLE} monitor log lines. {@link Duration#ZERO}
     * leaves the on-demand {@code AmqpServer.resourceSnapshot()} available but suppresses
     * periodic logging; a non-zero period must be at least one millisecond.
     */
    public Duration getMemoryMonitorInterval() {
        return memoryMonitorInterval;
    }

    public void setMemoryMonitorInterval(Duration memoryMonitorInterval) {
        this.memoryMonitorInterval = memoryMonitorInterval;
    }

    /**
     * Upper bound on how long one TCP connection may remain read-paused by backpressure.
     * A legitimate slow consumer may hold the producer for a while, but stopped reading
     * also hides peer EOF and inbound heartbeats. Closing the paused transport at this
     * deadline releases its connection slot; the producer reconnects after watermark
     * recovery instead of leaking an indefinitely paused socket.
     */
    public Duration getMaxReadPause() {
        return maxReadPause;
    }

    public void setMaxReadPause(Duration maxReadPause) {
        this.maxReadPause = maxReadPause;
    }

    /**
     * Maximum time between valid content frames for an accepted publish while the
     * connection is not intentionally read-paused. A stalled header or partial body is
     * closed at this deadline so its reserved assembly budget cannot pin all publishers.
     */
    public Duration getPendingContentTimeout() {
        return pendingContentTimeout;
    }

    public void setPendingContentTimeout(Duration pendingContentTimeout) {
        this.pendingContentTimeout = pendingContentTimeout;
    }

    /**
     * Absolute lifetime of one accepted but incomplete content message, measured from
     * basic.publish while server-imposed read pauses are excluded. Unlike the idle
     * timeout this cap cannot be renewed by tiny frames, so slow-drip traffic cannot pin
     * the broker's assembly budget indefinitely. An idle timeout larger than this value
     * is used as the effective overall cap.
     */
    public Duration getPendingContentMaxDuration() {
        return pendingContentMaxDuration;
    }

    public void setPendingContentMaxDuration(Duration pendingContentMaxDuration) {
        this.pendingContentMaxDuration = pendingContentMaxDuration;
    }

    LogConfig logConfig() {
        return new LogConfig(storageSegmentBytes, storageIndexIntervalBytes, storageMaxBatchBytes);
    }

    /** Fail early on values that cannot form a valid tune proposal or listen address. */
    void validate() {
        if (confirmBatchCount < 1 || confirmBatchCount > 4096 || confirmBatchBytes <= 0
                || confirmBatchWait == null || confirmBatchWait.isNegative() || confirmBatchWait.isZero()
                || confirmBatchWait.compareTo(Duration.ofSeconds(1)) > 0) {
            throw new IllegalArgumentException("mq.amqp confirm batch requires count 1..4096, positive bytes and wait in (0, 1s]");
        }
        Objects.requireNonNull(host, "host");
        if (host.isBlank()) {
            throw new IllegalArgumentException("mq.amqp.host must not be blank");
        }
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException("mq.amqp.port must be in [0, 65535], got " + port);
        }
        if (channelMax < 1 || channelMax > 65_535) {
            throw new IllegalArgumentException("mq.amqp.channel-max must be in [1, 65535], got " + channelMax);
        }
        if (frameMax < AmqpConstants.FRAME_MIN_SIZE) {
            throw new IllegalArgumentException("mq.amqp.frame-max must be at least frame-min-size "
                    + AmqpConstants.FRAME_MIN_SIZE + ", got " + frameMax);
        }
        if (heartbeat < 0 || heartbeat > 65_535) {
            throw new IllegalArgumentException("mq.amqp.heartbeat must be in [0, 65535], got " + heartbeat);
        }
        Objects.requireNonNull(handshakeTimeout, "handshakeTimeout");
        if (handshakeTimeout.isZero() || handshakeTimeout.isNegative()) {
            throw new IllegalArgumentException(
                    "mq.amqp.handshake-timeout must be positive, got " + handshakeTimeout);
        }
        try {
            handshakeTimeout.toNanos();
        } catch (ArithmeticException tooLarge) {
            throw new IllegalArgumentException(
                    "mq.amqp.handshake-timeout is too large to schedule: " + handshakeTimeout, tooLarge);
        }
        if (maxConnections < 1) {
            throw new IllegalArgumentException(
                    "mq.amqp.max-connections must be at least 1, got " + maxConnections);
        }
        if (maxMessageSize < 1) {
            throw new IllegalArgumentException(
                    "mq.amqp.max-message-size must be positive, got " + maxMessageSize);
        }
        Objects.requireNonNull(username, "username");
        Objects.requireNonNull(password, "password");
        if (username.isBlank()) {
            throw new IllegalArgumentException("mq.amqp.username must not be blank");
        }
        if (username.getBytes(StandardCharsets.UTF_8).length > 255
                || password.getBytes(StandardCharsets.UTF_8).length > 255) {
            throw new IllegalArgumentException("PLAIN credentials cannot exceed 255 UTF-8 bytes each");
        }
        Objects.requireNonNull(virtualHost, "virtualHost");
        if (virtualHost.isEmpty()) {
            throw new IllegalArgumentException("mq.amqp.virtual-host must not be empty");
        }
        if (virtualHost.getBytes(StandardCharsets.UTF_8).length > 255) {
            throw new IllegalArgumentException("mq.amqp.virtual-host exceeds the 255-byte shortstr limit");
        }
        if (memoryHighWatermarkBytes < 1) {
            throw new IllegalArgumentException(
                    "mq.amqp.memory-high-watermark-bytes must be positive, got " + memoryHighWatermarkBytes);
        }
        if (memoryLowWatermarkBytes < 0 || memoryLowWatermarkBytes >= memoryHighWatermarkBytes) {
            throw new IllegalArgumentException("mq.amqp.memory-low-watermark-bytes must be in [0, "
                    + memoryHighWatermarkBytes + "), got " + memoryLowWatermarkBytes);
        }
        if (storageHighWatermarkBytes < 1) {
            throw new IllegalArgumentException(
                    "mq.amqp.storage-high-watermark-bytes must be positive, got " + storageHighWatermarkBytes);
        }
        if (storageLowWatermarkBytes < 0 || storageLowWatermarkBytes >= storageHighWatermarkBytes) {
            throw new IllegalArgumentException("mq.amqp.storage-low-watermark-bytes must be in [0, "
                    + storageHighWatermarkBytes + "), got " + storageLowWatermarkBytes);
        }
        Objects.requireNonNull(memoryMonitorInterval, "memoryMonitorInterval");
        if (memoryMonitorInterval.isNegative()
                || (!memoryMonitorInterval.isZero() && memoryMonitorInterval.compareTo(Duration.ofMillis(1)) < 0)) {
            throw new IllegalArgumentException("mq.amqp.memory-monitor-interval must be zero or at least 1ms, got "
                    + memoryMonitorInterval);
        }
        try {
            memoryMonitorInterval.toNanos();
        } catch (ArithmeticException tooLarge) {
            throw new IllegalArgumentException(
                    "mq.amqp.memory-monitor-interval is too large: " + memoryMonitorInterval, tooLarge);
        }
        Objects.requireNonNull(maxReadPause, "maxReadPause");
        if (maxReadPause.isZero() || maxReadPause.isNegative()) {
            throw new IllegalArgumentException("mq.amqp.max-read-pause must be positive, got " + maxReadPause);
        }
        try {
            maxReadPause.toNanos();
        } catch (ArithmeticException tooLarge) {
            throw new IllegalArgumentException("mq.amqp.max-read-pause is too large: " + maxReadPause, tooLarge);
        }
        Objects.requireNonNull(pendingContentTimeout, "pendingContentTimeout");
        if (pendingContentTimeout.isZero() || pendingContentTimeout.isNegative()) {
            throw new IllegalArgumentException("mq.amqp.pending-content-timeout must be positive, got "
                    + pendingContentTimeout);
        }
        try {
            pendingContentTimeout.toNanos();
        } catch (ArithmeticException tooLarge) {
            throw new IllegalArgumentException("mq.amqp.pending-content-timeout is too large: "
                    + pendingContentTimeout, tooLarge);
        }
        Objects.requireNonNull(pendingContentMaxDuration, "pendingContentMaxDuration");
        if (pendingContentMaxDuration.isZero() || pendingContentMaxDuration.isNegative()) {
            throw new IllegalArgumentException("mq.amqp.pending-content-max-duration must be positive, got "
                    + pendingContentMaxDuration);
        }
        try {
            pendingContentMaxDuration.toNanos();
        } catch (ArithmeticException tooLarge) {
            throw new IllegalArgumentException("mq.amqp.pending-content-max-duration is too large: "
                    + pendingContentMaxDuration, tooLarge);
        }
        LogConfig config = logConfig();
        if (storageDirectory != null) {
            long captureBudget = (long) config.maxBatchBytes() - QueueLog.BATCH_HEADER_BYTES;
            long minimum = AmqpBroker.requiredCapturedFrameBudget(maxMessageSize, frameMax);
            if (captureBudget < minimum) {
                throw new IllegalArgumentException("mq.amqp.storage-max-batch-bytes "
                        + config.maxBatchBytes() + " cannot fit a maximum-size message ("
                        + maxMessageSize + " body bytes) with its content HEADER/BODY frame capture; "
                        + "increase mq.amqp.storage-max-batch-bytes to at least " + (minimum
                        + QueueLog.BATCH_HEADER_BYTES));
            }
        }
    }
}
