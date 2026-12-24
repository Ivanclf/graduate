package com.project.mq.server;

import com.project.mq.protocol.AmqpChannelException;
import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicAck;
import com.project.mq.protocol.AmqpCommand.BasicCancel;
import com.project.mq.protocol.AmqpCommand.BasicCancelOk;
import com.project.mq.protocol.AmqpCommand.BasicConsume;
import com.project.mq.protocol.AmqpCommand.BasicConsumeOk;
import com.project.mq.protocol.AmqpCommand.BasicDeliver;
import com.project.mq.protocol.AmqpCommand.BasicGet;
import com.project.mq.protocol.AmqpCommand.BasicGetEmpty;
import com.project.mq.protocol.AmqpCommand.BasicGetOk;
import com.project.mq.protocol.AmqpCommand.BasicNack;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.BasicQos;
import com.project.mq.protocol.AmqpCommand.BasicQosOk;
import com.project.mq.protocol.AmqpCommand.BasicReject;
import com.project.mq.protocol.AmqpCommand.BasicReturn;
import com.project.mq.protocol.AmqpCommand.ConfirmSelect;
import com.project.mq.protocol.AmqpCommand.ConfirmSelectOk;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.QueueDelete;
import com.project.mq.protocol.AmqpCommand.QueuePurge;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpMethod;
import com.project.mq.protocol.AmqpProtocolException;
import com.project.mq.protocol.FrameProtocolException;
import com.project.mq.storage.LogStore;
import com.project.mq.storage.MessageContent;
import com.project.mq.storage.QueueDefinition;
import com.project.mq.storage.QueueLog;
import com.project.mq.storage.StoredMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Server-wide in-memory queues and per-channel delivery state for T03.
 *
 * <p>All mutation happens under this monitor. Netty callbacks that mutate the broker are
 * serialized by the single worker event loop as well, while the monitor also makes direct
 * unit calls and broker-originated {@code basic.deliver} frames safe with respect to
 * acks arriving on another event-loop thread. Messages are removed from a queue only when
 * delivered or consumed by {@code basic.get}; manual-ack deliveries remain in the
 * channel's unacked table until acked, rejected or re-queued.</p>
 *
 * <p>T05 adds the durable-queue write prototype: when a {@link LogStore} is configured, a
 * durable queue with a persistent message (delivery-mode 2) appends the original content
 * HEADER and BODY frames before the message becomes ready in memory. With storage enabled,
 * persistent inbound content is captured (its destination can change until completion)
 * under a connection-scoped budget covering frame bytes and object overhead. T07 associates
 * each logged message with its queue-local sequence and forwards terminal consumer
 * settlements, no-ack deliveries and purge removals to the queue log's out-of-band
 * acknowledgement checkpoint, which may reclaim fully acknowledged prefix segments.
 * Queue metadata and recovered ready/unacked delivery (including redelivered) remain T08.</p>
 */
final class AmqpBroker {

    private static final Logger LOG = LoggerFactory.getLogger(AmqpBroker.class);
    static final String NO_ROUTE_TEXT = "NO-ROUTE - no queue matches the routing key";
    private static final byte[] EMPTY_BODY = new byte[0];
    private static final int BODY_BLOCK_SIZE = 8 * 1024;
    private static final long BODY_BLOCK_OVERHEAD_BYTES = 64;
    private static final long CAPTURED_FRAME_OVERHEAD_BYTES = 64;
    /**
     * Fixed per-message accounting estimate counted once per retained message. It is a
     * watermark policy input, not a Java object-graph measurement: decoded String
     * references and container entries may make the actual heap footprint larger.
     */
    static final long MESSAGE_ACCOUNTING_OVERHEAD_BYTES = 128;

    private final long maxMessageBytes;
    private final long maxPendingBodyBytesPerConnection;
    private final long maxPendingHeaderBytesPerConnection;
    private final long maxPendingCapturedBytesPerConnection;
    private final long memoryHighWatermarkBytes;
    private final long memoryLowWatermarkBytes;
    private final long storageHighWatermarkBytes;
    private final long storageLowWatermarkBytes;
    private final LogStore logStore;
    private final Map<String, QueueState> queues = new LinkedHashMap<>();
    private final Set<ChannelSession> channels = new LinkedHashSet<>();
    private final Map<Long, PendingBudget> pendingByConnection = new HashMap<>();
    private final Set<String> pendingStorageDeletes = new LinkedHashSet<>();
    private final Set<Long> pausedConnections = new LinkedHashSet<>();
    private long retainedBytes;
    private long retainedMessages;
    private long deliveryOutstandingBytes;
    private long peakRetainedBytes;
    private long peakDeliveryOutstandingBytes;
    private long peakStorageBytes;
    private long pressureEntries;
    private long pressureExits;
    private boolean memoryPressure;
    private boolean storagePressure;
    private boolean backpressured;
    private boolean pumping;
    private final Set<QueueState> deferredPumps = new LinkedHashSet<>();

    AmqpBroker(AmqpServerProperties properties) {
        this(properties, null);
    }

    AmqpBroker(AmqpServerProperties properties, LogStore logStore) {
        this.maxMessageBytes = properties.getMaxMessageSize();
        // Reserve boundaries, not just user bytes: block object overhead belongs to the
        // body reservation, and retained raw HEADER payloads have their own allowance.
        this.maxPendingBodyBytesPerConnection = 2 * reservedBodyBytes(maxMessageBytes);
        this.maxPendingHeaderBytesPerConnection =
                2 * ((long) properties.getFrameMax() - AmqpConstants.FRAME_OVERHEAD);
        this.logStore = logStore;
        this.maxPendingCapturedBytesPerConnection = logStore == null ? 0
                : (long) logStore.config().maxBatchBytes() - QueueLog.BATCH_HEADER_BYTES;
        this.memoryHighWatermarkBytes = properties.getMemoryHighWatermarkBytes();
        this.memoryLowWatermarkBytes = properties.getMemoryLowWatermarkBytes();
        this.storageHighWatermarkBytes = properties.getStorageHighWatermarkBytes();
        this.storageLowWatermarkBytes = properties.getStorageLowWatermarkBytes();
        recoverDurableQueues();
        refreshPressure();
    }

    /**
     * The single accounting gate for a newly retained logical message. Redelivery wraps
     * the same payload in a new {@link Message} object but keeps the original accounting.
     */
    private void retain(QueueState queue, Message message) {
        queue.retainedBytes = Math.addExact(queue.retainedBytes, message.accountedBytes);
        retainedBytes = Math.addExact(retainedBytes, message.accountedBytes);
        retainedMessages = Math.addExact(retainedMessages, 1);
        if (retainedBytes > peakRetainedBytes) {
            peakRetainedBytes = retainedBytes;
        }
    }

    private void release(QueueState queue, Message message) {
        if (queue.retainedBytes < message.accountedBytes || retainedBytes < message.accountedBytes
                || retainedMessages < 1) {
            throw new IllegalStateException("retained-memory accounting underflow for queue " + queue.name);
        }
        queue.retainedBytes -= message.accountedBytes;
        retainedBytes -= message.accountedBytes;
        retainedMessages--;
    }

    /**
     * Reserves a consumer-scoped in-flight delivery window (a channel-scoped window for a
     * direct {@code basic.get}, which has no Consumer object). Manual-ack deliveries hold
     * their bytes until settlement; noAck deliveries hold them until every outbound frame
     * write succeeds. The first delivery is always admitted so one legal message larger
     * than the window cannot starve forever; all subsequent ones must fit the remainder.
     * Each consumer has its own window so a slow consumer cannot spend an unrelated
     * consumer's credit and starve it.
     */
    private void reserveDelivery(ChannelSession session, Consumer consumer, Message message) {
        long amount = message.accountedBytes;
        session.outstandingDeliveryBytes = Math.addExact(session.outstandingDeliveryBytes, amount);
        deliveryOutstandingBytes = Math.addExact(deliveryOutstandingBytes, amount);
        if (consumer != null) {
            consumer.outstandingDeliveryBytes = Math.addExact(consumer.outstandingDeliveryBytes, amount);
        }
        if (deliveryOutstandingBytes > peakDeliveryOutstandingBytes) {
            peakDeliveryOutstandingBytes = deliveryOutstandingBytes;
        }
    }

    private void unreserveDelivery(ChannelSession session, Consumer consumer, Message message) {
        long amount = message.accountedBytes;
        if (session.outstandingDeliveryBytes < amount || deliveryOutstandingBytes < amount) {
            throw new IllegalStateException("delivery-window accounting underflow for channel "
                    + session.channel);
        }
        if (consumer != null && consumer.outstandingDeliveryBytes < amount) {
            throw new IllegalStateException("delivery-window consumer accounting underflow for channel "
                    + session.channel);
        }
        session.outstandingDeliveryBytes -= amount;
        deliveryOutstandingBytes -= amount;
        if (consumer != null) {
            consumer.outstandingDeliveryBytes -= amount;
        }
    }

    private boolean canReserveDeliveryBytes(ChannelSession session, Consumer consumer, Message message) {
        long reserved = consumer == null
                ? session.outstandingDeliveryBytes : consumer.outstandingDeliveryBytes;
        return reserved == 0 || message.accountedBytes <= memoryHighWatermarkBytes - reserved;
    }

    private long currentStorageBytes() {
        if (logStore == null) {
            return 0;
        }
        long bytes = logStore.retainedLogBytes();
        if (bytes > peakStorageBytes) {
            peakStorageBytes = bytes;
        }
        return bytes;
    }

    /**
     * Re-evaluates both independent hysteretic watermarks after any operation that can
     * allocate or release message/log bytes, then applies per-connection read state.
     */
    private void refreshPressure() {
        long storageBytes = currentStorageBytes();
        boolean wasBackpressured = backpressured;
        // Each resource owns its own sticky hysteresis bit. A quantity sitting in the
        // low/high dead band is not a reason to wait for another resource that never hit
        // its high mark (for example durable bytes retained beside a non-durable backlog).
        if (retainedBytes >= memoryHighWatermarkBytes) {
            memoryPressure = true;
        } else if (memoryPressure && retainedBytes <= memoryLowWatermarkBytes) {
            memoryPressure = false;
        }
        if (logStore != null) {
            if (storageBytes >= storageHighWatermarkBytes) {
                storagePressure = true;
            } else if (storagePressure && storageBytes <= storageLowWatermarkBytes) {
                storagePressure = false;
            }
        } else {
            storagePressure = false;
        }
        backpressured = memoryPressure || storagePressure;
        if (!wasBackpressured && backpressured) {
            pressureEntries++;
            LOG.warn("MQ_BACKPRESSURE_ENGAGED retained_bytes={} memory_high={} storage_bytes={} "
                            + "storage_high={} reasons={}", retainedBytes, memoryHighWatermarkBytes,
                    storageBytes, storageHighWatermarkBytes,
                    memoryPressure && storagePressure ? "memory+storage"
                            : memoryPressure ? "memory" : "storage");
        } else if (wasBackpressured && !backpressured) {
            backpressured = false;
            pressureExits++;
            LOG.info("MQ_BACKPRESSURE_RELEASED retained_bytes={} memory_low={} storage_bytes={} "
                            + "storage_low={}", retainedBytes, memoryLowWatermarkBytes,
                    storageBytes, storageLowWatermarkBytes);
        }
        refreshFlowControl();
    }

    /**
     * Only publisher-only connections are safe to stop reading: a connection with an
     * active consumer or manual unacked deliveries needs inbound consumer/ack progress.
     * Channel publication is marked at basic.publish start and consumers at basic.consume;
     * both facts are tracked across all channels of the one TCP connection.
     */
    private void refreshFlowControl() {
        if (!backpressured) {
            resumeAllConnections();
            return;
        }
        Map<Long, boolean[]> flagsByConnection = new LinkedHashMap<>();
        for (ChannelSession session : channels) {
            if (session.released || session.closing) {
                continue;
            }
            boolean[] flags = flagsByConnection.computeIfAbsent(session.connectionId, ignored -> new boolean[2]);
            if (session.published) {
                flags[0] = true;
            }
            if (!session.consumers.isEmpty() || !session.unacked.isEmpty()) {
                flags[1] = true;
            }
        }
        for (Long connectionId : new ArrayList<>(pausedConnections)) {
            boolean[] flags = flagsByConnection.get(connectionId);
            if (flags == null || !flags[0] || flags[1]) {
                setConnectionReadsPaused(connectionId, false);
                pausedConnections.remove(connectionId);
            }
        }
        for (Map.Entry<Long, boolean[]> entry : flagsByConnection.entrySet()) {
            boolean[] flags = entry.getValue();
            if (flags[0] && !flags[1] && !pausedConnections.contains(entry.getKey())) {
                setConnectionReadsPaused(entry.getKey(), true);
                pausedConnections.add(entry.getKey());
            }
        }
    }

    private void resumeAllConnections() {
        if (pausedConnections.isEmpty()) {
            return;
        }
        for (Long connectionId : new ArrayList<>(pausedConnections)) {
            setConnectionReadsPaused(connectionId, false);
        }
        pausedConnections.clear();
    }

    private void setConnectionReadsPaused(long connectionId, boolean paused) {
        for (ChannelSession session : channels) {
            if (session.connectionId == connectionId) {
                session.sink.setReadsPaused(paused);
            }
        }
    }

    /**
     * A connection in this state must keep reading inbound frames: an active consumer
     * needs to receive deliveries (and may cancel), and a manual-ack delivery needs its
     * basic.ack/nack/reject. Manual {@code basic.get} unacked entries have no Consumer
     * reference, and unacked entries remain after a consumer is cancelled; both cases
     * still require inbound progress. Pausing such a connection would permanently block
     * the very settlement that releases pressure.
     */
    private boolean connectionNeedsInboundProgress(long connectionId) {
        for (ChannelSession session : channels) {
            if (session.connectionId == connectionId && !session.closing && !session.released
                    && (!session.consumers.isEmpty() || !session.unacked.isEmpty())) {
                return true;
            }
        }
        return false;
    }

    /** Public monitor view; all fields are a consistent snapshot under the broker monitor. */
    synchronized BrokerResourceSnapshot resourceSnapshot() {
        long storageBytes = currentStorageBytes();
        java.lang.management.MemoryUsage heap = BrokerResourceSnapshot.heap();
        return new BrokerResourceSnapshot(retainedBytes, retainedMessages, deliveryOutstandingBytes,
                storageBytes, memoryHighWatermarkBytes, memoryLowWatermarkBytes,
                storageHighWatermarkBytes, storageLowWatermarkBytes, peakRetainedBytes,
                peakDeliveryOutstandingBytes, peakStorageBytes, pressureEntries, pressureExits,
                backpressured, pausedConnections.size(), heap.getUsed(), heap.getCommitted(),
                heap.getMax());
    }

    /**
     * Rebuilds ordinary durable queues before the server starts accepting sockets. Every
     * retained, non-acknowledged sequence becomes ready; the accepted delivery bit side-car
     * decides whether it must be presented as redelivered. No consumer or channel survives
     * a crash, so recovery never recreates an unacked delivery table.
     *
     * <p>Durable exclusive/auto-delete declarations are connection-scoped lifetimes and
     * are deliberately not resurrected after their owner vanished. Their old generation is
     * deleted through the same tombstone protocol as an explicit delete.</p>
     */
    private void recoverDurableQueues() {
        if (logStore == null) {
            return;
        }
        List<QueueDefinition> definitions;
        try {
            definitions = logStore.durableQueueDefinitions();
        } catch (IOException failure) {
            throw new IllegalStateException("cannot read durable queue metadata", failure);
        }
        for (QueueDefinition definition : definitions) {
            boolean discard = definition.exclusive();
            if (!discard && definition.autoDelete()) {
                try {
                    discard = logStore.durableQueueHadConsumer(definition.name());
                } catch (IOException failure) {
                    throw new IllegalStateException("cannot read durable queue lifecycle state '"
                            + definition.name() + "'", failure);
                }
            }
            if (discard) {
                try {
                    logStore.deleteQueue(definition.name());
                } catch (IOException failure) {
                    throw new IllegalStateException("cannot discard connection-scoped durable queue '"
                            + definition.name() + "'", failure);
                }
                continue;
            }
            QueueState recovered;
            QueueLog log;
            try {
                log = logStore.openQueue(definition.name());
                QueueState queue = new QueueState(definition.name(), true, false, definition.autoDelete(),
                        definition.arguments(), -1, log);
                for (long sequence = log.reclaimedThrough(); sequence < log.nextSequence(); sequence++) {
                    if (log.isAcknowledged(sequence)) {
                        continue;
                    }
                    long retained = sequence;
                    StoredMessage stored = log.read(retained).orElseThrow(() ->
                            new IOException("retained unacknowledged sequence " + retained
                                    + " is missing from durable queue '" + definition.name() + "'"));
                    MessageContent content = stored.content();
                    Message message = new Message("", definition.name(),
                            content.headerFrame().payload(), content.body(),
                            log.wasDeliveryAttempted(sequence), sequence);
                    queue.ready.addLast(message);
                    retain(queue, message);
                }
                recovered = queue;
            } catch (IOException failure) {
                throw new IllegalStateException("cannot recover durable queue '"
                        + definition.name() + "'", failure);
            }
            queues.put(definition.name(), recovered);
        }
    }

    /**
     * Budget needed to retain a maximum-sized message when legal frame-max negotiation uses
     * the smallest allowed payload (8192 - 8 bytes) for every BODY frame. Smaller frames
     * consume more budget and may be rejected with a bounded RESOURCE-ERROR by policy.
     */
    static long requiredCapturedFrameBudget(long maxMessageSize, int frameMax) {
        long smallestFramePayload = AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
        long bodyFrames = maxMessageSize == 0 ? 0
                : (maxMessageSize + smallestFramePayload - 1) / smallestFramePayload;
        return frameMax + CAPTURED_FRAME_OVERHEAD_BYTES + maxMessageSize
                + bodyFrames * (AmqpConstants.FRAME_OVERHEAD + CAPTURED_FRAME_OVERHEAD_BYTES);
    }

    /** Outbound operations for one logical channel. */
    interface Sink {
        void send(AmqpCommand command);

        void sendContent(byte[] headerPayload, byte[] body);

        boolean isActive();

        int maxFrameSize();

        /** Default test/direct sinks complete synchronously; the real channel overrides this. */
        default WriteFence sendTracked(AmqpCommand command) {
            send(command);
            return WriteFence.completed();
        }

        default WriteFence sendContentTracked(byte[] headerPayload, byte[] body) {
            sendContent(headerPayload, body);
            return WriteFence.completed();
        }

        /** Close the owning transport after an outbound delivery failure. */
        default void fail(Throwable cause) {
        }

        /**
         * Stop/resume reading complete frames from this channel's TCP connection. The
         * production sink changes Netty auto-read; direct tests can observe the calls.
         */
        default void setReadsPaused(boolean paused) {
        }
    }

    @FunctionalInterface
    interface WriteFence {
        void onComplete(Runnable success, java.util.function.Consumer<Throwable> failure);

        static WriteFence completed() {
            return (success, failure) -> success.run();
        }
    }

    record Declaration(String queue, long messageCount, long consumerCount) {
    }

    /**
     * Per-logical-channel delivery state. Kept alive while a server-initiated
     * channel.close waits for close-ok, then removed by {@link #forgetChannel}.
     */
    static final class ChannelSession {
        private final long connectionId;
        private final int channel;
        private final Sink sink;
        private final Map<String, Consumer> consumers = new LinkedHashMap<>();
        private final LinkedHashMap<Long, Unacked> unacked = new LinkedHashMap<>();
        /** noAck deliveries whose complete outbound write has not completed yet. */
        private final Map<Long, PendingNoAck> pendingNoAcks = new LinkedHashMap<>();
        private long nextDeliveryTag = 1;
        private int defaultConsumerPrefetch;
        private int globalPrefetch;
        private int globalOutstanding;
        /** Most recent consumer queue served by the channel-wide window. */
        private QueueState lastGlobalDeliveryQueue;
        /** Most recently declared queue for AMQP's empty-queue-name shorthand. */
        private String lastDeclaredQueue;
        private boolean closing;
        private boolean released;
        private PendingPublish pending;
        private boolean publisherConfirms;
        private long nextPublishSequence = 1;
        private long outstandingDeliveryBytes;
        private boolean published;

        private ChannelSession(long connectionId, int channel, Sink sink) {
            this.connectionId = connectionId;
            this.channel = channel;
            this.sink = sink;
        }

        int number() {
            return channel;
        }

        boolean isClosing() {
            return closing;
        }

        boolean isAwaitingContent() {
            return pending != null;
        }

        boolean hasContentHeader() {
            return pending != null && pending.header != null;
        }
    }

    private static final class QueueState {
        private final String name;
        private final boolean durable;
        private final boolean exclusive;
        private final boolean autoDelete;
        private final Map<String, Object> arguments;
        private final long ownerConnectionId;
        private final QueueLog log;
        private final Deque<Message> ready = new ArrayDeque<>();
        private final List<Consumer> consumers = new ArrayList<>();
        private int nextConsumer;
        private boolean hadConsumer;
        private boolean deleted;
        /** Message bytes plus fixed overhead retained by this queue in all delivery states. */
        private long retainedBytes;

        private QueueState(String name, boolean durable, boolean exclusive, boolean autoDelete,
                           Map<String, Object> arguments, long ownerConnectionId, QueueLog log) {
            this.name = name;
            this.durable = durable;
            this.exclusive = exclusive;
            this.autoDelete = autoDelete;
            this.arguments = arguments;
            this.ownerConnectionId = ownerConnectionId;
            this.log = log;
        }
    }

    private static final class Consumer {
        private final ChannelSession channel;
        private final QueueState queue;
        private final String tag;
        private final boolean noAck;
        private final boolean exclusive;
        private final int prefetchLimit;
        private int outstanding;
        /** Accounted bytes in unacked or pending-noAck deliveries for this consumer. */
        private long outstandingDeliveryBytes;

        private Consumer(ChannelSession channel, QueueState queue, String tag, boolean noAck,
                         boolean exclusive, int prefetchLimit) {
            this.channel = channel;
            this.queue = queue;
            this.tag = tag;
            this.noAck = noAck;
            this.exclusive = exclusive;
            this.prefetchLimit = prefetchLimit;
        }
    }

    private static final class Unacked {
        private final long tag;
        private final Consumer consumer;
        private final QueueState queue;
        private final Message message;

        private Unacked(long tag, Consumer consumer, QueueState queue, Message message) {
            this.tag = tag;
            this.consumer = consumer;
            this.queue = queue;
            this.message = message;
        }
    }

    private static final class PendingNoAck {
        private final long tag;
        private final Consumer consumer;
        private final QueueState queue;
        private final Message message;

        private PendingNoAck(long tag, Consumer consumer, QueueState queue, Message message) {
            this.tag = tag;
            this.consumer = consumer;
            this.queue = queue;
            this.message = message;
        }
    }

    private static final class PendingPublish {
        private final BasicPublish command;
        private final long confirmSequence;
        private AmqpContentHeader header;
        private final List<byte[]> bodyBlocks = new ArrayList<>();
        private int lastBlockUsed;
        private long allocatedBodyCapacity;
        private long receivedBytes;
        private long reservedBodyBytes;
        private long reservedHeaderBytes;
        private long reservedCapturedBytes;
        private boolean captureContent;
        private final List<AmqpFrame> contentFrames = new ArrayList<>();

        private PendingPublish(BasicPublish command, long confirmSequence) {
            this.command = command;
            this.confirmSequence = confirmSequence;
        }

        /** Copies arriving bytes into bounded blocks so one-byte frames retain no one-byte arrays. */
        private void appendBody(byte[] payload) {
            int source = 0;
            while (source < payload.length) {
                byte[] block = bodyBlocks.isEmpty() ? null : bodyBlocks.get(bodyBlocks.size() - 1);
                if (block == null || lastBlockUsed == block.length) {
                    int capacity = (int) Math.min(BODY_BLOCK_SIZE,
                            header.bodySize() - allocatedBodyCapacity);
                    block = new byte[capacity];
                    bodyBlocks.add(block);
                    allocatedBodyCapacity += capacity;
                    lastBlockUsed = 0;
                }
                int count = Math.min(payload.length - source, block.length - lastBlockUsed);
                System.arraycopy(payload, source, block, lastBlockUsed, count);
                lastBlockUsed += count;
                source += count;
            }
            receivedBytes += payload.length;
        }

        private byte[] completedBody() {
            if (receivedBytes == 0) {
                return EMPTY_BODY;
            }
            if (bodyBlocks.size() == 1 && bodyBlocks.get(0).length == (int) receivedBytes) {
                return bodyBlocks.get(0);
            }
            byte[] body = new byte[(int) receivedBytes];
            int offset = 0;
            for (byte[] block : bodyBlocks) {
                System.arraycopy(block, 0, body, offset, block.length);
                offset += block.length;
            }
            return body;
        }
    }

    private static final class PendingBudget {
        private long bodyBytes;
        private long headerBytes;
        private long capturedBytes;
    }

    private static final class Message {
        private final String exchange;
        private final String routingKey;
        private final byte[] header;
        private final byte[] body;
        private final boolean redelivered;
        private final long accountedBytes;
        /** Queue-local persisted sequence, or -1 for a message that was never logged. */
        private final long logSequence;

        private Message(String exchange, String routingKey, byte[] header, byte[] body,
                        boolean redelivered, long logSequence) {
            this.exchange = exchange;
            this.routingKey = routingKey;
            this.header = header;
            this.body = body;
            this.redelivered = redelivered;
            this.accountedBytes = Math.addExact(MESSAGE_ACCOUNTING_OVERHEAD_BYTES,
                    (long) header.length + body.length);
            this.logSequence = logSequence;
        }

        private Message redelivered() {
            return new Message(exchange, routingKey, header, body, true, logSequence);
        }
    }

    synchronized ChannelSession openChannel(long connectionId, int channel, Sink sink) {
        ChannelSession session = new ChannelSession(connectionId, channel, Objects.requireNonNull(sink));
        channels.add(session);
        return session;
    }

    synchronized void forgetChannel(ChannelSession session) {
        channels.remove(session);
        refreshFlowControl();
    }

    /** Release consumers, pending content and unacked deliveries before sending channel.close. */
    synchronized void releaseChannel(ChannelSession session) {
        releaseChannel(session, true);
    }

    private void releaseChannel(ChannelSession session, boolean pumpAfterRelease) {
        if (session.released) {
            return;
        }
        session.closing = true;
        session.released = true;
        releasePendingReservation(session, session.pending);
        session.pending = null;
        Set<QueueState> affected = new LinkedHashSet<>();

        for (Consumer consumer : new ArrayList<>(session.consumers.values())) {
            detachConsumer(session, consumer);
            affected.add(consumer.queue);
        }
        session.consumers.clear();

        requeueUnacked(session, affected);
        requeuePendingNoAcks(session, affected);
        session.globalOutstanding = 0;
        for (QueueState queue : affected) {
            autoDeleteIfNeeded(queue);
        }
        refreshPressure();
        if (pumpAfterRelease) {
            try {
                pumpAffected(affected);
            } catch (RuntimeException failure) {
                LOG.warn("failed to resume deliveries after releasing a channel; cleanup continues", failure);
            }
        }
    }

    /** Clean every channel owned by a closing or failed connection. Idempotent. */
    synchronized void connectionClosed(long connectionId) {
        List<ChannelSession> owned = new ArrayList<>();
        for (ChannelSession session : channels) {
            if (session.connectionId == connectionId) {
                owned.add(session);
                session.closing = true;
            }
        }
        for (ChannelSession session : owned) {
            try {
                releaseChannel(session);
            } catch (RuntimeException failure) {
                LOG.warn("failed to release a channel while closing connection; continuing cleanup", failure);
            } finally {
                channels.remove(session);
            }
        }
        for (QueueState queue : new ArrayList<>(queues.values())) {
            if (queue.exclusive && queue.ownerConnectionId == connectionId) {
                IOException storageFailure = removeQueue(queue, false);
                if (storageFailure != null) {
                    LOG.warn("failed to remove storage for exclusive queue '{}'", queue.name, storageFailure);
                }
            }
        }
        pausedConnections.remove(connectionId);
    }

    synchronized Declaration declare(ChannelSession session, QueueDeclare command) {
        requireTicket(session, command.ticket(), command.method());
        String name = command.queue();
        if (name.isEmpty()) {
            if (command.passive()) {
                throw AmqpChannelException.notFound("no queue with an empty name exists", session.channel,
                        command.method());
            }
            name = generatedName("amq.gen-", queues.keySet());
        }
        QueueState queue = queues.get(name);
        if (queue == null) {
            if (pendingStorageDeletes.contains(name)) {
                completePendingStorageDelete(name);
            }
            if (command.passive()) {
                throw AmqpChannelException.notFound("no queue '" + name + "' in vhost '/'", session.channel,
                        command.method());
            }
            long owner = command.exclusive() ? session.connectionId : -1;
            QueueLog log = null;
            if (command.durable() && logStore != null) {
                try {
                    log = logStore.openQueue(name);
                    logStore.registerDurableQueue(new QueueDefinition(name, command.exclusive(),
                            command.autoDelete(), command.arguments()));
                } catch (IOException failure) {
                    throw AmqpProtocolException.internalError(
                            "cannot open durable queue log for '" + name + "'");
                }
            }
            queue = new QueueState(name, command.durable(), command.exclusive(), command.autoDelete(),
                    command.arguments(), owner, log);
            queues.put(name, queue);
            session.lastDeclaredQueue = name;
            // openQueue may have completed an interrupted tombstone cleanup (or this
            // declaration may have completed it above), which can lower real disk usage.
            refreshPressure();
            return new Declaration(name, 0, 0);
        }
        requireQueueAccess(session, queue, command.method());
        if (command.passive()) {
            session.lastDeclaredQueue = name;
            return new Declaration(name, queue.ready.size(), queue.consumers.size());
        }
        if (queue.durable != command.durable()
                || queue.exclusive != command.exclusive()
                || queue.autoDelete != command.autoDelete()
                || !queue.arguments.equals(command.arguments())) {
            throw AmqpChannelException.preconditionFailed(
                    "inequivalent declaration for queue '" + name + "' in vhost '/'",
                    session.channel, command.method());
        }
        session.lastDeclaredQueue = name;
        return new Declaration(name, queue.ready.size(), queue.consumers.size());
    }

    synchronized long purge(ChannelSession session, QueuePurge command) {
        requireTicket(session, command.ticket(), command.method());
        String name = resolveQueueName(session, command.queue(), command.method());
        QueueState queue = requireQueue(session, name, command.method());
        long count = queue.ready.size();
        long[] loggedSequences = queue.ready.stream()
                .filter(message -> message.logSequence >= 0)
                .mapToLong(message -> message.logSequence)
                .toArray();
        while (!queue.ready.isEmpty()) {
            release(queue, queue.ready.removeFirst());
        }
        if (queue.log != null && loggedSequences.length > 0) {
            persistAcknowledgements(queue.name, queue.log, loggedSequences);
        }
        refreshPressure();
        return count;
    }

    synchronized long delete(ChannelSession session, QueueDelete command) {
        requireTicket(session, command.ticket(), command.method());
        String name = resolveQueueName(session, command.queue(), command.method());
        QueueState queue = queues.get(name);
        if (queue == null) {
            // RabbitMQ makes queue.delete idempotent: deleting an absent named queue succeeds.
            if (logStore != null) {
                try {
                    logStore.deleteQueue(name);
                    pendingStorageDeletes.remove(name);
                } catch (IOException failure) {
                    throw AmqpProtocolException.internalError(
                            "cannot remove durable queue log for '" + name + "'");
                }
            }
            refreshPressure();
            return 0;
        }
        requireQueueAccess(session, queue, command.method());
        if (command.ifUnused() && !queue.consumers.isEmpty()) {
            throw AmqpChannelException.preconditionFailed(
                    "queue '" + queue.name + "' in vhost '/' is in use", session.channel, command.method());
        }
        if (command.ifEmpty() && !queue.ready.isEmpty()) {
            throw AmqpChannelException.preconditionFailed(
                    "queue '" + queue.name + "' in vhost '/' is not empty", session.channel, command.method());
        }
        long count = queue.ready.size();
        IOException storageFailure = removeQueue(queue, true);
        if (storageFailure != null) {
            throw AmqpProtocolException.internalError(
                    "cannot remove durable queue log for '" + queue.name + "'");
        }
        refreshPressure();
        return count;
    }

    synchronized void qos(ChannelSession session, BasicQos command) {
        if (command.prefetchSize() != 0) {
            throw AmqpProtocolException.notImplemented(
                    "basic.qos prefetch-size is not supported; use prefetch-count",
                    command.method().classId(), command.method().methodId());
        }
        if (command.global()) {
            session.globalPrefetch = command.prefetchCount();
        } else {
            session.defaultConsumerPrefetch = command.prefetchCount();
        }
        session.sink.send(new BasicQosOk(session.channel));
        if (command.global()) {
            Set<QueueState> affected = new LinkedHashSet<>();
            for (Consumer consumer : session.consumers.values()) {
                affected.add(consumer.queue);
            }
            pumpAffected(affected);
        }
    }

    /** Enables one-based publisher confirms for subsequent publishes on this channel. */
    synchronized void confirmSelect(ChannelSession session, ConfirmSelect command) {
        session.publisherConfirms = true;
        if (!command.noWait()) {
            session.sink.send(new ConfirmSelectOk(session.channel));
        }
    }

    synchronized void consume(ChannelSession session, BasicConsume command) {
        requireTicket(session, command.ticket(), command.method());
        String name = resolveQueueName(session, command.queue(), command.method());
        QueueState queue = requireQueue(session, name, command.method());
        String tag = command.consumerTag().isEmpty()
                ? generatedName("amq.ctag-", session.consumers.keySet()) : command.consumerTag();
        if (session.consumers.containsKey(tag)) {
            throw AmqpProtocolException.notAllowed(
                    "attempt to reuse consumer tag '" + tag + "' on this channel",
                    command.method().classId(), command.method().methodId());
        }
        boolean hasExclusiveConsumer = false;
        for (Consumer existing : queue.consumers) {
            if (existing.exclusive) {
                hasExclusiveConsumer = true;
                break;
            }
        }
        if ((command.exclusive() && !queue.consumers.isEmpty()) || hasExclusiveConsumer) {
            throw AmqpChannelException.accessRefused(
                    "queue '" + queue.name + "' in vhost '/' has an exclusive consumer",
                    session.channel, command.method());
        }
        Consumer consumer = new Consumer(session, queue, tag, command.noAck(), command.exclusive(),
                session.defaultConsumerPrefetch);
        session.consumers.put(tag, consumer);
        queue.consumers.add(consumer);
        if (queue.log != null && queue.autoDelete && !queue.hadConsumer) {
            try {
                logStore.markDurableQueueHadConsumer(queue.name);
            } catch (IOException failure) {
                boolean persisted;
                try {
                    persisted = logStore.durableQueueHadConsumer(queue.name);
                } catch (IOException rereadFailure) {
                    failure.addSuppressed(rereadFailure);
                    persisted = false;
                }
                if (!persisted) {
                    session.consumers.remove(tag);
                    queue.consumers.remove(consumer);
                    queue.nextConsumer = 0;
                    throw AmqpProtocolException.internalError(
                            "cannot persist durable auto-delete lifecycle for queue '" + queue.name + "'");
                }
                // The atomic rename became visible before a later force failed. The fact
                // is present in the durable file image; keep the accepted consumer rather
                // than rolling back only the in-memory side.
                LOG.warn("durable auto-delete lifecycle for queue '{}' is visible after an I/O error",
                        queue.name, failure);
            }
        }
        queue.hadConsumer = true;
        if (!command.noWait()) {
            session.sink.send(new BasicConsumeOk(session.channel, tag));
        }
        refreshFlowControl();
        pump(queue);
    }

    synchronized void cancel(ChannelSession session, BasicCancel command) {
        Consumer consumer = session.consumers.get(command.consumerTag());
        if (consumer != null) {
            detachConsumer(session, consumer);
        }
        if (!command.noWait()) {
            session.sink.send(new BasicCancelOk(session.channel, command.consumerTag()));
        }
        if (consumer != null) {
            autoDeleteIfNeeded(consumer.queue);
            refreshFlowControl();
            pump(consumer.queue);
        }
    }

    synchronized void publishStart(ChannelSession session, BasicPublish command) {
        requireTicket(session, command.ticket(), command.method());
        if (session.pending != null) {
            throw AmqpProtocolException.unexpectedFrame(
                    "basic.publish arrived before the previous content completed",
                    command.method().classId(), command.method().methodId());
        }
        if (!command.exchange().isEmpty()) {
            throw AmqpChannelException.notFound(
                    "no exchange '" + command.exchange() + "' in vhost '/'", session.channel,
                    command.method());
        }
        if (command.immediate()) {
            throw AmqpProtocolException.notImplemented(
                    "basic.publish immediate=true is not supported",
                    command.method().classId(), command.method().methodId());
        }
        if (backpressured && !pausedConnections.contains(session.connectionId)) {
            // A connection already admitted into this pressure epoch is in
            // pausedConnections: its remaining frames may already have been decoded in the
            // read callback that crossed the mark. Every other connection - especially a
            // newly opened producer or one kept readable for unacked settlements - must
            // not start another publish. Continuing would let each new connection add a
            // whole extra message despite the broker already being at its high mark.
            throw AmqpProtocolException.resourceError(
                    "broker backpressure is active; refusing basic.publish on a new or "
                            + "consumer/settlement connection until the low watermark resumes reads",
                    command.method().classId(), command.method().methodId());
        }
        session.published = true;
        long confirmSequence = -1;
        if (session.publisherConfirms) {
            if (session.nextPublishSequence <= 0) {
                throw AmqpProtocolException.internalError(
                        "publisher confirm sequence space exhausted on channel " + session.channel);
            }
            confirmSequence = session.nextPublishSequence++;
        }
        session.pending = new PendingPublish(command, confirmSequence);
    }

    synchronized void receiveHeader(ChannelSession session, AmqpContentHeader header) {
        PendingPublish pending = session.pending;
        if (pending == null || pending.header != null) {
            throw AmqpProtocolException.unexpectedFrame("Unexpected content HEADER", 0, 0);
        }
        if (header.bodySize() > maxMessageBytes) {
            throw FrameProtocolException.frameError("Content body size " + header.bodySize()
                    + " exceeds mq.amqp.max-message-size " + maxMessageBytes);
        }
        long requestedBody = reservedBodyBytes(header.bodySize());
        long requestedHeader = header.rawPayloadSize();
        // The destination is resolved when content completes. While the body is arriving,
        // another channel may create/delete/redeclare the routing-key queue, so capture
        // every persistent inbound header while storage is enabled; bounded by budget below.
        boolean capture = header.isPersistent() && logStore != null;
        long requestedCaptured = capture ? (long) header.rawPayloadSize() + AmqpConstants.FRAME_OVERHEAD
                + CAPTURED_FRAME_OVERHEAD_BYTES : 0;
        PendingBudget used = pendingByConnection.get(session.connectionId);
        long usedBody = used == null ? 0 : used.bodyBytes;
        long usedHeader = used == null ? 0 : used.headerBytes;
        long usedCaptured = used == null ? 0 : used.capturedBytes;
        if (usedBody > maxPendingBodyBytesPerConnection - requestedBody
                || usedHeader > maxPendingHeaderBytesPerConnection - requestedHeader) {
            throw AmqpProtocolException.resourceError(
                    "connection in-flight content budget exceeded: body reservation " + usedBody
                            + "+" + requestedBody + " (limit " + maxPendingBodyBytesPerConnection
                            + ") or header bytes " + usedHeader + "+" + requestedHeader
                            + " (limit " + maxPendingHeaderBytesPerConnection + ")",
                    pending.command.method().classId(), pending.command.method().methodId());
        }
        if (requestedCaptured > maxPendingCapturedBytesPerConnection - usedCaptured) {
            throw AmqpProtocolException.resourceError(
                    "connection in-flight retained-frame budget exceeded: " + usedCaptured + "+"
                            + requestedCaptured + " bytes (limit " + maxPendingCapturedBytesPerConnection + ")",
                    pending.command.method().classId(), pending.command.method().methodId());
        }
        if (used == null) {
            used = new PendingBudget();
            pendingByConnection.put(session.connectionId, used);
        }
        used.bodyBytes += requestedBody;
        used.headerBytes += requestedHeader;
        used.capturedBytes += requestedCaptured;
        pending.header = header;
        pending.reservedBodyBytes = requestedBody;
        pending.reservedHeaderBytes = requestedHeader;
        pending.reservedCapturedBytes = requestedCaptured;
        pending.captureContent = capture;
        if (capture) {
            pending.contentFrames.add(new AmqpFrame(AmqpFrameType.HEADER, session.channel, header.rawPayload()));
        }
        if (header.bodySize() == 0) {
            finishPublish(session);
        }
    }

    synchronized void receiveBody(ChannelSession session, byte[] payload) {
        PendingPublish pending = session.pending;
        if (pending == null || pending.header == null) {
            throw AmqpProtocolException.unexpectedFrame("BODY arrived before a content HEADER", 0, 0);
        }
        long remaining = pending.header.bodySize() - pending.receivedBytes;
        if (payload.length > remaining) {
            throw FrameProtocolException.frameError("BODY payload " + payload.length
                    + " exceeds the remaining content size " + remaining);
        }
        if (pending.captureContent) {
            long requestedCaptured = (long) payload.length + AmqpConstants.FRAME_OVERHEAD
                    + CAPTURED_FRAME_OVERHEAD_BYTES;
            PendingBudget used = pendingByConnection.get(session.connectionId);
            long usedCaptured = used == null ? 0 : used.capturedBytes;
            if (used == null || requestedCaptured > maxPendingCapturedBytesPerConnection - usedCaptured) {
                throw AmqpProtocolException.resourceError(
                        "connection in-flight retained-frame budget exceeded: " + usedCaptured + "+"
                                + requestedCaptured + " bytes (limit " + maxPendingCapturedBytesPerConnection
                                + ")", pending.command.method().classId(),
                        pending.command.method().methodId());
            }
            used.capturedBytes += requestedCaptured;
            pending.reservedCapturedBytes += requestedCaptured;
            pending.contentFrames.add(new AmqpFrame(AmqpFrameType.BODY, session.channel, payload));
        }
        if (payload.length > 0) {
            pending.appendBody(payload);
        }
        if (pending.receivedBytes == pending.header.bodySize()) {
            finishPublish(session);
        }
    }

    private void finishPublish(ChannelSession session) {
        PendingPublish pending = session.pending;
        byte[] body = pending.completedBody();
        session.pending = null;
        releasePendingReservation(session, pending);
        BasicPublish command = pending.command;
        long confirmSequence = pending.confirmSequence;
        QueueState queue = queues.get(command.routingKey());
        if (queue == null) {
            if (command.mandatory()) {
                Message message = new Message(command.exchange(), command.routingKey(),
                        pending.header.rawPayload(), body, false, -1);
                session.sink.send(new BasicReturn(session.channel, AmqpConstants.REPLY_NO_ROUTE,
                        NO_ROUTE_TEXT, "", command.routingKey()));
                session.sink.sendContent(message.header, message.body);
            }
            confirmPublished(session, confirmSequence);
            return;
        }
        // Publishing routes through an exchange and does not acquire queue ownership:
        // other connections must be able to reply to an exclusive reply-to queue.
        if (backpressured && connectionNeedsInboundProgress(session.connectionId)) {
            throw AmqpProtocolException.resourceError(
                    "broker backpressure is active; refusing publish on a connection that needs "
                            + "inbound consumer/ack progress",
                    command.method().classId(), command.method().methodId());
        }
        long logSequence = -1;
        boolean confirmSelected = confirmSequence >= 0;
        if (confirmSelected && queue.durable && pending.header.isPersistent() && queue.log == null) {
            // An in-memory broker cannot make a durable publication durable. A positive
            // publisher confirm is a persistence promise here, so refuse it rather than
            // acknowledging a copy that a restart would lose.
            session.sink.send(new BasicNack(session.channel, confirmSequence, false, false));
            return;
        }
        if (queue.log != null && pending.captureContent) {
            try {
                logSequence = queue.log.append(new MessageContent(pending.contentFrames));
                if (confirmSelected) {
                    // A positive publisher confirm is a durability boundary, not merely a
                    // successful FileChannel.write: the data and a new segment's POSIX
                    // directory entry must both be forced before the ack is emitted.
                    queue.log.commitDurablePublication();
                }
            } catch (IOException failure) {
                if (logSequence >= 0) {
                    // The append already assigned a sequence. Keep the live ready queue
                    // consistent with the log, but do not positively confirm it. The
                    // connection error makes the publisher's outcome explicitly uncertain.
                    Message uncertain = new Message(command.exchange(), command.routingKey(),
                            pending.header.rawPayload(), body, false, logSequence);
                    queue.ready.addLast(uncertain);
                    retain(queue, uncertain);
                    refreshPressure();
                }
                throw AmqpProtocolException.internalError(
                        "cannot append persistent message to durable queue '" + queue.name + "'");
            }
        }
        Message message = new Message(command.exchange(), command.routingKey(),
                pending.header.rawPayload(), body, false, logSequence);
        queue.ready.addLast(message);
        retain(queue, message);
        refreshPressure();
        confirmPublished(session, confirmSequence);
        pump(queue);
    }

    private static void confirmPublished(ChannelSession session, long confirmSequence) {
        if (confirmSequence >= 0) {
            session.sink.send(new BasicAck(session.channel, confirmSequence, false));
        }
    }

    private static long reservedBodyBytes(long bodySize) {
        long blocks = (bodySize + BODY_BLOCK_SIZE - 1) / BODY_BLOCK_SIZE;
        return bodySize + blocks * BODY_BLOCK_OVERHEAD_BYTES;
    }

    private void releasePendingReservation(ChannelSession session, PendingPublish pending) {
        if (pending == null || (pending.reservedBodyBytes == 0 && pending.reservedHeaderBytes == 0
                && pending.reservedCapturedBytes == 0)) {
            return;
        }
        PendingBudget used = pendingByConnection.get(session.connectionId);
        if (used == null || used.bodyBytes < pending.reservedBodyBytes
                || used.headerBytes < pending.reservedHeaderBytes
                || used.capturedBytes < pending.reservedCapturedBytes) {
            throw new IllegalStateException("in-flight reservation accounting underflow for connection "
                    + session.connectionId);
        }
        used.bodyBytes -= pending.reservedBodyBytes;
        used.headerBytes -= pending.reservedHeaderBytes;
        used.capturedBytes -= pending.reservedCapturedBytes;
        pending.reservedBodyBytes = 0;
        pending.reservedHeaderBytes = 0;
        pending.reservedCapturedBytes = 0;
        if (used.bodyBytes == 0 && used.headerBytes == 0 && used.capturedBytes == 0) {
            pendingByConnection.remove(session.connectionId, used);
        }
    }

    synchronized void basicGet(ChannelSession session, BasicGet command) {
        requireTicket(session, command.ticket(), command.method());
        String name = resolveQueueName(session, command.queue(), command.method());
        QueueState queue = requireQueue(session, name, command.method());
        if (queue.ready.isEmpty()) {
            session.sink.send(new BasicGetEmpty(session.channel, ""));
            return;
        }
        Message message = queue.ready.peekFirst();
        if (!canReserveDeliveryBytes(session, null, message)) {
            // basic.get bypasses per-consumer prefetch-count windows by protocol, but it
            // still consumes its channel's in-flight byte allowance so pipelined pulls
            // cannot copy an unbounded ready backlog into outbound buffers.
            session.sink.send(new BasicGetEmpty(session.channel, ""));
            return;
        }
        queue.ready.removeFirst();
        if (!headerFits(session, message)) {
            queue.ready.addFirst(message);
            throw AmqpProtocolException.frameError(
                    "message content header exceeds negotiated frame-max " + session.sink.maxFrameSize(),
                    command.method().classId(), command.method().methodId());
        }
        long tag = allocateDeliveryTag(session);
        try {
            recordDeliveryAttempt(queue, message);
        } catch (RuntimeException failure) {
            queue.ready.addFirst(message);
            throw failure;
        }
        final PendingNoAck pendingNoAck;
        if (!command.noAck()) {
            session.unacked.put(tag, new Unacked(tag, null, queue, message));
            pendingNoAck = null;
        } else {
            pendingNoAck = new PendingNoAck(tag, null, queue, message);
            session.pendingNoAcks.put(tag, pendingNoAck);
        }
        reserveDelivery(session, null, message);
        WriteFence methodWrite;
        WriteFence contentWrite;
        try {
            methodWrite = session.sink.sendTracked(new BasicGetOk(session.channel, tag,
                    message.redelivered, message.exchange, message.routingKey, queue.ready.size()));
            contentWrite = session.sink.sendContentTracked(message.header, message.body);
        } catch (RuntimeException failure) {
            failSession(session, failure);
            return;
        }
        observeWrites(methodWrite, contentWrite,
                () -> {
                    if (pendingNoAck != null) {
                        completeNoAckDelivery(session, pendingNoAck);
                    }
                },
                failure -> failSession(session, failure));
    }

    synchronized void ack(ChannelSession session, BasicAck command) {
        settle(session, command.deliveryTag(), command.multiple(), false, command.method());
    }

    synchronized void nack(ChannelSession session, BasicNack command) {
        settle(session, command.deliveryTag(), command.multiple(), command.requeue(), command.method());
    }

    synchronized void reject(ChannelSession session, BasicReject command) {
        settle(session, command.deliveryTag(), false, command.requeue(), command.method());
    }

    private void settle(ChannelSession session, long deliveryTag, boolean multiple, boolean shouldRequeue,
                        AmqpMethod method) {
        List<Unacked> selected = selectUnacked(session, deliveryTag, multiple, method);
        Set<QueueState> affected = new LinkedHashSet<>();
        removeUnacked(session, selected, affected);
        if (shouldRequeue) {
            requeue(selected, affected);
        } else {
            acknowledgeSettled(selected);
            for (Unacked delivery : selected) {
                release(delivery.queue, delivery.message);
            }
        }
        refreshPressure();
        pumpAfterSettlement(session, selected, affected);
    }

    /**
     * Persists terminal settlements by queue. Acknowledgement state is side-car storage:
     * a failed checkpoint is retried by a later acknowledgement/append/close and can only
     * cause a duplicate redelivery after a crash, never loss of an acknowledged message.
     */
    private void acknowledgeSettled(List<Unacked> settled) {
        Map<QueueState, List<Long>> byQueue = new LinkedHashMap<>();
        for (Unacked delivery : settled) {
            // A durable queue can be deleted (or auto-deleted) while its old unacked
            // deliveries are still in a channel table. Their log generation is already
            // closed and must not be touched by a late ack/nack/reject; a same-name
            // redeclaration is a different QueueState and log instance as well.
            if (!delivery.queue.deleted && queues.get(delivery.queue.name) == delivery.queue
                    && delivery.queue.log != null && delivery.message.logSequence >= 0) {
                byQueue.computeIfAbsent(delivery.queue, ignored -> new ArrayList<>())
                        .add(delivery.message.logSequence);
            }
        }
        for (Map.Entry<QueueState, List<Long>> entry : byQueue.entrySet()) {
            long[] sequences = entry.getValue().stream().mapToLong(Long::longValue).toArray();
            persistAcknowledgements(entry.getKey().name, entry.getKey().log, sequences);
        }
    }

    private void acknowledgeImmediately(QueueState queue, Message message) {
        if (queue.log != null && message.logSequence >= 0) {
            persistAcknowledgements(queue.name, queue.log, new long[]{message.logSequence});
        }
    }

    private void persistAcknowledgements(String queueName, QueueLog log, long[] sequences) {
        try {
            log.acknowledgeAll(sequences);
        } catch (IOException failure) {
            LOG.warn("failed to persist {} acknowledgement(s){}; acknowledgement state may be lost on restart",
                    sequences.length, queueName == null ? "" : " for queue '" + queueName + "'", failure);
        }
    }

    /**
     * A settled delivery frees a slot in the channel-wide window, which may unblock any
     * consumer on this channel regardless of which queue supplied the message. Start after
     * the settled delivery's queue and rotate on each delivery so a busy queue cannot take
     * every freed slot before another backlogged queue gets a turn.
     */
    private void pumpAfterSettlement(ChannelSession session, List<Unacked> settled,
                                     Set<QueueState> affected) {
        if (settled.isEmpty()) {
            return;
        }
        if (session.globalPrefetch == 0) {
            pumpAffected(affected);
            return;
        }
        Set<QueueState> candidates = new LinkedHashSet<>();
        for (Consumer consumer : session.consumers.values()) {
            candidates.add(consumer.queue);
        }
        candidates.addAll(affected);
        List<QueueState> queues = new ArrayList<>(candidates);
        if (queues.isEmpty()) {
            return;
        }
        // Remember where the last shared-window delivery went. The settled delivery may
        // belong to a queue that no longer has a consumer (cancelled consumer or deleted
        // queue); anchoring on it would reset every settlement to the first queue.
        int cursor = queues.indexOf(session.lastGlobalDeliveryQueue);
        if (cursor < 0) {
            cursor = queues.indexOf(settled.get(settled.size() - 1).queue);
        }
        int start = cursor < 0 ? 0 : (cursor + 1) % queues.size();
        while (session.globalOutstanding < session.globalPrefetch) {
            boolean delivered = false;
            for (int offset = 0; offset < queues.size(); offset++) {
                int index = (start + offset) % queues.size();
                if (deliverOne(queues.get(index))) {
                    start = (index + 1) % queues.size();
                    delivered = true;
                    break;
                }
            }
            if (!delivered) {
                return;
            }
        }
    }

    private void pumpAffected(Collection<QueueState> affected) {
        requestPumps(affected);
    }

    private void pump(QueueState queue) {
        requestPumps(List.of(queue));
    }

    /**
     * Adds queues to one non-recursive drain loop. A failing session can requeue messages on
     * several queues while we are already inside a pump; those queues are remembered here
     * and served in the same outermost drain rather than being stranded until a future event.
     */
    private void requestPumps(Collection<QueueState> seeds) {
        deferredPumps.addAll(seeds);
        if (pumping) {
            return;
        }
        pumping = true;
        try {
            while (!deferredPumps.isEmpty()) {
                QueueState queue = deferredPumps.iterator().next();
                deferredPumps.remove(queue);
                while (deliverOne(queue)) {
                    // Drain this queue until its consumers or the channel window cannot take more.
                }
            }
        } finally {
            pumping = false;
            deferredPumps.clear();
        }
    }

    private boolean deliverOne(QueueState queue) {
        while (!queue.deleted && queues.get(queue.name) == queue && !queue.ready.isEmpty()
                && !queue.consumers.isEmpty()) {
            int size = queue.consumers.size();
            Consumer chosen = null;
            for (int offset = 0; offset < size; offset++) {
                int index = (queue.nextConsumer + offset) % size;
                Consumer candidate = queue.consumers.get(index);
                if (canAccept(candidate, queue.ready.peekFirst())) {
                    chosen = candidate;
                    queue.nextConsumer = (index + 1) % size;
                    break;
                }
            }
            if (chosen == null) {
                return false;
            }
            Message message = queue.ready.removeFirst();
            if (!deliver(chosen, message)) {
                // The failed consumer was released and the message put back at the head.
                // Try another consumer on subsequent iterations without re-entering pump.
                continue;
            }
            if (!chosen.noAck && chosen.channel.globalPrefetch > 0) {
                chosen.channel.lastGlobalDeliveryQueue = queue;
            }
            return true;
        }
        return false;
    }

    private boolean canAccept(Consumer consumer, Message message) {
        ChannelSession session = consumer.channel;
        if (session.closing || session.released || !session.sink.isActive() || !headerFits(session, message)) {
            return false;
        }
        if (!canReserveDeliveryBytes(session, consumer, message)) {
            return false;
        }
        if (consumer.noAck) {
            return true;
        }
        if (consumer.prefetchLimit > 0 && consumer.outstanding >= consumer.prefetchLimit) {
            return false;
        }
        return session.globalPrefetch == 0 || session.globalOutstanding < session.globalPrefetch;
    }

    private boolean headerFits(ChannelSession session, Message message) {
        return (long) message.header.length + AmqpConstants.FRAME_OVERHEAD <= session.sink.maxFrameSize();
    }

    private boolean deliver(Consumer consumer, Message message) {
        ChannelSession session = consumer.channel;
        try {
            recordDeliveryAttempt(consumer.queue, message);
        } catch (RuntimeException failure) {
            consumer.queue.ready.addFirst(message);
            failSession(session, failure);
            return false;
        }
        long tag;
        try {
            tag = allocateDeliveryTag(session);
        } catch (RuntimeException failure) {
            consumer.queue.ready.addFirst(message);
            throw failure;
        }
        final PendingNoAck pendingNoAck;
        if (!consumer.noAck) {
            session.unacked.put(tag, new Unacked(tag, consumer, consumer.queue, message));
            consumer.outstanding++;
            session.globalOutstanding++;
            pendingNoAck = null;
        } else {
            pendingNoAck = new PendingNoAck(tag, consumer, consumer.queue, message);
            session.pendingNoAcks.put(tag, pendingNoAck);
        }
        reserveDelivery(session, consumer, message);
        WriteFence methodWrite;
        WriteFence contentWrite;
        try {
            methodWrite = session.sink.sendTracked(new BasicDeliver(session.channel, consumer.tag, tag,
                    message.redelivered, message.exchange, message.routingKey));
            contentWrite = session.sink.sendContentTracked(message.header, message.body);
        } catch (RuntimeException failure) {
            failSession(session, failure);
            return false;
        }
        observeWrites(methodWrite, contentWrite,
                () -> {
                    if (pendingNoAck != null) {
                        completeNoAckDelivery(session, pendingNoAck);
                    }
                },
                failure -> failSession(session, failure));
        return true;
    }

    private static void observeWrites(WriteFence methodWrite, WriteFence contentWrite,
                                      Runnable success, java.util.function.Consumer<Throwable> failure) {
        AtomicInteger remaining = new AtomicInteger(2);
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        Runnable completeOne = () -> {
            if (remaining.decrementAndGet() == 0) {
                Throwable error = firstFailure.get();
                if (error == null) {
                    success.run();
                } else {
                    failure.accept(error);
                }
            }
        };
        java.util.function.Consumer<Throwable> failedPart = error -> {
            firstFailure.compareAndSet(null, error);
            completeOne.run();
        };
        methodWrite.onComplete(completeOne, failedPart);
        contentWrite.onComplete(completeOne, failedPart);
    }

    private synchronized void completeNoAckDelivery(ChannelSession session, PendingNoAck pending) {
        if (!session.pendingNoAcks.remove(pending.tag, pending)) {
            return;
        }
        // Successful noAck writes release both the retained copy and its delivery-window
        // credit, even if the session/queue changed while the socket write was in flight.
        unreserveDelivery(session, pending.consumer, pending.message);
        release(pending.queue, pending.message);
        if (!session.released && !session.closing
                && !pending.queue.deleted && queues.get(pending.queue.name) == pending.queue) {
            acknowledgeImmediately(pending.queue, pending.message);
        }
        refreshPressure();
        // The original noAck loop used to send the entire ready queue in one pump. With
        // a byte window it may stop before all messages are sent; completed write credit
        // must therefore schedule the next delivery rather than wait for a new command.
        pump(pending.queue);
    }

    private synchronized void failSession(ChannelSession session, Throwable failure) {
        if (session.released) {
            return;
        }
        session.closing = true;
        Set<QueueState> affected = new LinkedHashSet<>();
        for (Consumer consumer : session.consumers.values()) {
            affected.add(consumer.queue);
        }
        for (Unacked delivery : session.unacked.values()) {
            affected.add(delivery.queue);
        }
        for (PendingNoAck delivery : session.pendingNoAcks.values()) {
            affected.add(delivery.queue);
        }
        releaseChannel(session, false);
        try {
            session.sink.fail(failure);
        } catch (RuntimeException nested) {
            LOG.warn("failed to signal transport shutdown after delivery failure", nested);
        }
        pumpAffected(affected);
    }

    private static void recordDeliveryAttempt(QueueState queue, Message message) {
        if (queue.log == null || message.logSequence < 0) {
            return;
        }
        try {
            queue.log.recordDeliveryAttempt(message.logSequence);
        } catch (IOException failure) {
            throw AmqpProtocolException.internalError(
                    "cannot persist delivery attempt for durable queue '" + queue.name + "'");
        }
    }

    private long allocateDeliveryTag(ChannelSession session) {
        if (session.nextDeliveryTag <= 0) {
            throw AmqpProtocolException.internalError("delivery-tag space exhausted on channel "
                    + session.channel);
        }
        return session.nextDeliveryTag++;
    }

    private List<Unacked> selectUnacked(ChannelSession session, long deliveryTag, boolean multiple,
                                        AmqpMethod method) {
        List<Unacked> selected = new ArrayList<>();
        if (multiple) {
            if (deliveryTag == 0) {
                selected.addAll(session.unacked.values());
                return selected;
            }
            if (!session.unacked.containsKey(deliveryTag)) {
                throw AmqpChannelException.preconditionFailed("unknown delivery tag " + deliveryTag,
                        session.channel, method);
            }
            for (Map.Entry<Long, Unacked> entry : session.unacked.entrySet()) {
                if (entry.getKey() <= deliveryTag) {
                    selected.add(entry.getValue());
                }
            }
            return selected;
        }
        Unacked match = session.unacked.get(deliveryTag);
        if (match == null) {
            throw AmqpChannelException.preconditionFailed("unknown delivery tag " + deliveryTag,
                    session.channel, method);
        }
        selected.add(match);
        return selected;
    }

    private void removeUnacked(ChannelSession session, List<Unacked> selected, Set<QueueState> affected) {
        for (Unacked delivery : selected) {
            if (session.unacked.remove(delivery.tag) == null) {
                continue;
            }
            if (delivery.consumer != null) {
                delivery.consumer.outstanding--;
                session.globalOutstanding--;
            }
            unreserveDelivery(session, delivery.consumer, delivery.message);
            affected.add(delivery.queue);
        }
    }

    private void requeue(List<Unacked> selected, Set<QueueState> affected) {
        for (int index = selected.size() - 1; index >= 0; index--) {
            Unacked delivery = selected.get(index);
            QueueState queue = delivery.queue;
            if (!queue.deleted && queues.get(queue.name) == queue) {
                queue.ready.addFirst(delivery.message.redelivered());
                affected.add(queue);
            } else {
                release(queue, delivery.message);
            }
        }
    }

    private void requeueUnacked(ChannelSession session, Set<QueueState> affected) {
        List<Unacked> selected = new ArrayList<>(session.unacked.values());
        removeUnacked(session, selected, affected);
        requeue(selected, affected);
    }

    private void requeuePendingNoAcks(ChannelSession session, Set<QueueState> affected) {
        List<PendingNoAck> pending = new ArrayList<>(session.pendingNoAcks.values());
        for (int index = pending.size() - 1; index >= 0; index--) {
            PendingNoAck delivery = pending.get(index);
            QueueState queue = delivery.queue;
            unreserveDelivery(session, delivery.consumer, delivery.message);
            if (!queue.deleted && queues.get(queue.name) == queue) {
                queue.ready.addFirst(delivery.message.redelivered());
                affected.add(queue);
            } else {
                release(queue, delivery.message);
            }
        }
        session.pendingNoAcks.clear();
    }

    private void detachConsumer(ChannelSession session, Consumer consumer) {
        session.consumers.remove(consumer.tag);
        consumer.queue.consumers.remove(consumer);
        consumer.queue.nextConsumer = 0;
    }

    private void autoDeleteIfNeeded(QueueState queue) {
        if (queue.autoDelete && queue.hadConsumer && queue.consumers.isEmpty()
                && !queue.deleted && queues.get(queue.name) == queue) {
            IOException storageFailure = removeQueue(queue, false);
            if (storageFailure != null) {
                LOG.warn("failed to remove storage for auto-delete queue '{}'", queue.name, storageFailure);
            }
        }
    }

    /**
     * Deletes storage before touching the in-memory queue. A failure before the log store
     * has written its deletion tombstone leaves the queue, consumers and ready messages
     * intact. A {@link LogStore.DeletionTombstonedException} is the other call's own
     * outcome: the old generation can never be reopened, so its in-memory state is removed
     * and the failure is returned for the normal WARN / INTERNAL-ERROR reporting. A later
     * declaration first finishes that cleanup.
     */
    private IOException removeQueue(QueueState queue, boolean notifyConsumers) {
        if (queue.deleted || queues.get(queue.name) != queue) {
            return null;
        }
        IOException storageFailure = null;
        if (queue.log != null && logStore != null) {
            try {
                logStore.deleteQueue(queue.name);
            } catch (LogStore.DeletionTombstonedException failure) {
                storageFailure = failure;
            } catch (IOException failure) {
                if (notifyConsumers) {
                    // Only explicit queue.delete has a live caller that can retry after
                    // receiving the storage error. Keep this queue fully usable for it.
                    return failure;
                }
                // Automatic removal (owner connection closed / auto-delete) has no
                // caller to retry. Remove the in-memory queue anyway — otherwise an
                // exclusive queue becomes a permanently inaccessible ghost — and
                // retry its storage cleanup on the next declaration.
                pendingStorageDeletes.add(queue.name);
                storageFailure = failure;
            }
        }
        queues.remove(queue.name);
        queue.deleted = true;
        while (!queue.ready.isEmpty()) {
            release(queue, queue.ready.removeFirst());
        }
        List<Consumer> consumers = new ArrayList<>(queue.consumers);
        queue.consumers.clear();
        for (Consumer consumer : consumers) {
            consumer.channel.consumers.remove(consumer.tag);
            if (notifyConsumers && !consumer.channel.closing && consumer.channel.sink.isActive()) {
                consumer.channel.sink.send(new BasicCancel(consumer.channel.channel, consumer.tag, true));
            }
        }
        refreshPressure();
        return storageFailure;
    }

    private void completePendingStorageDelete(String queueName) {
        if (logStore == null) {
            pendingStorageDeletes.remove(queueName);
            return;
        }
        try {
            logStore.deleteQueue(queueName);
        } catch (IOException failure) {
            throw AmqpProtocolException.internalError(
                    "cannot finish pending deletion of durable queue log for '" + queueName + "'");
        }
        pendingStorageDeletes.remove(queueName);
        refreshPressure();
    }

    private QueueState requireQueue(ChannelSession session, String name, AmqpMethod method) {
        if (name.isEmpty()) {
            throw AmqpChannelException.notFound("no queue with an empty name exists", session.channel, method);
        }
        QueueState queue = queues.get(name);
        if (queue == null) {
            throw AmqpChannelException.notFound("no queue '" + name + "' in vhost '/'", session.channel, method);
        }
        requireQueueAccess(session, queue, method);
        return queue;
    }

    private static String resolveQueueName(ChannelSession session, String name, AmqpMethod method) {
        if (!name.isEmpty()) {
            return name;
        }
        if (session.lastDeclaredQueue == null) {
            throw AmqpProtocolException.notAllowed(
                    "empty queue name cannot be resolved because this channel has not declared a queue",
                    method.classId(), method.methodId());
        }
        return session.lastDeclaredQueue;
    }

    private static void requireQueueAccess(ChannelSession session, QueueState queue, AmqpMethod method) {
        if (queue.exclusive && queue.ownerConnectionId != session.connectionId) {
            throw AmqpChannelException.resourceLocked(
                    "queue '" + queue.name + "' in vhost '/' is exclusive to another connection",
                    session.channel, method);
        }
    }

    private static void requireTicket(ChannelSession session, int ticket, AmqpMethod method) {
        if (ticket != 0) {
            throw AmqpProtocolException.commandInvalid(
                    "ticket is deprecated and must be zero, got " + ticket,
                    method.classId(), method.methodId());
        }
    }

    private static String generatedName(String prefix, Collection<?> existing) {
        for (int attempt = 0; attempt < 16; attempt++) {
            String name = prefix + UUID.randomUUID().toString().replace("-", "");
            if (!existing.contains(name)) {
                return name;
            }
        }
        throw new IllegalStateException("could not generate a unique AMQP name with prefix " + prefix);
    }
}
