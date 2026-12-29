package com.project.mq.server;

import com.project.mq.protocol.AmqpChannelException;
import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommandCodec;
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
import com.project.mq.storage.AckRange;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Server-wide in-memory queues and per-channel delivery state for T03.
 *
 * <p>Connection commands run on ordered workers. A state lock protects queue and
 * channel mutations. Durable calls retain their reservation but release that lock,
 * so unrelated memory queues can continue. Manual deliveries remain in the channel
 * table until settlement or teardown.</p>
 *
 * <p>T05 adds the durable-queue write prototype: when a {@link LogStore} is configured, a
 * durable queue with a persistent message (delivery-mode 2) appends the original content
 * HEADER and BODY frames before the message becomes ready in memory. With storage enabled,
 * persistent inbound content is captured (its destination can change until completion)
 * under a connection-scoped budget covering frame bytes and object overhead. T07 associates
 * each logged message with its queue-local sequence and forwards terminal consumer
 * settlements, no-ack deliveries and purge removals to the queue log's out-of-band
 * acknowledgement checkpoint, which may reclaim fully acknowledged prefix segments.
 * Recovery keeps a bounded warm prefix and expands cold ranges on demand.</p>
 */
final class AmqpBroker {

    private static final Logger LOG = LoggerFactory.getLogger(AmqpBroker.class);
    static final String NO_ROUTE_TEXT = "NO-ROUTE - no queue matches the routing key";
    private static final byte[] EMPTY_BODY = new byte[0];
    private static final int BODY_BLOCK_SIZE = 8 * 1024;
    private static final long BODY_BLOCK_OVERHEAD_BYTES = 64;
    private static final long CAPTURED_FRAME_OVERHEAD_BYTES = 64;
    /** Bounded allowance for clients that split a body into somewhat smaller BODY frames. */
    private static final long EXTRA_CAPTURED_BODY_FRAMES = 64;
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
    private final long heapTransientGuardBytes;
    private final LogStore logStore;
    private final int batchCount, deliveryBatchCount;
    private final long batchBytes;
    private final long batchWait;
    private final boolean multipleConfirms;
    private final Map<String, QueueState> queues = new LinkedHashMap<>();
    private final Map<Long, Set<String>> exclusiveQueues = new HashMap<>();
    private final Map<Long, Set<ChannelSession>> channelsByConnection = new LinkedHashMap<>();
    // Under state, count consumers and outstanding deliveries across sibling channels.
    private final Map<Long, Map<String, Integer>> queueReferences = new HashMap<>();
    private final Map<String, Set<Long>> connectionsByQueue = new HashMap<>();
    private final Map<Long, PendingBudget> pendingByConnection = new HashMap<>();
    private final Map<String, PendingStorageDelete> pendingStorageDeletes = new LinkedHashMap<>();
    private final Set<QueueState> pendingLifecycleSync = new LinkedHashSet<>();
    private final Set<Long> pausedConnections = new LinkedHashSet<>();
    private long retainedBytes;
    /** Accounting bytes of cold-range descriptors alone (one 128B descriptor per range). */
    private long coldDescriptorBytes;
    /** Decoded frames retained by the single broker-wide cold-read cursor. */
    private long coldReadCacheBytes;
    /** Conservative transient heap charge while a cold message is being decoded. */
    private volatile long coldReadInFlightBytes;
    private long assemblingBytes;
    private final Set<QueueState> coldWaiters = new LinkedHashSet<>();
    private final Set<QueueState> pendingAckWork = new LinkedHashSet<>();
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
    private final java.util.concurrent.locks.ReentrantLock state = new java.util.concurrent.locks.ReentrantLock(true);
    private final java.util.concurrent.locks.Condition available = state.newCondition();
    private final Set<Operation> writing = new LinkedHashSet<>();
    private final ThreadLocal<Operation> current = new ThreadLocal<>();

    /**
     * Reserve the queue generation and channel graph for the duration of a command.
     * A pump can deliver to another connection, whose shared QoS window or teardown
     * can in turn affect other queues. Only intersecting commands wait during I/O.
     * Reentrant write fences share the outer reservation and pump.
     */
    private final class Operation implements AutoCloseable {
        final Set<Long> connections = new LinkedHashSet<>();
        final Set<String> names = new LinkedHashSet<>();
        final Set<QueueState> deferredPumps = new LinkedHashSet<>();
        boolean pumping;
        int sent;
        long bytes;
        long started;

        boolean exhausted() {
            return sent >= 64 || bytes >= 256 * 1024
                    || (sent > 0 && System.nanoTime() - started >= 2_000_000);
        }
        boolean wakeColdReaders;
        boolean reserved;
        int depth = 1;

        void reserve() {
            if (reserved) return;
            // Visit each reachable connection and queue once, including exclusive owners.
            var pendingConnections = new ArrayDeque<>(connections);
            var pendingNames = new ArrayDeque<>(names);
            while (!pendingConnections.isEmpty() || !pendingNames.isEmpty()) {
                while (!pendingConnections.isEmpty()) {
                    long id = pendingConnections.removeFirst();
                    for (String name : queueReferences.getOrDefault(id, Map.of()).keySet()) {
                        if (names.add(name)) pendingNames.addLast(name);
                    }
                    for (String name : exclusiveQueues.getOrDefault(id, Set.of())) {
                        if (names.add(name)) pendingNames.addLast(name);
                    }
                }
                while (!pendingNames.isEmpty()) {
                    String name = pendingNames.removeFirst();
                    QueueState queue = queues.get(name);
                    if (queue != null && queue.exclusive && connections.add(queue.ownerConnectionId)) {
                        pendingConnections.addLast(queue.ownerConnectionId);
                    }
                    for (long id : connectionsByQueue.getOrDefault(name, Set.of())) {
                        if (connections.add(id)) pendingConnections.addLast(id);
                    }
                }
            }
            reserved = true;
            writing.add(this);
        }

        @Override
        public void close() {
            if (--depth != 0) return;
            if (writing.remove(this)) available.signalAll();
            List<QueueState> waiting = wakeColdReaders ? List.copyOf(coldWaiters) : List.of();
            if (wakeColdReaders) coldWaiters.clear();
            current.remove();
            state.unlock();
            for (QueueState queue : waiting) {
                try (var retry = enter(-1, null, queue.name)) {
                    if (queue.deleted || queue.consumers.isEmpty()) continue;
                    try {
                        pump(queue);
                    } catch (RuntimeException failure) {
                        // A cold read belongs to this queue, never to the operation that
                        // happened to free credit. Keep the other waiters progressing.
                        if (!queue.deleted && !queue.consumers.isEmpty()) coldWaiters.add(queue);
                        LOG.warn("cannot resume cold deliveries for queue '{}'", queue.name, failure);
                    }
                }
            }
        }
    }

    private Operation enter(long id, ChannelSession session, String target) {
        Operation nested = current.get();
        if (nested != null) {
            nested.depth++;
            return nested;
        }
        state.lock();
        Operation op = new Operation();
        if (id >= 0) op.connections.add(id);
        String name = target;
        if (session != null) {
            if (name != null && name.isEmpty()) name = session.lastDeclaredQueue;
            if (session.batchQueue != null) op.names.add(session.batchQueue.name);
            if (session.pending != null) op.names.add(session.pending.command.routingKey());
        }
        if (name != null) op.names.add(name);
        while (conflicts(op)) available.awaitUninterruptibly();
        current.set(op);
        return op;
    }

    /**
     * A command waiting for another operation's I/O reservation can be superseded by
     * connectionClosed on the cleanup thread. Re-check the channel under the state lock
     * (after enter) before any user command mutates session or queue state.
     */
    private static void requireLive(ChannelSession session) {
        if (session.released || session.closing) {
            throw AmqpProtocolException.channelError("channel is no longer open", 0, 0);
        }
    }

    private boolean conflicts(Operation op) {
        for (Operation other : writing) {
            if (!java.util.Collections.disjoint(other.names, op.names)
                    || !java.util.Collections.disjoint(other.connections, op.connections)) return true;
        }
        return false;
    }

    private interface DiskCall<T> {
        T run() throws IOException;
    }

    private <T> T disk(DiskCall<T> action) throws IOException {
        current.get().reserve();
        state.unlock();
        try {
            return action.run();
        } finally {
            state.lock();
        }
    }

    private interface DiskWrite {
        void run() throws IOException;
    }

    private void writeDisk(DiskWrite action) throws IOException {
        disk(() -> {
            action.run();
            return null;
        });
    }

    void resampleStorage() {
        retryAcknowledgements();
        retryLifecycleSyncs();
        retryStorageDeletes();
        try (var op = enter(-1, null, null)) {
            refreshPressure();
        }
    }

    /**
     * Retries the durable auto-delete lifecycle barrier after a directory force failure.
     * The rename may already be visible in the page cache, so accepting the consumer and
     * forgetting the failure would leave the fact non-durable until the next unrelated sync.
     */
    void retryLifecycleSyncs() {
        if (logStore == null) return;
        List<QueueState> pending;
        try (var op = enter(-1, null, null)) {
            if (pendingLifecycleSync.isEmpty()) return;
            pending = List.copyOf(pendingLifecycleSync);
        }
        for (QueueState queue : pending) {
            try (var op = enter(-1, null, queue.name)) {
                if (!pendingLifecycleSync.contains(queue)) {
                    continue;
                }
                QueueState live = queues.get(queue.name);
                if (live != queue) {
                    // The automatic removal retired the in-memory queue but its storage
                    // tombstone is not yet durable. Keep retrying the lifecycle barrier
                    // for this generation until the storage cleanup either succeeds or is
                    // superseded; never apply it to a replacement generation.
                    PendingStorageDelete deletion = pendingStorageDeletes.get(queue.name);
                    if (live != null || deletion == null || deletion.generation != queue.generation) {
                        pendingLifecycleSync.remove(queue);
                        continue;
                    }
                } else if (queue.deleted) {
                    pendingLifecycleSync.remove(queue);
                    continue;
                }
                try {
                    writeDisk(() -> logStore.markDurableQueueHadConsumer(queue.name));
                    pendingLifecycleSync.remove(queue);
                } catch (IOException failure) {
                    LOG.warn("durable auto-delete lifecycle retry failed for '{}'", queue.name, failure);
                }
            }
        }
    }

    /**
     * Retries storage cleanup for queue generations that were removed from memory after an
     * automatic lifecycle event. The deletion is serialized by the queue name and checks
     * for a replacement generation before touching the directory. Failures back off; a
     * successful retry resamples storage so tombstones no longer hold global backpressure.
     */
    void retryStorageDeletes() {
        if (logStore == null) return;
        List<PendingStorageDelete> pending;
        try (var op = enter(-1, null, null)) {
            if (pendingStorageDeletes.isEmpty()) return;
            pending = List.copyOf(pendingStorageDeletes.values());
        }
        for (PendingStorageDelete task : pending) {
            if (task.attempts > 0 && System.nanoTime() - task.nextAttemptNanos < 0) continue;
            try (var op = enter(-1, null, task.name)) {
                if (pendingStorageDeletes.get(task.name) != task) continue;
                QueueState live = queues.get(task.name);
                if (live != null) {
                    // A later declaration already completed the old cleanup before opening
                    // its replacement. Never let a delayed task unlink that new generation.
                    if (live.generation != task.generation) {
                        LOG.debug("discarding stale storage cleanup for '{}' after a new declaration",
                                task.name);
                    }
                    pendingStorageDeletes.remove(task.name, task);
                    continue;
                }
                try {
                    writeDisk(() -> logStore.deleteQueue(task.name));
                    pendingStorageDeletes.remove(task.name, task);
                } catch (IOException failure) {
                    task.failed();
                    LOG.warn("storage cleanup retry failed for '{}' (attempt {})",
                            task.name, task.attempts, failure);
                }
                refreshPressure();
            }
        }
    }

    void retryAcknowledgements() {
        List<QueueState> pending;
        try (var op = enter(-1, null, null)) {
            pending = List.copyOf(pendingAckWork);
        }
        for (QueueState queue : pending) {
            try (var op = enter(-1, null, queue.name)) {
                if (!pendingAckWork.contains(queue) || queues.get(queue.name) != queue) continue;
                try {
                    writeDisk(queue.log::retryPendingAcknowledgements);
                    pendingAckWork.remove(queue);
                } catch (IOException failure) {
                    LOG.warn("acknowledgement retry failed for '{}'", queue.name, failure);
                }
                refreshPressure();
            }
        }
    }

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
        batchCount = properties.getConfirmBatchCount();
        deliveryBatchCount = properties.getDeliveryBatchCount();
        batchBytes = Math.min(properties.getConfirmBatchBytes(),
                logStore == null ? 0 : logStore.config().maxBatchBytes());
        batchWait = properties.getConfirmBatchWait().toNanos();
        multipleConfirms = properties.isMultipleConfirms();
        this.maxPendingCapturedBytesPerConnection = logStore == null ? 0
                : (long) logStore.config().maxBatchBytes() - QueueLog.BATCH_HEADER_BYTES;
        this.memoryHighWatermarkBytes = properties.getMemoryHighWatermarkBytes();
        this.memoryLowWatermarkBytes = properties.getMemoryLowWatermarkBytes();
        this.storageHighWatermarkBytes = properties.getStorageHighWatermarkBytes();
        this.storageLowWatermarkBytes = properties.getStorageLowWatermarkBytes();
        long maxHeap = Runtime.getRuntime().maxMemory();
        long heapReserve = maxHeap > 0 ? maxHeap / 8 : 0;
        this.heapTransientGuardBytes = maxHeap > heapReserve ? maxHeap - heapReserve : Long.MAX_VALUE;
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
        if (message.coldEnd != 0) {
            coldDescriptorBytes = Math.addExact(coldDescriptorBytes, message.accountedBytes);
        }
        queue.coldExtra += message.extraMessages();
        retainedMessages = Math.addExact(retainedMessages, 1 + message.extraMessages());
        long accounted = accountedRetainedBytes();
        if (accounted > peakRetainedBytes) {
            peakRetainedBytes = accounted;
        }
    }

    private long accountedRetainedBytes() {
        return safeAdd(retainedBytes, coldReadCacheBytes);
    }

    private void updateColdReadCache(long bytes) {
        if (bytes == coldReadCacheBytes) {
            return;
        }
        coldReadCacheBytes = bytes;
        long accounted = accountedRetainedBytes();
        if (accounted > peakRetainedBytes) {
            peakRetainedBytes = accounted;
        }
        refreshPressure();
    }

    private void release(QueueState queue, Message message) {
        if (queue.retainedBytes < message.accountedBytes || retainedBytes < message.accountedBytes
                || retainedMessages < 1) {
            throw new IllegalStateException("retained-memory accounting underflow for queue " + queue.name);
        }
        if (message.coldEnd != 0
                && (coldDescriptorBytes < message.accountedBytes
                || coldDescriptorBytes < 0)) {
            throw new IllegalStateException("cold-descriptor accounting underflow for queue " + queue.name);
        }
        queue.retainedBytes -= message.accountedBytes;
        if (message == oversizedRead) oversizedRead = null;
        retainedBytes -= message.accountedBytes;
        if (message.coldEnd != 0) {
            coldDescriptorBytes -= message.accountedBytes;
        }
        // Releasing any retained message, including a cold-range descriptor, can make a
        // previously refused cold load fit. Wake waiters so purge/delete progress cannot
        // leave a cold reader parked until some unrelated event.
        current.get().wakeColdReaders = true;
        queue.coldExtra -= message.extraMessages();
        retainedMessages -= 1 + message.extraMessages();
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
    private void linkQueue(long id, String name) {
        var counts = queueReferences.computeIfAbsent(id, ignored -> new LinkedHashMap<>());
        if (counts.merge(name, 1, Integer::sum) == 1) {
            connectionsByQueue.computeIfAbsent(name, ignored -> new LinkedHashSet<>()).add(id);
        }
    }

    private void unlinkQueue(long id, String name) {
        var counts = queueReferences.get(id);
        if (counts.compute(name, (key, count) -> count == 1 ? null : count - 1) != null) return;
        if (counts.isEmpty()) queueReferences.remove(id);
        var ids = connectionsByQueue.get(name);
        ids.remove(id);
        if (ids.isEmpty()) connectionsByQueue.remove(name);
    }

    private void reserveDelivery(ChannelSession session, Consumer consumer, Message message) {
        linkQueue(session.connectionId, message.routingKey);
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
        unlinkQueue(session.connectionId, message.routingKey);
        session.outstandingDeliveryBytes -= amount;
        deliveryOutstandingBytes -= amount;
        // Requeue can restore cold-read eligibility without releasing a resident body.
        if (deliveryOutstandingBytes == 0) current.get().wakeColdReaders = true;
        if (consumer != null) {
            consumer.outstandingDeliveryBytes -= amount;
        }
    }

    private boolean canReserveDeliveryBytes(ChannelSession session, Consumer consumer, Message message) {
        return canReserveDeliveryBytes(session, consumer, message.accountedBytes);
    }

    private boolean canReserveDeliveryBytes(ChannelSession session, Consumer consumer, long bytes) {
        long reserved = consumer == null
                ? session.outstandingDeliveryBytes : consumer.outstandingDeliveryBytes;
        return reserved == 0 || bytes <= memoryHighWatermarkBytes - reserved;
    }

    private long currentStorageBytes() {
        if (logStore == null) {
            return 0;
        }
        long bytes = logStore.retainedLogBytes();
        // Long.MAX_VALUE is the fail-closed pressure sentinel, not an observed size.
        // Recording it as a peak would permanently corrupt resource accounting after
        // a transient inventory failure.
        if (bytes != Long.MAX_VALUE && bytes > peakStorageBytes) {
            peakStorageBytes = bytes;
        }
        return bytes;
    }

    /**
     * Re-evaluates both independent hysteretic watermarks after any operation that can
     * allocate or release message/log bytes, then applies per-connection read state.
     */
    private void refreshPressure() {
        // A queue log can drop its decoded read cache without the broker knowing (segment
        // reclamation, close, explicit cursor release). Re-sample the volatile byte count
        // before evaluating pressure so the retained accounting cannot stay stale.
        QueueLog cursor = coldCursor;
        long sampledCache = cursor == null ? 0 : cursor.readCacheBytes();
        if (sampledCache != coldReadCacheBytes) {
            coldReadCacheBytes = sampledCache;
            long accounted = accountedRetainedBytes();
            if (accounted > peakRetainedBytes) {
                peakRetainedBytes = accounted;
            }
        }
        long storageBytes = currentStorageBytes();
        long memoryBytes = accountedRetainedBytes();
        boolean wasBackpressured = backpressured;
        // Each resource owns its own sticky hysteresis bit. A quantity sitting in the
        // low/high dead band is not a reason to wait for another resource that never hit
        // its high mark (for example durable bytes retained beside a non-durable backlog).
        if (memoryBytes >= memoryHighWatermarkBytes) {
            memoryPressure = true;
        } else if (memoryPressure && memoryBytes <= memoryLowWatermarkBytes) {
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
                            + "storage_high={} reasons={}", memoryBytes, memoryHighWatermarkBytes,
                    storageBytes, storageHighWatermarkBytes,
                    memoryPressure && storagePressure ? "memory+storage"
                            : memoryPressure ? "memory" : "storage");
        } else if (wasBackpressured && !backpressured) {
            backpressured = false;
            pressureExits++;
            LOG.info("MQ_BACKPRESSURE_RELEASED retained_bytes={} memory_low={} storage_bytes={} "
                            + "storage_low={}", memoryBytes, memoryLowWatermarkBytes,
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
        for (var entry : channelsByConnection.entrySet()) {
            boolean publisher = false;
            boolean needsReads = false;
            for (ChannelSession session : entry.getValue()) {
                if (session.released || session.closing) continue;
                publisher |= session.published;
                if (session.pending != null || !session.consumers.isEmpty() || !session.unacked.isEmpty()) {
                    needsReads = true;
                    break;
                }
            }
            long id = entry.getKey();
            if (publisher && !needsReads) {
                if (pausedConnections.add(id)) setConnectionReadsPaused(id, true);
            } else if (pausedConnections.remove(id)) {
                setConnectionReadsPaused(id, false);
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
        for (ChannelSession session : channelsByConnection.getOrDefault(connectionId, Set.of())) {
            session.sink.setReadsPaused(paused);
        }
    }

    BrokerResourceSnapshot resourceSnapshot() {
        try (var operation = enter(-1, null, null)) {
            long storageBytes = currentStorageBytes();
            java.lang.management.MemoryUsage heap = BrokerResourceSnapshot.heap();
            return new BrokerResourceSnapshot(accountedRetainedBytes(), retainedMessages,
                    deliveryOutstandingBytes,
                    storageBytes, memoryHighWatermarkBytes, memoryLowWatermarkBytes,
                    storageHighWatermarkBytes, storageLowWatermarkBytes, peakRetainedBytes,
                    peakDeliveryOutstandingBytes, peakStorageBytes, pressureEntries, pressureExits,
                    backpressured, pausedConnections.size(), heap.getUsed(), heap.getCommitted(),
                    heap.getMax(), assemblingBytes);
        }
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
                long first = log.reclaimedThrough();
                for (AckRange ack : log.acknowledgedRanges()) {
                    recoverRange(queue, first, ack.startInclusive());
                    first = ack.endExclusive();
                }
                recoverRange(queue, first, log.nextSequence());
                // A failed warm probe can leave a complete batch retained by every queue.
                log.releaseReadCursor();
                recovered = queue;
            } catch (IOException failure) {
                throw new IllegalStateException("cannot recover durable queue '"
                        + definition.name() + "'", failure);
            }
            queues.put(definition.name(), recovered);
        }
    }

    private void recoverRange(QueueState queue, long first, long end) throws IOException {
        // One shared warm prefix across all queues; cold runs cost one descriptor per hole.
        long limit = Math.min(1024 * 1024, memoryHighWatermarkBytes);
        while (first < end && retainedBytes < limit) {
            Message message = readMessage(queue, first);
            if (message.accountedBytes + (first + 1 < end ? MESSAGE_ACCOUNTING_OVERHEAD_BYTES : 0)
                    > limit - retainedBytes) break;
            first++;
            queue.ready.addLast(message);
            retain(queue, message);
        }
        if (first < end) {
            Message range = new Message(queue.name, first, end);
            queue.ready.addLast(range);
            retain(queue, range);
        }
    }

    private static Message readMessage(QueueState queue, long sequence) throws IOException {
        MessageContent content = queue.log.read(sequence).orElseThrow(() ->
                new IOException("missing sequence " + sequence + " in " + queue.name)).content();
        return new Message("", queue.name, content.headerPayload(), content.body(),
                queue.log.wasDeliveryAttempted(sequence), sequence);
    }

    // Only one unpriced cold body may be decoded at a time. Wait outside the state lock.
    private final java.util.concurrent.locks.ReentrantLock coldReader = new java.util.concurrent.locks.ReentrantLock();
    // Protected by coldReader. Only the most recently accessed log keeps a batch cursor.
    private volatile QueueLog coldCursor;
    private Message oversizedRead;
    /**
     * A cold queue that repeatedly cannot load because unrelated hot traffic keeps the
     * global in-flight window occupied is allowed one oversized read after this many
     * refusals. The single {@link #oversizedRead} slot keeps that fairness bounded.
     */
    private static final int COLD_STARVATION_SKIPS = 32;

    private Message head(QueueState queue, ChannelSession session, Consumer consumer) {
        Message range = queue.ready.getFirst();
        if (range.coldEnd == 0) return range;
        // The first sequence in a cold range is immutable. Keep just its sizes
        // when a consumer cannot receive it, so other candidates need no disk probe.
        if (range.coldHeaderBytes != 0) {
            if (consumer != null && (long) range.coldHeaderBytes + AmqpConstants.FRAME_OVERHEAD
                    > session.sink.maxFrameSize()) return null;
            long charge = range.loadBytes + (range.extraMessages() == 0 ? range.accountedBytes : 0);
            if (!canReserveDeliveryBytes(session, consumer, charge)) return null;
        }
        if (!coldReadFitsHeap()) {
            if (consumer != null) coldWaiters.add(queue);
            return null;
        }
        boolean budgetExceeded = range.loadBytes
                > memoryHighWatermarkBytes - accountedRetainedBytes() - assemblingBytes;
        boolean slotBusy = oversizedRead != null;
        boolean agedDeliveryBlock = deliveryOutstandingBytes != 0
                && queue.coldSkips >= COLD_STARVATION_SKIPS;
        if ((budgetExceeded && (slotBusy || assemblingBytes != 0
                || (deliveryOutstandingBytes != 0 && !agedDeliveryBlock)))) {
            if (consumer != null) {
                coldWaiters.add(queue);
                // Only a real consumer blocked by capacity ages its queue; basic.get polls
                // and a busy oversized slot must not let clients force the aging timer.
                if (!slotBusy) {
                    queue.coldSkips = Math.min(queue.coldSkips + 1, COLD_STARVATION_SKIPS);
                }
            }
            return null;
        }
        Message loaded;
        try {
            loaded = disk(() -> {
                coldReader.lock();
                // Recheck after waiting for the shared cursor. Reserve the peak under
                // the state lock, then let unrelated queues run during file I/O.
                state.lock();
                try {
                    if (!coldReadFitsHeap()) {
                        if (consumer != null) coldWaiters.add(queue);
                        return null;
                    }
                    coldReadInFlightBytes = coldReadUpperBound();
                } finally {
                    state.unlock();
                }
                if (coldCursor != queue.log) {
                    if (coldCursor != null) coldCursor.releaseReadCursor();
                    coldCursor = queue.log;
                }
                return readMessage(queue, range.logSequence);
            });
        } catch (IOException failure) {
            throw AmqpProtocolException.internalError("cannot read durable queue '" + queue.name + "'");
        } finally {
            // disk() has reacquired state. Publish the cache charge before another
            // reader can take the cursor or another publisher can reserve memory.
            if (coldReader.isHeldByCurrentThread()) {
                coldReadInFlightBytes = 0;
                coldReader.unlock();
                updateColdReadCache(coldCursor == null ? 0 : coldCursor.readCacheBytes());
            }
        }
        if (loaded == null) return null;
        range.coldHeaderBytes = loaded.header.length;
        range.loadBytes = loaded.accountedBytes - (range.extraMessages() == 0 ? range.accountedBytes : 0);
        if (!session.sink.isWritable() || !canReserveDeliveryBytes(session, consumer, loaded)
                || (consumer != null && !headerFits(session, loaded))) return null;
        if (range.loadBytes > memoryHighWatermarkBytes - accountedRetainedBytes() - assemblingBytes) {
            if (oversizedRead != null || assemblingBytes != 0
                    || (deliveryOutstandingBytes != 0 && queue.coldSkips < COLD_STARVATION_SKIPS)) {
                if (consumer != null) {
                    coldWaiters.add(queue);
                    if (oversizedRead == null) {
                        queue.coldSkips = Math.min(queue.coldSkips + 1, COLD_STARVATION_SKIPS);
                    }
                }
                return null;
            }
            oversizedRead = loaded;
        }
        queue.coldSkips = 0;
        queue.ready.removeFirst();
        release(queue, range);
        if (range.logSequence + 1 < range.coldEnd) {
            Message rest = new Message(queue.name, range.logSequence + 1, range.coldEnd);
            queue.ready.addFirst(rest);
            retain(queue, rest);
        }
        queue.ready.addFirst(loaded);
        retain(queue, loaded);
        refreshPressure();
        return loaded;
    }

    private long coldReadUpperBound() {
        // A cold read decodes one stored batch: its payload array and per-frame copies
        // are live together, followed by the body copy of the requested message. Broker
        // batches are bounded by batchBytes plus one maximum message (a single oversized
        // message commits its own batch).
        long frameMax = maxPendingHeaderBytesPerConnection / 2 + AmqpConstants.FRAME_OVERHEAD;
        long maxMessageWire = requiredCapturedFrameBudget(maxMessageBytes, (int) frameMax);
        long maxBatch = safeAdd(batchBytes, maxMessageWire);
        return safeAdd(safeAdd(maxBatch, maxBatch), maxMessageWire);
    }

    private boolean coldReadFitsHeap() {
        if (safeAdd(safeAdd(accountedRetainedBytes(), assemblingBytes), coldReadUpperBound())
                <= heapTransientGuardBytes) {
            return true;
        }
        if (assemblingBytes != 0 || deliveryOutstandingBytes != 0) {
            return false;
        }
        // Allow one progress read when only this queue's cold descriptor and the already
        // decoded read cache are held. The cache is memory already allocated and is
        // released on a cursor switch; counting it here would permanently block progress
        // through a multi-message batch on a small heap.
        return accountedRetainedBytes() - coldReadCacheBytes - coldDescriptorBytes <= 0;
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

    /**
     * Heap charge for the worst instantaneous representation of one completing message.
     * Captured content keeps the original frames, then materializes the retained body and
     * encodes an append batch while those frames are still referenced: three body copies
     * plus the header copies. Non-captured assembly holds blocks and the completed body.
     */
    static long transientContentCharge(long requestedBody, long requestedHeader,
                                       long requestedCaptured, long bodySize, boolean capture) {
        if (!capture) {
            return safeAdd(safeAdd(requestedBody, requestedBody),
                    safeAdd(requestedHeader, requestedHeader));
        }
        long headerCopies = safeAdd(requestedHeader,
                safeAdd(requestedHeader, requestedHeader));
        return safeAdd(safeAdd(requestedCaptured, requestedBody),
                safeAdd(bodySize, headerCopies));
    }

    /** Outbound operations for one logical channel. */
    interface Sink {
        void send(AmqpCommand command);

        void sendContent(byte[] headerPayload, byte[] body);

        boolean isActive();

        default boolean isWritable() { return true; }

        default boolean defer(Runnable task) { return false; }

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

        /**
         * Sends one method frame plus its complete content sequence. The production sink
         * overrides this to keep other threads from inserting a method reply between the
         * delivery method and its HEADER/BODY frames.
         */
        default WriteFence sendDelivery(AmqpCommand command, byte[] headerPayload, byte[] body) {
            return combineWrites(sendTracked(command), sendContentTracked(headerPayload, body));
        }

        default WriteFence sendReturnTracked(BasicReturn returned, byte[] header, byte[] body) {
            return combineWrites(sendTracked(returned), sendContentTracked(header, body));
        }

        private static WriteFence combineWrites(WriteFence method, WriteFence content) {
            return (success, failure) -> observeWrites(method, content, success, failure);
        }

        private static void observeWrites(WriteFence methodWrite, WriteFence contentWrite,
                                          Runnable success, java.util.function.Consumer<Throwable> failure) {
            AtomicInteger remaining = new AtomicInteger(2);
            AtomicBoolean completed = new AtomicBoolean();
            // Success requires both writes. Failure must release the session even
            // if the other write remains blocked indefinitely.
            Runnable completeOne = () -> {
                if (remaining.decrementAndGet() != 0 || !completed.compareAndSet(false, true)) return;
                try {
                    success.run();
                } catch (RuntimeException | Error thrown) {
                    failure.accept(thrown);
                }
            };
            java.util.function.Consumer<Throwable> failedPart = error -> {
                if (completed.compareAndSet(false, true)) failure.accept(error);
            };
            methodWrite.onComplete(completeOne, failedPart);
            contentWrite.onComplete(completeOne, failedPart);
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
        private final LinkedHashMap<Long, PendingNoAck> pendingNoAcks = new LinkedHashMap<>();
        private long nextDeliveryTag = 1;
        private int defaultConsumerPrefetch;
        private int globalPrefetch;
        private int globalOutstanding;
        /** Most recent consumer queue served by the channel-wide window. */
        private QueueState lastGlobalDeliveryQueue;
        /** Most recently declared queue for AMQP's empty-queue-name shorthand. */
        private String lastDeclaredQueue;
        private volatile boolean closing;
        private boolean released;
        private volatile PendingPublish pending;
        private boolean publisherConfirms;
        private final List<PendingPublish> group = new ArrayList<>();
        private QueueState batchQueue;
        private long encodedBytes;
        private volatile GroupTimer timer;
        GroupTimer groupTimer() { return timer; }
        private boolean nacked;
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

        /** True while this channel must retain every inbound content frame for persistence. */
        boolean retainsInboundFrames() {
            return pending != null && pending.captureContent;
        }
    }

    private static final class QueueState {
        private static final java.util.concurrent.atomic.AtomicLong NEXT_GENERATION =
                new java.util.concurrent.atomic.AtomicLong();
        private final String name;
        private final long generation = NEXT_GENERATION.incrementAndGet();
        private final boolean durable;
        private final boolean exclusive;
        private final boolean autoDelete;
        private final Map<String, Object> arguments;
        private final long ownerConnectionId;
        private final QueueLog log;
        private final Deque<Message> ready = new ArrayDeque<>();
        private long coldExtra;
        /** Consecutive refusals to load a cold range; reset once a load succeeds. */
        private int coldSkips;

        private long depth() {
            return ready.size() + coldExtra;
        }
        private final List<Consumer> consumers = new ArrayList<>();
        private int nextConsumer;
        private boolean scheduled;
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
        private long assemblyCharge;
        private boolean captureContent;
        private final List<AmqpFrame> contentFrames = new ArrayList<>();

        private PendingPublish(BasicPublish command, long confirmSequence) {
            this.command = command;
            this.confirmSequence = confirmSequence;
        }

        /** Copies arriving bytes into bounded blocks so one-byte frames retain no one-byte arrays. */
        private void appendBody(byte[] payload, AmqpFrame frame, int size) {
            if (captureContent) {
                // The captured content frames are already the durable and in-memory source
                // for this message. Copying them a second time into block storage roughly
                // doubles the live body during a maximum-size publish.
                receivedBytes += size;
                return;
            }
            int source = 0;
            while (source < size) {
                byte[] block = bodyBlocks.isEmpty() ? null : bodyBlocks.get(bodyBlocks.size() - 1);
                if (block == null || lastBlockUsed == block.length) {
                    int capacity = (int) Math.min(BODY_BLOCK_SIZE,
                            header.bodySize() - allocatedBodyCapacity);
                    block = new byte[capacity];
                    bodyBlocks.add(block);
                    allocatedBodyCapacity += capacity;
                    lastBlockUsed = 0;
                }
                int count = Math.min(size - source, block.length - lastBlockUsed);
                if (frame == null) System.arraycopy(payload, source, block, lastBlockUsed, count);
                else frame.copyPayload(source, block, lastBlockUsed, count);
                lastBlockUsed += count;
                source += count;
            }
            receivedBytes += size;
        }

        private byte[] completedBody() {
            if (receivedBytes == 0) {
                return EMPTY_BODY;
            }
            if (captureContent) {
                if (receivedBytes > Integer.MAX_VALUE) {
                    throw new IllegalStateException("captured body exceeds a single byte array");
                }
                byte[] body = new byte[(int) receivedBytes];
                int offset = 0;
                for (int index = 1; index < contentFrames.size(); index++) {
                    AmqpFrame frame = contentFrames.get(index);
                    int length = frame.payloadSize();
                    if (length > body.length - offset) {
                        throw new IllegalStateException("captured BODY frames exceed the received content size");
                    }
                    frame.copyPayload(0, body, offset, length);
                    offset += length;
                }
                if (offset != body.length) {
                    throw new IllegalStateException("captured BODY frames end before the received content size");
                }
                return body;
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

    private static final class PendingStorageDelete {
        private static final long INITIAL_DELAY_NANOS = 1_000_000_000L;
        private static final long MAX_DELAY_NANOS = 30_000_000_000L;

        private final String name;
        private final long generation;
        private long nextAttemptNanos;
        private int attempts;

        private PendingStorageDelete(String name, long generation) {
            this.name = name;
            this.generation = generation;
        }

        private void failed() {
            attempts++;
            long delay = INITIAL_DELAY_NANOS << Math.min(attempts - 1, 5);
            nextAttemptNanos = System.nanoTime() + Math.min(delay, MAX_DELAY_NANOS);
        }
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

        private final long coldEnd;
        private long loadBytes;
        private int coldHeaderBytes;

        private Message(String queue, long first, long end) {
            exchange = "";
            routingKey = queue;
            header = body = EMPTY_BODY;
            redelivered = false;
            accountedBytes = MESSAGE_ACCOUNTING_OVERHEAD_BYTES;
            logSequence = first;
            coldEnd = end;
        }

        private long extraMessages() {
            return coldEnd == 0 ? 0 : coldEnd - logSequence - 1;
        }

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
            coldEnd = 0;
        }

        private Message redelivered() {
            return new Message(exchange, routingKey, header, body, true, logSequence);
        }
    }

    ChannelSession openChannel(long connectionId, int channel, Sink sink) {
        try (var operation = enter(connectionId, null, null)) {
            ChannelSession session = new ChannelSession(connectionId, channel, Objects.requireNonNull(sink));
            channelsByConnection.computeIfAbsent(connectionId, ignored -> new LinkedHashSet<>()).add(session);
            return session;
        }
    }

    private void removeChannel(ChannelSession session) {
        var siblings = channelsByConnection.get(session.connectionId);
        if (siblings == null || !siblings.remove(session)) return;
        if (siblings.isEmpty()) {
            channelsByConnection.remove(session.connectionId);
            if (pausedConnections.remove(session.connectionId)) {
                // No surviving session remains through which refreshFlowControl() could
                // deliver a resume. Clear the connection-level read pause directly so a
                // later channel.open on the same TCP connection is not left suspended.
                session.sink.setReadsPaused(false);
            }
        }
    }

    void forgetChannel(ChannelSession session) {
        try (var operation = enter(session.connectionId, session, null)) {
            removeChannel(session);
            refreshFlowControl();
        }
    }

    /** Release consumers, pending content and unacked deliveries before sending channel.close. */
    void releaseChannel(ChannelSession session) {
        try (var operation = enter(session.connectionId, session, null)) {
            releaseChannel(session, true);
        }
    }

    private void releaseChannel(ChannelSession session, boolean pumpAfterRelease) {
        if (session.released) {
            return;
        }
        current.get().reserve();
        session.closing = true;
        session.released = true;
        clearGroup(session);
        releasePendingReservation(session, session.pending);
        session.pending = null;
        Set<QueueState> affected = new LinkedHashSet<>();

        for (Consumer consumer : new ArrayList<>(session.consumers.values())) {
            detachConsumer(session, consumer);
            affected.add(consumer.queue);
        }
        session.consumers.clear();

        requeueOutstanding(session, affected);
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
    void connectionClosed(long connectionId) {
        try (var operation = enter(connectionId, null, null)) {
            operation.reserve();
            List<ChannelSession> owned = List.copyOf(channelsByConnection.getOrDefault(connectionId, Set.of()));
            for (ChannelSession session : owned) session.closing = true;
            for (ChannelSession session : owned) {
                try {
                    releaseChannel(session);
                } catch (RuntimeException failure) {
                    LOG.warn("failed to release a channel while closing connection; continuing cleanup", failure);
                } finally {
                    removeChannel(session);
                }
            }
            for (String name : List.copyOf(exclusiveQueues.getOrDefault(connectionId, Set.of()))) {
                QueueState queue = queues.get(name);
                if (queue != null && queue.exclusive && queue.ownerConnectionId == connectionId) {
                    IOException storageFailure = removeQueue(queue, false);
                    if (storageFailure != null) {
                        LOG.warn("failed to remove storage for exclusive queue '{}'", queue.name, storageFailure);
                    }
                }
            }
            pausedConnections.remove(connectionId);
        }
    }

    Declaration declare(ChannelSession session, QueueDeclare command) {
        try (var operation = enter(session.connectionId, session, command.queue())) {
            requireLive(session);
            requireTicket(session, command.ticket(), command.method());
            // Allow opaque metadata and legacy declaration tags only.
            if (command.arguments().keySet().stream().anyMatch(key -> !key.startsWith("x-meta-")
                    && !Set.of("x-test", "x-tag", "x-t08-role").contains(key))) {
                throw AmqpProtocolException.notImplemented("unsupported queue arguments",
                        command.method().classId(), command.method().methodId());
            }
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
                if (pendingStorageDeletes.containsKey(name)) {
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
                        String declared = name;
                        current.get().names.add(declared);
                        log = disk(() -> logStore.openDurableQueue(new QueueDefinition(declared,
                                command.exclusive(), command.autoDelete(), command.arguments())));
                    } catch (IOException failure) {
                        throw AmqpProtocolException.internalError(
                                "cannot open durable queue log for '" + name + "'");
                    }
                }
                queue = new QueueState(name, command.durable(), command.exclusive(), command.autoDelete(),
                        command.arguments(), owner, log);
                queues.put(name, queue);
                if (queue.exclusive) exclusiveQueues.computeIfAbsent(owner, key -> new LinkedHashSet<>()).add(name);
                session.lastDeclaredQueue = name;
                // openQueue may have completed an interrupted tombstone cleanup (or this
                // declaration may have completed it above), which can lower real disk usage.
                refreshPressure();
                return new Declaration(name, 0, 0);
            }
            requireQueueAccess(session, queue, command.method());
            if (command.passive()) {
                session.lastDeclaredQueue = name;
                return new Declaration(name, queue.depth(), queue.consumers.size());
            }
            if (queue.durable != command.durable()
                    || queue.exclusive != command.exclusive()
                    || queue.autoDelete != command.autoDelete()
                    || !AmqpCommandCodec.fieldTableEquals(queue.arguments, command.arguments())) {
                throw AmqpChannelException.preconditionFailed(
                        "inequivalent declaration for queue '" + name + "' in vhost '/'",
                        session.channel, command.method());
            }
            session.lastDeclaredQueue = name;
            return new Declaration(name, queue.depth(), queue.consumers.size());
        }
    }

    long purge(ChannelSession session, QueuePurge command) {
        try (var operation = enter(session.connectionId, session, command.queue())) {
            requireLive(session);
            requireTicket(session, command.ticket(), command.method());
            String name = resolveQueueName(session, command.queue(), command.method());
            QueueState queue = requireQueue(session, name, command.method());
            long count = queue.depth();
            List<AckRange> ranges = new ArrayList<>();
            // Fold contiguous ready records in one pass. Requeues can move
            // backwards and outstanding deliveries leave gaps that must survive.
            long start = -1;
            long end = -1;
            for (Message message : queue.ready) {
                if (message.logSequence < 0) continue;
                if (message.logSequence != end) {
                    if (start >= 0) ranges.add(new AckRange(start, end));
                    start = message.logSequence;
                }
                end = message.coldEnd == 0 ? message.logSequence + 1 : message.coldEnd;
            }
            if (start >= 0) ranges.add(new AckRange(start, end));
            if (queue.log != null && !ranges.isEmpty()) {
                try {
                    writeDisk(() -> queue.log.purgeRanges(ranges));
                } catch (QueueLog.PurgeInstalledException installed) {
                    pendingAckWork.add(queue);
                    while (!queue.ready.isEmpty()) release(queue, queue.ready.removeFirst());
                    LOG.warn("Purge installed but sync or cleanup failed for {}", name, installed);
                    refreshPressure();
                    throw AmqpProtocolException.internalError("purge installed, durability uncertain for " + name);
                } catch (IOException failure) {
                    refreshPressure();
                    throw AmqpProtocolException.internalError("cannot persist purge of " + queue.name);
                }
            }
            while (!queue.ready.isEmpty()) release(queue, queue.ready.removeFirst());
            refreshPressure();
            return count;
        }
    }

    long delete(ChannelSession session, QueueDelete command) {
        try (var operation = enter(session.connectionId, session, command.queue())) {
            requireLive(session);
            requireTicket(session, command.ticket(), command.method());
            String name = resolveQueueName(session, command.queue(), command.method());
            QueueState queue = queues.get(name);
            if (queue == null) {
                // RabbitMQ makes queue.delete idempotent: deleting an absent named queue succeeds.
                if (logStore != null) {
                    try {
                        writeDisk(() -> logStore.deleteQueue(name));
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
            long count = queue.depth();
            IOException storageFailure = removeQueue(queue, true);
            if (storageFailure != null) {
                throw AmqpProtocolException.internalError(
                        "cannot remove durable queue log for '" + queue.name + "'");
            }
            refreshPressure();
            return count;
        }
    }

    void qos(ChannelSession session, BasicQos command) {
        try (var operation = enter(session.connectionId, session, null)) {
            requireLive(session);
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
    }

    /** Enables one-based publisher confirms for subsequent publishes on this channel. */
    void confirmSelect(ChannelSession session, ConfirmSelect command) {
        try (var operation = enter(session.connectionId, session, null)) {
            requireLive(session);
            session.publisherConfirms = true;
            if (!command.noWait()) {
                session.sink.send(new ConfirmSelectOk(session.channel));
            }
        }
    }

    void consume(ChannelSession session, BasicConsume command) {
        try (var operation = enter(session.connectionId, session, command.queue())) {
            requireLive(session);
            requireTicket(session, command.ticket(), command.method());
            String name = resolveQueueName(session, command.queue(), command.method());
            QueueState queue = requireQueue(session, name, command.method());
            if (command.noLocal() || !command.arguments().isEmpty()) {
                throw AmqpProtocolException.notImplemented("no-local and consumer arguments are unsupported",
                        command.method().classId(), command.method().methodId());
            }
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
            linkQueue(session.connectionId, queue.name);
            if (queue.log != null && queue.autoDelete && !queue.hadConsumer) {
                try {
                    writeDisk(() -> logStore.markDurableQueueHadConsumer(queue.name));
                } catch (IOException failure) {
                    boolean persisted;
                    try {
                        persisted = disk(() -> logStore.durableQueueHadConsumer(queue.name));
                    } catch (IOException rereadFailure) {
                        failure.addSuppressed(rereadFailure);
                        persisted = false;
                    }
                    if (!persisted) {
                        detachConsumer(session, consumer);
                        throw AmqpProtocolException.internalError(
                                "cannot persist durable auto-delete lifecycle for queue '" + queue.name + "'");
                    }
                    // The atomic rename became visible before a later force failed. The fact
                    // is present in the durable file image; keep the accepted consumer rather
                    // than rolling back only the in-memory side.
                    LOG.warn("durable auto-delete lifecycle for queue '{}' is visible after an I/O error",
                            queue.name, failure);
                    pendingLifecycleSync.add(queue);
                }
            }
            queue.hadConsumer = true;
            if (!command.noWait()) {
                session.sink.send(new BasicConsumeOk(session.channel, tag));
            }
            refreshFlowControl();
            pump(queue);
        }
    }

    void cancel(ChannelSession session, BasicCancel command) {
        try (var operation = enter(session.connectionId, session, null)) {
            requireLive(session);
            operation.reserve();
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
    }

    void publishStart(ChannelSession session, BasicPublish command) {
        try (var operation = enter(session.connectionId, session, null)) {
            requireLive(session);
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
            if (backpressured || safeAdd(accountedRetainedBytes(), assemblingBytes)
                    >= memoryHighWatermarkBytes) {
                throw AmqpProtocolException.resourceError(
                        "broker backpressure is active; refusing basic.publish until capacity is available",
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
            session.pending.assemblyCharge = MESSAGE_ACCOUNTING_OVERHEAD_BYTES;
            assemblingBytes += MESSAGE_ACCOUNTING_OVERHEAD_BYTES;
        }
    }

    void receiveHeader(ChannelSession session, AmqpContentHeader header) {
        try (var operation = enter(session.connectionId, session, null)) {
            requireLive(session);
            PendingPublish pending = session.pending;
            if (pending == null || pending.header != null) {
                throw AmqpProtocolException.unexpectedFrame("Unexpected content HEADER", 0, 0);
            }
            if (header.bodySize() > maxMessageBytes) {
                // The frames are well formed; the message simply exceeds a server policy
                // limit. Reject only this channel instead of tearing down every channel
                // (and consumer) on the publisher's TCP connection.
                throw AmqpChannelException.preconditionFailed("Content body size " + header.bodySize()
                                + " exceeds mq.amqp.max-message-size " + maxMessageBytes,
                        session.channel, AmqpMethod.BASIC_PUBLISH);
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
            if (!session.group.isEmpty() && (!capture || used.bodyBytes + requestedBody > maxPendingBodyBytesPerConnection
                    || used.headerBytes + requestedHeader > maxPendingHeaderBytesPerConnection
                    || used.capturedBytes + requestedCaptured > maxPendingCapturedBytesPerConnection)) {
                commitGroup(session);
                used = pendingByConnection.get(session.connectionId);
            }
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
            // The first message crossing the limit may finish. Its full declared body
            // and captured payload are charged before allocating any body blocks.
            if (accountedRetainedBytes() + assemblingBytes - pending.assemblyCharge
                    >= memoryHighWatermarkBytes) {
                throw AmqpProtocolException.resourceError("global in-flight content budget exceeded", 60, 40);
            }
            // A completing message briefly owns both its assembly blocks/captured frames
            // and the contiguous body retained afterwards. Reject before allocating those
            // copies if the accounted retained data plus the worst transient copy could
            // consume the JVM heap (leaving one eighth as runtime/GC headroom). This guard
            // is independent of the configurable watermark, which may intentionally be
            // close to or above the heap for a high-capacity host.
            long inFlightForOthers = assemblingBytes - pending.assemblyCharge;
            long worstCaptured = requestedCaptured;
            if (capture) {
                long smallestPayload = AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
                long bodyFrames = header.bodySize() == 0 ? 0
                        : (header.bodySize() + smallestPayload - 1) / smallestPayload
                                + EXTRA_CAPTURED_BODY_FRAMES;
                long capturedFrames = safeAdd(safeAdd(requestedCaptured, header.bodySize()),
                        bodyFrames * (AmqpConstants.FRAME_OVERHEAD + CAPTURED_FRAME_OVERHEAD_BYTES));
                worstCaptured = Math.max(worstCaptured, capturedFrames);
            }
            long transientCharge = transientContentCharge(requestedBody, requestedHeader,
                    worstCaptured, header.bodySize(), capture);
            long projectedPeak = safeAdd(safeAdd(safeAdd(accountedRetainedBytes(), inFlightForOthers),
                    transientCharge), coldReadInFlightBytes);
            if (projectedPeak > heapTransientGuardBytes) {
                throw AmqpProtocolException.resourceError(
                        "heap transient budget exceeded for content message", 60, 40);
            }
            long contentCharge = requestedBody + requestedHeader + requestedCaptured + (capture ? header.bodySize() : 0);
            pending.assemblyCharge += contentCharge;
            assemblingBytes += contentCharge;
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
                pending.contentFrames.add(AmqpFrame.fromOwnedPayload(
                        AmqpFrameType.HEADER, session.channel, header.rawPayload()));
            }
            if (header.bodySize() == 0) {
                finishPublish(session);
            }
        }
    }

    void receiveBody(ChannelSession session, byte[] payload) {
        receiveBody(session, payload, null, payload.length);
    }

    void receiveBodyFrame(ChannelSession session, AmqpFrame frame) {
        if (frame.type() != AmqpFrameType.BODY || frame.channel() != session.channel) {
            throw new IllegalArgumentException("expected body on session channel");
        }
        receiveBody(session, null, frame, frame.payloadSize());
    }

    private void receiveBody(ChannelSession session, byte[] payload, AmqpFrame frame, int size) {
        try (var operation = enter(session.connectionId, session, null)) {
            requireLive(session);
            PendingPublish pending = session.pending;
            if (pending == null || pending.header == null) {
                throw AmqpProtocolException.unexpectedFrame("BODY arrived before a content HEADER", 0, 0);
            }
            long remaining = pending.header.bodySize() - pending.receivedBytes;
            if (size > remaining) {
                throw FrameProtocolException.frameError("BODY payload " + size
                        + " exceeds the remaining content size " + remaining);
            }
            if (pending.captureContent) {
                long requestedCaptured = (long) size + AmqpConstants.FRAME_OVERHEAD
                        + CAPTURED_FRAME_OVERHEAD_BYTES;
                PendingBudget used = pendingByConnection.get(session.connectionId);
                if (!session.group.isEmpty()
                        && used.capturedBytes + requestedCaptured > maxPendingCapturedBytesPerConnection) {
                    commitGroup(session);
                }
                long usedCaptured = used == null ? 0 : used.capturedBytes;
                if (used == null || requestedCaptured > maxPendingCapturedBytesPerConnection - usedCaptured) {
                    throw AmqpProtocolException.resourceError(
                            "connection in-flight retained-frame budget exceeded: " + usedCaptured + "+"
                                    + requestedCaptured + " bytes (limit " + maxPendingCapturedBytesPerConnection
                                    + ")", pending.command.method().classId(),
                            pending.command.method().methodId());
                }
                long overhead = requestedCaptured - size;
                // Allow the message the header frame it actually sent plus the normal
                // frame overhead of the minimum number of BODY frames needed to carry its
                // declared body. Empty or tiny fragments cannot multiply frame objects
                // beyond that count, and the allowance is enforced regardless of the
                // memory watermark.
                long smallestPayload = AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
                long minimalBodyFrames = pending.header.bodySize() == 0 ? 0
                        : (pending.header.bodySize() + smallestPayload - 1) / smallestPayload;
                long allowedBodyFrames = pending.header.bodySize() == 0 ? 0
                        : minimalBodyFrames + EXTRA_CAPTURED_BODY_FRAMES;
                long frameAllowance = (long) pending.header.rawPayloadSize()
                        + AmqpConstants.FRAME_OVERHEAD + CAPTURED_FRAME_OVERHEAD_BYTES
                        + allowedBodyFrames * (AmqpConstants.FRAME_OVERHEAD + CAPTURED_FRAME_OVERHEAD_BYTES);
                // Enforce the normal frame allowance even below the memory watermark:
                // empty/small BODY frames can otherwise multiply captured frame objects
                // without bound (only this per-message allowance limits their count).
                if (pending.reservedCapturedBytes - pending.receivedBytes + overhead > frameAllowance) {
                    throw AmqpProtocolException.resourceError("global in-flight captured frame budget exceeded", 60, 40);
                }
                used.capturedBytes += requestedCaptured;
                pending.assemblyCharge += overhead;
                assemblingBytes += overhead;
                pending.reservedCapturedBytes += requestedCaptured;
                pending.contentFrames.add(frame != null ? frame : new AmqpFrame(AmqpFrameType.BODY, session.channel, payload));
            }
            if (size > 0) {
                pending.appendBody(payload, frame, size);
            }
            if (pending.receivedBytes == pending.header.bodySize()) {
                finishPublish(session);
            }
        }
    }

    private void finishPublish(ChannelSession session) {
        PendingPublish pending = session.pending;
        if (batchCount > 1 && pending.captureContent && pending.confirmSequence >= 0) {
            QueueState target = queues.get(pending.command.routingKey());
                long bytes = pending.contentFrames.stream().mapToLong(AmqpFrame::wireSize).sum();
                long candidateBytes = session.encodedBytes + bytes;
                // writeGroup materializes every captured body and the encoded batch at
                // once (roughly two more copies of the group's body bytes on top of the
                // captured frames and assembly charge already counted). Flush the current
                // group before adding a message that would push that transient over the
                // heap guard.
                long groupPeak = safeAdd(safeAdd(accountedRetainedBytes(), assemblingBytes),
                        safeAdd(candidateBytes, candidateBytes));
                if (!session.group.isEmpty() && groupPeak > heapTransientGuardBytes) {
                    commitGroup(session);
                }
                if (!session.group.isEmpty() && (target != session.batchQueue
                    || session.encodedBytes + bytes > batchBytes || System.nanoTime() - session.timer.deadline() >= 0)) {
                commitGroup(session);
            }
            if (target != null && target.log != null && !backpressured && !session.released) {
                if (session.group.isEmpty()) {
                    session.batchQueue = target;
                    session.timer = new GroupTimer(target.name, System.nanoTime() + batchWait);
                }
                session.group.add(pending);
                session.pending = null;
                session.encodedBytes += bytes;
                if (session.group.size() >= batchCount || session.encodedBytes >= batchBytes
                        || safeAdd(accountedRetainedBytes(), assemblingBytes)
                        >= memoryHighWatermarkBytes) commitGroup(session);
                return;
            }
        }
        commitGroup(session);
        session.pending = null;
        try {
            publishCompleted(session, pending);
        } finally {
            releasePendingReservation(session, pending);
            refreshFlowControl();
        }
    }

    private void publishCompleted(ChannelSession session, PendingPublish pending) {
        BasicPublish command = pending.command;
        long confirmSequence = pending.confirmSequence;
        QueueState queue = queues.get(command.routingKey());
        if (queue == null) {
            if (command.mandatory()) {
                if (!session.sink.isWritable()) {
                    throw AmqpProtocolException.resourceError("return write window exhausted", 60, 40);
                }
                BasicReturn returned = new BasicReturn(session.channel, AmqpConstants.REPLY_NO_ROUTE,
                        NO_ROUTE_TEXT, "", command.routingKey());
                try {
                    session.sink.sendReturnTracked(returned, pending.header.rawPayload(),
                                    pending.completedBody())
                            .onComplete(() -> {
                                try (var op = enter(session.connectionId, session, null)) {
                                    confirmPublished(session, confirmSequence);
                                }
                            }, failure -> failSession(session, failure));
                } catch (RuntimeException failure) {
                    failSession(session, failure);
                }
                return;
            }
            confirmPublished(session, confirmSequence);
            return;
        }
        // Publishing routes through an exchange and does not acquire queue ownership:
        // other connections must be able to reply to an exclusive reply-to queue.
        long logSequence = -1;
        boolean confirmSelected = confirmSequence >= 0;
        if (confirmSelected && queue.durable && pending.header.isPersistent() && queue.log == null) {
            // An in-memory broker cannot make a durable publication durable. A positive
            // publisher confirm is a persistence promise here, so refuse it rather than
            // acknowledging a copy that a restart would lose.
            session.nacked = true;
            session.sink.send(new BasicNack(session.channel, confirmSequence, false, false));
            return;
        }
        byte[][] completedBody = new byte[1][];
        if (queue.log != null && pending.captureContent) {
            try {
                logSequence = disk(() -> {
                    // Materializing the captured BODY frames is a full-message copy. Keep it
                    // outside the broker-wide state lock while the operation reservation is
                    // still active, alongside the log append it belongs to.
                    completedBody[0] = pending.completedBody();
                    return queue.log.append(new MessageContent(pending.contentFrames));
                });
                if (confirmSelected) {
                    // A positive publisher confirm is a durability boundary, not merely a
                    // successful FileChannel.write: the data and a new segment's POSIX
                    // directory entry must both be forced before the ack is emitted.
                    writeDisk(() -> queue.log.commitDurablePublication());
                }
            } catch (IOException failure) {
                if (logSequence >= 0) {
                    // The append already assigned a sequence. Keep the live ready queue
                    // consistent with the log, but do not positively confirm it. The
                    // connection error makes the publisher's outcome explicitly uncertain.
                    Message uncertain = new Message(command.exchange(), command.routingKey(),
                            pending.header.rawPayload(),
                            completedBody[0] != null ? completedBody[0] : pending.completedBody(),
                            false, logSequence);
                    queue.ready.addLast(uncertain);
                    retain(queue, uncertain);
                    refreshPressure();
                    pump(queue);
                }
                throw AmqpProtocolException.internalError(
                        "cannot append persistent message to durable queue '" + queue.name + "'");
            }
        }
        Message message = new Message(command.exchange(), command.routingKey(),
                pending.header.rawPayload(),
                completedBody[0] != null ? completedBody[0] : pending.completedBody(),
                false, logSequence);
        queue.ready.addLast(message);
        retain(queue, message);
        refreshPressure();
        confirmPublished(session, confirmSequence);
        pump(queue);
    }

    // The connection worker serializes the timer with inbound methods. Queue and
    // session identity must still be checked after another connection ran meanwhile.
    void flushGroup(ChannelSession session) {
        try (var operation = enter(session.connectionId, session, null)) {
            commitGroup(session);
        }
    }

    record GroupTimer(String route, long deadline) {}

    private record GroupAppended(long firstSequence, List<byte[]> bodies) {}

    private void clearGroup(ChannelSession session) {
        for (PendingPublish item : session.group) releasePendingReservation(session, item);
        session.group.clear();
        session.batchQueue = null;
        session.encodedBytes = 0;
        session.timer = null;
    }

    private void commitGroup(ChannelSession session) {
        if (session.group.isEmpty()) return;
        QueueState queue = session.batchQueue;
        List<PendingPublish> items = List.copyOf(session.group);
        session.group.clear();
        session.batchQueue = null;
        session.encodedBytes = 0;
        session.timer = null;
        try {
            writeGroup(session, queue, items);
        } finally {
            for (PendingPublish item : items) releasePendingReservation(session, item);
        }
    }

    private void writeGroup(ChannelSession session, QueueState queue, List<PendingPublish> items) {
        if (session.released || session.closing || !session.sink.isActive()) return;
        if (queue.deleted || queues.get(queue.name) != queue) {
            // The queue generation disappeared while the confirm batch waited. Never
            // write into a replacement generation, but keep the publisher connection
            // healthy and answer every held publish with an explicit negative confirm.
            nackGroup(session, items);
            return;
        }
        long first = -1;
        IOException failure = null;
        GroupAppended appended = null;
        try {
            appended = disk(() -> {
                List<byte[]> bodies = new ArrayList<>(items.size());
                for (PendingPublish item : items) {
                    bodies.add(item.completedBody());
                }
                long groupFirst = queue.log.appendBatch(items.stream()
                        .map(item -> new MessageContent(item.contentFrames)).toList());
                return new GroupAppended(groupFirst, bodies);
            });
            first = appended.firstSequence();
            writeDisk(queue.log::commitDurablePublication);
        } catch (IOException error) {
            failure = error;
        }
        // Once assigned, sequences remain live even on an uncertain checkpoint.
        if (first >= 0) {
            long sequence = first;
            int bodyIndex = 0;
            for (PendingPublish item : items) {
                Message message = new Message(item.command.exchange(), queue.name,
                        item.header.rawPayload(), appended.bodies().get(bodyIndex++),
                        false, sequence++);
                queue.ready.addLast(message);
                retain(queue, message);
            }
            refreshPressure();
        }
        if (failure == null && !session.released && !session.closing && session.sink.isActive()) {
            if (multipleConfirms && !session.nacked && items.size() > 1) {
                session.sink.send(new BasicAck(session.channel, items.getLast().confirmSequence, true));
            } else {
                for (PendingPublish item : items) confirmPublished(session, item.confirmSequence);
            }
        }
        if (first >= 0) pump(queue);
        if (failure != null) {
            LOG.warn("group commit failed for queue={}", queue.name, failure);
            throw AmqpProtocolException.internalError(
                    "cannot commit persistent messages to durable queue '" + queue.name + "'");
        }
    }

    private static void nackGroup(ChannelSession session, List<PendingPublish> items) {
        session.nacked = true;
        for (PendingPublish item : items) {
            if (item.confirmSequence >= 0) {
                session.sink.send(new BasicNack(session.channel, item.confirmSequence, false, false));
            }
        }
    }

    private static void confirmPublished(ChannelSession session, long confirmSequence) {
        if (confirmSequence >= 0 && !session.released && !session.closing && session.sink.isActive()) {
            session.sink.send(new BasicAck(session.channel, confirmSequence, false));
        }
    }

    private static long reservedBodyBytes(long bodySize) {
        long blocks = (bodySize + BODY_BLOCK_SIZE - 1) / BODY_BLOCK_SIZE;
        return bodySize + blocks * BODY_BLOCK_OVERHEAD_BYTES;
    }

    private static long safeAdd(long left, long right) {
        if (right > 0 && left > Long.MAX_VALUE - right) return Long.MAX_VALUE;
        if (right < 0 && left < Long.MIN_VALUE - right) return Long.MIN_VALUE;
        return left + right;
    }

    private void releasePendingReservation(ChannelSession session, PendingPublish pending) {
        if (pending == null || pending.assemblyCharge == 0) return;
        assemblingBytes -= pending.assemblyCharge;
        pending.assemblyCharge = 0;
        current.get().wakeColdReaders = true;
        if (pending.header == null) return;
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

    void basicGet(ChannelSession session, BasicGet command) {
        try (var operation = enter(session.connectionId, session, command.queue())) {
            requireLive(session);
            requireTicket(session, command.ticket(), command.method());
            String name = resolveQueueName(session, command.queue(), command.method());
            QueueState queue = requireQueue(session, name, command.method());
            if (queue.ready.isEmpty()) {
                session.sink.send(new BasicGetEmpty(session.channel, ""));
                return;
            }
            Message message = session.sink.isWritable() ? head(queue, session, null) : null;
            if (message == null || !canReserveDeliveryBytes(session, null, message)) {
                // A pull that cannot currently be admitted is answered with an empty get,
                // exactly like a momentarily empty queue, so the client can retry instead
                // of losing its whole TCP connection (and every channel's consumers).
                session.sink.send(new BasicGetEmpty(session.channel, ""));
                return;
            }
            queue.ready.removeFirst();
            if (!headerFits(session, message)) {
                restoreUndelivered(queue, message);
                throw AmqpProtocolException.frameError(
                        "message content header exceeds negotiated frame-max " + session.sink.maxFrameSize(),
                        command.method().classId(), command.method().methodId());
            }
            long tag;
            try {
                tag = allocateDeliveryTag(session);
                recordDeliveryAttempt(queue, message);
            } catch (RuntimeException failure) {
                restoreUndelivered(queue, message);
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
            if (!command.noAck() && pausedConnections.contains(session.connectionId)) refreshFlowControl();
            WriteFence delivery;
            try {
                delivery = session.sink.sendDelivery(new BasicGetOk(session.channel, tag,
                        message.redelivered, message.exchange, message.routingKey, queue.depth()),
                        message.header, message.body);
            } catch (RuntimeException failure) {
                failSession(session, failure);
                return;
            }
            delivery.onComplete(
                    () -> {
                        if (pendingNoAck != null) {
                            completeNoAckDelivery(session, pendingNoAck);
                        }
                    },
                    failure -> failSession(session, failure));
            // Removing the head can unblock a push consumer that was skipped because its
            // negotiated frame-max cannot encode that message's header. Do not wait for an
            // unrelated settlement or queue event to resume eligible consumers.
            pump(queue);
        }
    }

    void ack(ChannelSession session, BasicAck command) {
        try (var operation = enter(session.connectionId, session, null)) {
            requireLive(session);
            settle(session, command.deliveryTag(), command.multiple(), false, command.method());
        }
    }

    void nack(ChannelSession session, BasicNack command) {
        try (var operation = enter(session.connectionId, session, null)) {
            requireLive(session);
            settle(session, command.deliveryTag(), command.multiple(), command.requeue(), command.method());
        }
    }

    void reject(ChannelSession session, BasicReject command) {
        try (var operation = enter(session.connectionId, session, null)) {
            requireLive(session);
            settle(session, command.deliveryTag(), false, command.requeue(), command.method());
        }
    }

    private void settle(ChannelSession session, long deliveryTag, boolean multiple, boolean shouldRequeue,
                        AmqpMethod method) {
        List<Unacked> selected = selectUnacked(session, deliveryTag, multiple, method);
        Set<QueueState> affected = new LinkedHashSet<>();
        current.get().reserve();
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
        if (!selected.isEmpty()) {
            pumpAfterSettlement(session, selected.getLast().queue, affected);
            if (shouldRequeue && session.globalPrefetch > 0) {
                // The shared-window rotation may legitimately fill the settling
                // connection first. Requeued queues must still be offered to every other
                // eligible consumer, whose own prefetch window decides whether it takes one.
                pumpAffected(affected);
            }
        }
    }

    /**
     * Persists terminal settlements by queue. Acknowledgement state is side-car storage:
     * a failed checkpoint is retried by maintenance or a later acknowledgement/append/close and can only
     * cause a duplicate redelivery after a crash, never loss of an acknowledged message.
     */
    private void acknowledgeSettled(List<Unacked> settled) {
        if (settled.size() == 1) {
            Unacked item = settled.getFirst();
            if (!item.queue.deleted && queues.get(item.queue.name) == item.queue) {
                acknowledgeImmediately(item.queue, item.message);
            }
            return;
        }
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
            persistAcknowledgements(entry.getKey(), sequences);
        }
    }

    private void acknowledgeImmediately(QueueState queue, Message message) {
        if (queue.log != null && message.logSequence >= 0) {
            persistAcknowledgements(queue, new long[]{message.logSequence});
        }
    }

    private void persistAcknowledgements(QueueState queue, long[] sequences) {
        try {
            writeDisk(() -> queue.log.acknowledgeAll(sequences));
            // An incremental ACK may leave a previous segment unlink pending.
            // Only a full maintenance pass can clear a previously scheduled retry.
        } catch (IOException failure) {
            pendingAckWork.add(queue);
            LOG.warn("failed to persist {} acknowledgement(s) for '{}'; retry scheduled",
                    sequences.length, queue.name, failure);
        }
    }

    /**
     * A settled delivery frees a slot in the channel-wide window, which may unblock any
     * consumer on this channel regardless of which queue supplied the message. Start after
     * the settled delivery's queue and rotate on each delivery so a busy queue cannot take
     * every freed slot before another backlogged queue gets a turn.
     */
    private void pumpAfterSettlement(ChannelSession session, QueueState anchor,
                                     Set<QueueState> affected) {
        if (session.globalPrefetch == 0) {
            pumpAffected(affected);
            return;
        }
        Set<QueueState> candidates = new LinkedHashSet<>();
        for (Consumer consumer : session.consumers.values()) {
            candidates.add(consumer.queue);
        }
        // A cancelled consumer may have left requeued messages for other
        // connections. Ensure those queues also receive a normal pump.
        for (QueueState queue : affected) {
            if (!candidates.contains(queue)) pump(queue);
        }
        List<QueueState> queues = new ArrayList<>(candidates);
        if (queues.isEmpty()) {
            return;
        }
        // Remember where the last shared-window delivery went. The settled delivery may
        // belong to a queue that no longer has a consumer (cancelled consumer or deleted
        // queue); anchoring on it would reset every settlement to the first queue.
        int cursor = queues.indexOf(session.lastGlobalDeliveryQueue);
        if (cursor < 0) {
            cursor = queues.indexOf(anchor);
        }
        int start = cursor < 0 ? 0 : (cursor + 1) % queues.size();
        while (session.globalOutstanding < session.globalPrefetch) {
            if (current.get().exhausted() && session.sink.defer(() -> {
                try (var operation = enter(session.connectionId, session, null)) {
                    // Cancel/delete can detach a queue before this task runs. Only
                    // current consumers are covered by this connection reservation.
                    if (!session.released && session.globalPrefetch > 0) {
                        pumpAfterSettlement(session, anchor, Set.of());
                    }
                }
            })) return;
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

    void writable(ChannelSession session) {
        try (var operation = enter(session.connectionId, session, null)) {
            if (session.released || session.closing) return;
            pumpAffected(session.consumers.values().stream().map(c -> c.queue).toList());
        }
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
        Operation op = current.get();
        Set<QueueState> deferredPumps = op.deferredPumps;
        deferredPumps.addAll(seeds);
        if (op.pumping) {
            return;
        }
        op.pumping = true;
        try {
            while (!deferredPumps.isEmpty()) {
                QueueState queue = deferredPumps.iterator().next();
                deferredPumps.remove(queue);
                if (queue.scheduled || queue.ready.isEmpty() || queue.consumers.isEmpty()) continue;
                if (op.exhausted()) {
                    ChannelSession owner = queue.consumers.get(0).channel;
                    queue.scheduled = true;
                    if (owner.sink.defer(() -> {
                        try (var operation = enter(owner.connectionId, owner, queue.name)) {
                            queue.scheduled = false;
                            if (queues.get(queue.name) == queue) pump(queue);
                        }
                    })) continue;
                    queue.scheduled = false;
                }
                if (deliverOne(queue)) deferredPumps.add(queue);
            }
        } finally {
            op.pumping = false;
            deferredPumps.clear();
        }
    }

    private boolean deliverOne(QueueState queue) {
        if (current.get().started == 0) current.get().started = System.nanoTime();
        while (!queue.deleted && queues.get(queue.name) == queue && !queue.ready.isEmpty()
                && !queue.consumers.isEmpty()) {
            int size = queue.consumers.size();
            Consumer chosen = null;
            for (int offset = 0; offset < size; offset++) {
                int index = (queue.nextConsumer + offset) % size;
                Consumer candidate = queue.consumers.get(index);
                if (!hasCredit(candidate)) continue;
                Message next;
                try {
                    next = head(queue, candidate.channel, candidate);
                } catch (AmqpProtocolException failure) {
                    // A publish or settlement on another connection may have
                    // triggered this push. The failed read did not remove the head.
                    failSession(candidate.channel, failure);
                    return false;
                }
                if (next != null && headerFits(candidate.channel, next)
                        && canReserveDeliveryBytes(candidate.channel, candidate, next)) {
                    chosen = candidate;
                    queue.nextConsumer = (index + 1) % size;
                    break;
                }
            }
            if (chosen == null) {
                return false;
            }
            if (size == 1 && !chosen.noAck && chosen.channel.globalPrefetch == 0
                    && queue.ready.getFirst() != oversizedRead
                    && queue.log != null && queue.ready.size() > 1
                    && queue.ready.getFirst().logSequence >= 0) {
                int count = deliveryBatchSize(queue, chosen);
                if (count > 1) return deliverBatch(queue, chosen, count);
            }
            Message message = queue.ready.removeFirst();
            if (!deliver(chosen, message, false)) {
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

    private boolean hasCredit(Consumer consumer) {
        ChannelSession session = consumer.channel;
        if (session.closing || session.released || !session.sink.isActive() || !session.sink.isWritable()
                || consumer.outstandingDeliveryBytes >= memoryHighWatermarkBytes) return false;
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

    // Only the single-consumer path without a shared channel window can reserve
    // consecutive deliveries without changing the round-robin decision.
    private int deliveryBatchSize(QueueState queue, Consumer consumer) {
        int limit = consumer.prefetchLimit == 0 ? deliveryBatchCount : Math.min(deliveryBatchCount, consumer.prefetchLimit - consumer.outstanding);
        Operation operation = current.get();
        limit = Math.max(0, Math.min(limit, 64 - operation.sent));
        long availableBytes = Math.min(256 * 1024 - operation.bytes,
                memoryHighWatermarkBytes - consumer.outstandingDeliveryBytes);
        int count = 0;
        for (Message item : queue.ready) {
            if (count >= limit || item.coldEnd != 0 || item.logSequence < 0
                    || item.accountedBytes > availableBytes || !headerFits(consumer.channel, item)) break;
            availableBytes -= item.accountedBytes;
            count++;
        }
        return count;
    }

    private boolean deliverBatch(QueueState queue, Consumer consumer, int count) {
        long[] sequences = new long[count];
        var items = queue.ready.iterator();
        for (int i = 0; i < count; i++) sequences[i] = items.next().logSequence;
        try {
            writeDisk(() -> queue.log.recordDeliveryAttempts(sequences));
        } catch (IOException failure) {
            // Nothing has left ready and no write has been submitted.
            failSession(consumer.channel, failure);
            return false;
        }
        // The entire reservation is now a durable attempt. After an interrupted
        // send the unsent suffix can conservatively be marked redelivered on restart.
        for (int i = 0; i < count; i++) {
            if (queue.deleted || consumer.channel.released || !consumer.channel.sink.isActive()
                    || !consumer.channel.sink.isWritable()
                    || queue.ready.isEmpty() || queue.ready.getFirst().logSequence != sequences[i]) break;
            if (!deliver(consumer, queue.ready.removeFirst(), true)) break;
        }
        return true;
    }

    private boolean deliver(Consumer consumer, Message message, boolean marked) {
        current.get().sent++;
        current.get().bytes += message.accountedBytes;
        ChannelSession session = consumer.channel;
        try {
            if (!marked) recordDeliveryAttempt(consumer.queue, message);
        } catch (RuntimeException failure) {
            restoreUndelivered(consumer.queue, message);
            failSession(session, failure);
            return false;
        }
        long tag;
        try {
            tag = allocateDeliveryTag(session);
        } catch (RuntimeException failure) {
            restoreUndelivered(consumer.queue, message);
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
        WriteFence delivery;
        try {
            delivery = session.sink.sendDelivery(new BasicDeliver(session.channel, consumer.tag, tag,
                    message.redelivered, message.exchange, message.routingKey),
                    message.header, message.body);
        } catch (RuntimeException failure) {
            failSession(session, failure);
            return false;
        }
        delivery.onComplete(
                () -> {
                    if (pendingNoAck != null) {
                        completeNoAckDelivery(session, pendingNoAck);
                    }
                },
                failure -> failSession(session, failure));
        return true;
    }

    private void completeNoAckDelivery(ChannelSession session, PendingNoAck pending) {
        try (var operation = enter(session.connectionId, session, pending.queue.name)) {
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
    }

    private void failSession(ChannelSession session, Throwable failure) {
        try (var operation = enter(session.connectionId, session, null)) {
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
    }

    private void recordDeliveryAttempt(QueueState queue, Message message) {
        if (queue.log == null || message.logSequence < 0) {
            return;
        }
        try {
            writeDisk(() -> queue.log.recordDeliveryAttempt(message.logSequence));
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
            // LinkedHashMap insertion order follows monotonically allocated delivery tags.
            for (Unacked delivery : session.unacked.values()) {
                selected.add(delivery);
                if (delivery.tag == deliveryTag) break;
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

    private void restoreUndelivered(QueueState queue, Message message) {
        if (message != oversizedRead) {
            queue.ready.addFirst(message);
            return;
        }
        // A failed attempt has no unacked entry whose eventual settlement
        // could release the global slot. Revert the load before propagating.
        restoreReady(queue, message);
        refreshPressure();
    }

    private void restoreReady(QueueState queue, Message message) {
        if (message == oversizedRead) {
            Message cold = new Message(queue.name, message.logSequence, message.logSequence + 1);
            release(queue, message);
            retain(queue, cold);
            queue.ready.addFirst(cold);
        } else {
            queue.ready.addFirst(message.redelivered());
        }
    }

    private void requeue(List<Unacked> selected, Set<QueueState> affected) {
        for (int index = selected.size() - 1; index >= 0; index--) {
            Unacked delivery = selected.get(index);
            QueueState queue = delivery.queue;
            if (!queue.deleted && queues.get(queue.name) == queue) {
                restoreReady(queue, delivery.message);
                affected.add(queue);
            } else {
                release(queue, delivery.message);
            }
        }
    }

    // Both tables use the same increasing delivery tags. Merge from the tail so
    // prepending to each queue preserves order even when acknowledgement modes alternate.
    private void requeueOutstanding(ChannelSession session, Set<QueueState> affected) {
        while (!session.unacked.isEmpty() || !session.pendingNoAcks.isEmpty()) {
            QueueState queue;
            Message message;
            Consumer consumer;
            if (session.pendingNoAcks.isEmpty() || (!session.unacked.isEmpty()
                    && session.unacked.lastEntry().getKey() > session.pendingNoAcks.lastEntry().getKey())) {
                Unacked delivery = session.unacked.pollLastEntry().getValue();
                queue = delivery.queue;
                message = delivery.message;
                consumer = delivery.consumer;
                if (consumer != null) consumer.outstanding--;
            } else {
                PendingNoAck delivery = session.pendingNoAcks.pollLastEntry().getValue();
                queue = delivery.queue;
                message = delivery.message;
                consumer = delivery.consumer;
            }
            unreserveDelivery(session, consumer, message);
            if (!queue.deleted && queues.get(queue.name) == queue) {
                restoreReady(queue, message);
                affected.add(queue);
            } else {
                release(queue, message);
            }
        }
    }

    private void detachConsumer(ChannelSession session, Consumer consumer) {
        if (!session.consumers.remove(consumer.tag, consumer)) return;
        unlinkQueue(session.connectionId, consumer.queue.name);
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
                writeDisk(() -> logStore.deleteQueue(queue.name));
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
                storageFailure = failure;
            }
        }
        queues.remove(queue.name);
        if (queue.exclusive) {
            Set<String> owned = exclusiveQueues.get(queue.ownerConnectionId);
            owned.remove(queue.name);
            if (owned.isEmpty()) exclusiveQueues.remove(queue.ownerConnectionId);
        }
        queue.deleted = true;
        pendingAckWork.remove(queue);
        coldWaiters.remove(queue);
        while (!queue.ready.isEmpty()) {
            release(queue, queue.ready.removeFirst());
        }
        List<Consumer> consumers = new ArrayList<>(queue.consumers);
        queue.consumers.clear();
        for (Consumer consumer : consumers) {
            consumer.channel.consumers.remove(consumer.tag);
            unlinkQueue(consumer.channel.connectionId, queue.name);
            if (notifyConsumers && !consumer.channel.closing && consumer.channel.sink.isActive()) {
                consumer.channel.sink.send(new BasicCancel(consumer.channel.channel, consumer.tag, true));
            }
        }
        if (storageFailure != null) {
            pendingStorageDeletes.put(queue.name,
                    new PendingStorageDelete(queue.name, queue.generation));
        } else {
            pendingLifecycleSync.remove(queue);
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
            writeDisk(() -> logStore.deleteQueue(queueName));
        } catch (IOException failure) {
            throw AmqpProtocolException.internalError(
                    "cannot finish pending deletion of durable queue log for '" + queueName + "'");
        }
        PendingStorageDelete task = pendingStorageDeletes.get(queueName);
        pendingStorageDeletes.remove(queueName, task);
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
