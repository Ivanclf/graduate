package com.project.mq.benchmark;

import com.project.mq.storage.MessageContent;
import com.project.mq.storage.QueueLog;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * T06's single-writer group-commit coordinator for an otherwise synchronous {@link QueueLog}.
 *
 * <p>Callers submit one logical message and wait. One coordinator drains all requests that
 * arrived while the previous group was being persisted, turns them into one batch, appends
 * that batch and calls {@link QueueLog#forceData()} once. A caller returns only after the
 * force covering its message has succeeded. With no concurrent callers a group contains one
 * message; batching is demand-driven and adds no fixed linger time.</p>
 *
 * <p>This is the benchmark's storage-level implementation. It does not publish AMQP
 * confirmations or run on the broker's network path (those boundaries are T08's concern).</p>
 *
 * <p>Once {@link #append(MessageContent)} is called, the request is not cancellable:
 * interrupting a waiting caller is remembered and reasserted before the method returns or
 * reports an I/O failure, but it does not withdraw an accepted request. The caller therefore
 * always learns the request's durable sequence or its failure; release is not an ambiguous
 * outcome that invites a duplicate retry.</p>
 */
public final class GroupCommitWriter implements AutoCloseable {

    public static final int DEFAULT_MAX_GROUP_MESSAGES = 1024;

    private final BatchFlusher flusher;
    private final int maxGroupMessages;
    private final Object monitor = new Object();
    private final ArrayDeque<Request> pending = new ArrayDeque<>();
    private final Thread coordinator;
    private boolean accepting = true;
    private Throwable failure;
    private long committedGroups;
    private long committedMessages;

    public GroupCommitWriter(QueueLog log) {
        this(log, DEFAULT_MAX_GROUP_MESSAGES);
    }

    public GroupCommitWriter(QueueLog log, int maxGroupMessages) {
        this(queueLogFlusher(Objects.requireNonNull(log, "log")), maxGroupMessages);
    }

    /** Package-private seam used by deterministic tests; production callers use a QueueLog. */
    GroupCommitWriter(BatchFlusher flusher, int maxGroupMessages) {
        this.flusher = Objects.requireNonNull(flusher, "flusher");
        if (maxGroupMessages < 1) {
            throw new IllegalArgumentException("maxGroupMessages must be positive: " + maxGroupMessages);
        }
        this.maxGroupMessages = maxGroupMessages;
        this.coordinator = new Thread(this::coordinate, "t06-group-commit");
        this.coordinator.setDaemon(true);
        this.coordinator.start();
    }

    /**
     * Submits one message and blocks until its group has been appended and forced.
     *
     * @return the zero-based log sequence assigned to this message
     */
    public long append(MessageContent message) throws IOException {
        Objects.requireNonNull(message, "message");
        Request request = new Request(message);
        boolean interrupted = false;
        try {
            synchronized (monitor) {
                if (!accepting) {
                    throw new IllegalStateException("group commit writer is closed");
                }
                throwIfFailed();
                pending.addLast(request);
                monitor.notifyAll();
                while (!request.completed) {
                    throwIfFailed();
                    try {
                        monitor.wait();
                    } catch (InterruptedException interruption) {
                        interrupted = true;
                    }
                }
                return request.sequence;
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public long committedGroups() {
        synchronized (monitor) {
            return committedGroups;
        }
    }

    public long committedMessages() {
        synchronized (monitor) {
            return committedMessages;
        }
    }

    /**
     * Stops accepting new calls, lets the coordinator drain already accepted requests, and
     * waits for it to stop. Idempotent. A failed coordinator stops immediately. An interrupt
     * while waiting for the coordinator is delayed and reasserted before this method returns.
     */
    @Override
    public void close() {
        synchronized (monitor) {
            accepting = false;
            monitor.notifyAll();
        }
        if (Thread.currentThread() != coordinator) {
            boolean interrupted = false;
            while (coordinator.isAlive()) {
                try {
                    coordinator.join();
                } catch (InterruptedException interruption) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void coordinate() {
        while (true) {
            List<Request> group;
            synchronized (monitor) {
                while (pending.isEmpty() && accepting) {
                    try {
                        monitor.wait();
                    } catch (InterruptedException interrupted) {
                        failure = interrupted;
                        monitor.notifyAll();
                        return;
                    }
                }
                if (pending.isEmpty()) {
                    return;
                }
                int size = Math.min(pending.size(), maxGroupMessages);
                group = new ArrayList<>(size);
                for (int i = 0; i < size; i++) {
                    group.add(pending.removeFirst());
                }
            }

            try {
                List<MessageContent> messages = new ArrayList<>(group.size());
                for (Request request : group) {
                    messages.add(request.message);
                }
                long firstSequence = flusher.appendAndForce(messages);
                synchronized (monitor) {
                    for (int i = 0; i < group.size(); i++) {
                        Request request = group.get(i);
                        request.sequence = firstSequence + i;
                        request.completed = true;
                    }
                    committedMessages = Math.addExact(committedMessages, group.size());
                    committedGroups = Math.addExact(committedGroups, 1);
                    monitor.notifyAll();
                }
            } catch (Throwable failed) {
                synchronized (monitor) {
                    failure = failed;
                    monitor.notifyAll();
                }
                return;
            }
        }
    }

    private void throwIfFailed() throws IOException {
        if (failure != null) {
            throw new IOException("group commit failed: " + failure, failure);
        }
    }

    private static BatchFlusher queueLogFlusher(QueueLog log) {
        return messages -> {
            long firstSequence = log.appendBatch(messages);
            log.forceData();
            return firstSequence;
        };
    }

    @FunctionalInterface
    interface BatchFlusher {
        long appendAndForce(List<MessageContent> messages) throws IOException;
    }

    private static final class Request {
        private final MessageContent message;
        private long sequence;
        private boolean completed;

        private Request(MessageContent message) {
            this.message = message;
        }
    }
}
