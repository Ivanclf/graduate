package com.project.client.pubsub;

import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;

/**
 * Client-side pub/sub topology built only from ordinary AMQP queues.
 *
 * <p>Each registered subscriber owns one non-durable queue and consumes only from that
 * queue. The broker is therefore unchanged: T03's default exchange routes each publish
 * to exactly one queue name. A publisher fans a message out by sending one copy to every
 * queue in {@link #subscribers()}. Multiple competing consumers may consume the same
 * subscriber queue; that queue is the unit of point-to-point delivery.</p>
 *
 * <p>Each manager generates a random instance identifier and includes it in every queue
 * name: {@code mq.t04.<namespace>.<instanceId>.<subscriberId>.<generation>}. The namespace
 * is a human-readable label and may be reused by another manager; the instance identifier
 * makes each manager's queues distinct, so a new or concurrent manager cannot adopt or
 * delete an earlier manager's queues and messages. A fresh queue-name generation is also
 * allocated whenever a subscriber identifier is registered again, so a publisher holding a
 * snapshot of the previous registration keeps targeting the retired queue instead of
 * silently publishing into the new registration. Namespace and subscriber identifiers are
 * restricted to 1-64 ASCII letters, digits, {@code _} or {@code -}; the longest composed
 * name is below the AMQP shortstr limit.</p>
 *
 * <p>Queues are intentionally non-exclusive and not auto-delete because separate consumer
 * connections may share a subscriber's queue. A manager that terminates without calling
 * {@link #close()} can therefore leave its non-durable queues at the broker until a broker
 * restart or an administrator removes them. Their instance identifiers ensure that a later
 * manager will not attach to those stranded queues. Instances are thread-safe for
 * registration/management calls; a publish snapshots the target list.</p>
 *
 * <p>A declaration is recorded as pending before the remote call. If the response is lost
 * or does not name the requested queue, the subscriber is not published to, but the
 * manager retains the candidate so {@link #close()} can clean it up.</p>
 *
 * <p>Administrative broker calls for different subscriber identifiers proceed independently:
 * a per-subscriber lock serializes one identifier's lifecycle, while the manager monitor only
 * protects short in-memory snapshots. {@link #close()} is terminal for registration. A
 * registration already in flight when close begins is never promoted to an active subscriber;
 * its queue remains pending ownership so close can delete it. If close cannot delete every
 * owned queue it retains that ownership and can be retried.</p>
 */
public final class SubscriberQueueManager implements AutoCloseable {

    private static final String QUEUE_PREFIX = "mq.t04.";
    private static final Pattern COMPONENT = Pattern.compile("[A-Za-z0-9_-]{1,64}");

    private final AmqpAdmin admin;
    private final String namespace;
    private final String instanceId;
    private final Map<String, SubscriberQueue> subscribers = new LinkedHashMap<>();
    private final Map<String, SubscriberQueue> pendingDeclarations = new LinkedHashMap<>();
    private final Map<String, LockRef> subscriberLocks = new HashMap<>();
    private final ReentrantLock closeLock = new ReentrantLock();
    private boolean closed;
    private long generationSequence;

    /**
     * Create an empty topology. No queue is declared until {@link #register(String)}.
     *
     * @param admin Spring AMQP admin connected to the shared broker
     * @param namespace short descriptive label for this subscription group's queues
     */
    public SubscriberQueueManager(AmqpAdmin admin, String namespace) {
        this.admin = Objects.requireNonNull(admin, "admin");
        if (namespace == null || !COMPONENT.matcher(namespace).matches()) {
            throw new IllegalArgumentException(
                    "namespace must match [A-Za-z0-9_-]{1,64}: " + namespace);
        }
        this.namespace = namespace;
        this.instanceId = UUID.randomUUID().toString().replace("-", "");
    }

    /**
     * Declare the private queue of a new subscriber and remember it for future publishes.
     * A subscriber identifier cannot be registered twice; unregister it first to replace
     * its queue.
     *
     * @throws IllegalArgumentException if the identifier is invalid
     * @throws IllegalStateException if the manager is closed, the identifier is already
     *         registered, or the broker did not return the requested queue name
     */
    public SubscriberQueue register(String subscriberId) {
        if (subscriberId == null || !COMPONENT.matcher(subscriberId).matches()) {
            throw new IllegalArgumentException(
                    "subscriberId must match [A-Za-z0-9_-]{1,64}: " + subscriberId);
        }
        LockRef subscriberLock = acquireLock(subscriberId);
        try {
            String queueName;
            SubscriberQueue subscriber;
            synchronized (this) {
                if (closed) {
                    throw new IllegalStateException("subscriber queue manager is closed");
                }
                if (subscribers.containsKey(subscriberId)) {
                    throw new IllegalStateException(
                            "subscriber '" + subscriberId + "' is already registered");
                }
                subscriber = pendingDeclarations.get(subscriberId);
                if (subscriber == null) {
                    // A new registration always gets a fresh generation suffix. Only a
                    // retry of the same unconfirmed declaration reuses its queue name;
                    // pending declarations are never part of a publisher snapshot.
                    long generation = ++generationSequence;
                    queueName = QUEUE_PREFIX + namespace + "." + instanceId + "." + subscriberId
                            + "." + Long.toString(generation, 36);
                    subscriber = new SubscriberQueue(subscriberId, queueName);
                } else {
                    queueName = subscriber.queueName();
                }
                pendingDeclarations.put(subscriberId, subscriber);
            }
            Queue queue = QueueBuilder.nonDurable(queueName).build();
            String declared = admin.declareQueue(queue);
            if (!queueName.equals(declared)) {
                throw new IllegalStateException("broker returned '" + declared + "' while declaring '"
                        + queueName + "'");
            }
            synchronized (this) {
                if (closed) {
                    // Keep pending ownership: the close that set closed waits for this
                    // subscriber lock and will delete the queue before returning.
                    throw new IllegalStateException("subscriber queue manager is closed");
                }
                pendingDeclarations.remove(subscriberId);
                subscribers.put(subscriberId, subscriber);
            }
            return subscriber;
        } finally {
            releaseLock(subscriberId, subscriberLock);
        }
    }

    /**
     * Return an immutable, registration-ordered snapshot of the current subscriber
     * targets. A publisher uses this list as its fan-out destinations.
     */
    public synchronized List<SubscriberQueue> subscribers() {
        return List.copyOf(subscribers.values());
    }

    /**
     * Stop publishing to one subscriber and delete its queue (including any ready
     * messages). Other subscribers are unaffected.
     *
     * @return true when the subscriber was registered and the broker accepted the deletion
     * @throws IllegalStateException if the subscriber is registered but {@link AmqpAdmin}
     *         does not confirm the deletion; {@code false} also covers an unknown outcome,
     *         so the subscriber is retained for a retry rather than treated as absent
     */
    public boolean unregister(String subscriberId) {
        if (subscriberId == null) {
            return false;
        }
        LockRef subscriberLock = acquireLock(subscriberId);
        try {
            SubscriberQueue subscriber;
            synchronized (this) {
                subscriber = subscribers.get(subscriberId);
            }
            if (subscriber == null) {
                return false;
            }
            if (!admin.deleteQueue(subscriber.queueName())) {
                throw new IllegalStateException("broker did not confirm deletion of subscriber '"
                        + subscriberId + "' queue '" + subscriber.queueName()
                        + "'; keeping ownership for retry");
            }
            synchronized (this) {
                subscribers.remove(subscriberId);
            }
            return true;
        } finally {
            releaseLock(subscriberId, subscriberLock);
        }
    }

    /**
     * Stop tracking one subscriber without issuing a broker operation. This is reserved for
     * callers that have independently established that the queue is absent or have decided
     * to abandon cleanup after a deletion whose outcome could not be confirmed. It may be
     * used for an active or a pending registration.
     *
     * @return true if this manager was still tracking the subscriber
     */
    public boolean forget(String subscriberId) {
        if (subscriberId == null) {
            return false;
        }
        LockRef subscriberLock = acquireLock(subscriberId);
        try {
            synchronized (this) {
                boolean active = subscribers.remove(subscriberId) != null;
                boolean pending = pendingDeclarations.remove(subscriberId) != null;
                return active || pending;
            }
        } finally {
            releaseLock(subscriberId, subscriberLock);
        }
    }

    /**
     * Delete all queues still owned by this manager, including declarations whose outcomes
     * were never confirmed, and reject all later registrations. Cleanup waits for in-flight
     * registrations and attempts every remaining subscriber; failures are rethrown after the
     * remaining deletions were attempted, leaving ownership for a retry of close.
     */
    @Override
    public void close() {
        closeLock.lock();
        try {
            List<String> activeSubscriberIds;
            List<String> pendingSubscriberIds;
            synchronized (this) {
                closed = true;
                activeSubscriberIds = new ArrayList<>(subscribers.keySet());
                pendingSubscriberIds = new ArrayList<>(pendingDeclarations.keySet());
            }
            RuntimeException failure = null;
            for (String subscriberId : activeSubscriberIds) {
                try {
                    unregister(subscriberId);
                } catch (RuntimeException error) {
                    failure = recordFailure(failure, error);
                }
            }
            for (String subscriberId : pendingSubscriberIds) {
                try {
                    deletePending(subscriberId);
                } catch (RuntimeException error) {
                    failure = recordFailure(failure, error);
                }
            }
            if (failure != null) {
                throw failure;
            }
        } finally {
            closeLock.unlock();
        }
    }

    private void deletePending(String subscriberId) {
        LockRef subscriberLock = acquireLock(subscriberId);
        try {
            SubscriberQueue pending;
            synchronized (this) {
                pending = pendingDeclarations.get(subscriberId);
            }
            if (pending == null) {
                return;
            }
            if (!admin.deleteQueue(pending.queueName())) {
                throw new IllegalStateException(
                        "broker did not confirm deletion of unconfirmed subscriber '"
                                + subscriberId + "' queue '" + pending.queueName()
                                + "'; keeping pending ownership for retry");
            }
            synchronized (this) {
                pendingDeclarations.remove(subscriberId);
            }
        } finally {
            releaseLock(subscriberId, subscriberLock);
        }
    }

    /**
     * Reference-counted per-subscriber locks: a waiting thread holds a reference before
     * blocking, so an entry is removed only after the last owner/waiters has released it.
     */
    private LockRef acquireLock(String subscriberId) {
        LockRef reference;
        synchronized (this) {
            reference = subscriberLocks.computeIfAbsent(subscriberId, ignored -> new LockRef());
            reference.users++;
        }
        reference.lock.lock();
        return reference;
    }

    private void releaseLock(String subscriberId, LockRef reference) {
        synchronized (this) {
            if (--reference.users == 0) {
                subscriberLocks.remove(subscriberId, reference);
            }
        }
        reference.lock.unlock();
    }

    private static final class LockRef {
        private final ReentrantLock lock = new ReentrantLock();
        private int users;
    }

    private static RuntimeException recordFailure(RuntimeException failure, RuntimeException error) {
        if (failure == null) {
            return error;
        }
        if (failure != error) failure.addSuppressed(error);
        return failure;
    }
}
