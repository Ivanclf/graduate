package com.project.client.pubsub;

import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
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
 * name: {@code mq.t04.<namespace>.<instanceId>.<subscriberId>}. The namespace is a
 * human-readable label and may be reused by another manager; the instance identifier makes
 * each manager's queues distinct, so a new or concurrent manager cannot adopt or delete an
 * earlier manager's queues and messages. Namespace and subscriber identifiers are restricted
 * to 1-64 ASCII letters, digits, {@code _} or {@code -}; the longest composed name is 169
 * bytes, below the AMQP shortstr limit.</p>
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
 */
public final class SubscriberQueueManager implements AutoCloseable {

    private static final String QUEUE_PREFIX = "mq.t04.";
    private static final Pattern COMPONENT = Pattern.compile("[A-Za-z0-9_-]{1,64}");

    private final AmqpAdmin admin;
    private final String namespace;
    private final String instanceId;
    private final Map<String, SubscriberQueue> subscribers = new LinkedHashMap<>();
    private final Map<String, SubscriberQueue> pendingDeclarations = new LinkedHashMap<>();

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
     * @throws IllegalStateException if the identifier is already registered or the broker
     *         did not return the requested queue name
     */
    public synchronized SubscriberQueue register(String subscriberId) {
        if (subscriberId == null || !COMPONENT.matcher(subscriberId).matches()) {
            throw new IllegalArgumentException(
                    "subscriberId must match [A-Za-z0-9_-]{1,64}: " + subscriberId);
        }
        if (subscribers.containsKey(subscriberId)) {
            throw new IllegalStateException("subscriber '" + subscriberId + "' is already registered");
        }
        String queueName = QUEUE_PREFIX + namespace + "." + instanceId + "." + subscriberId;
        Queue queue = QueueBuilder.nonDurable(queueName).build();
        SubscriberQueue subscriber = new SubscriberQueue(subscriberId, queueName);
        pendingDeclarations.put(subscriberId, subscriber);
        String declared = admin.declareQueue(queue);
        if (!queueName.equals(declared)) {
            throw new IllegalStateException("broker returned '" + declared + "' while declaring '"
                    + queueName + "'");
        }
        pendingDeclarations.remove(subscriberId);
        subscribers.put(subscriberId, subscriber);
        return subscriber;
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
    public synchronized boolean unregister(String subscriberId) {
        SubscriberQueue subscriber = subscribers.get(subscriberId);
        if (subscriber == null) {
            return false;
        }
        if (!admin.deleteQueue(subscriber.queueName())) {
            throw new IllegalStateException("broker did not confirm deletion of subscriber '"
                    + subscriberId + "' queue '" + subscriber.queueName()
                    + "'; keeping ownership for retry");
        }
        subscribers.remove(subscriberId);
        return true;
    }

    /**
     * Stop tracking one subscriber without issuing a broker operation. This is reserved for
     * callers that have independently established that the queue is absent or have decided
     * to abandon cleanup after a deletion whose outcome could not be confirmed. It may be
     * used for an active or a pending registration.
     *
     * @return true if this manager was still tracking the subscriber
     */
    public synchronized boolean forget(String subscriberId) {
        boolean active = subscribers.remove(subscriberId) != null;
        boolean pending = pendingDeclarations.remove(subscriberId) != null;
        return active || pending;
    }

    /**
     * Delete all queues still owned by this manager, including declarations whose outcomes
     * were never confirmed. Cleanup attempts every remaining subscriber; failures are
     * rethrown after the remaining deletions were attempted.
     */
    @Override
    public synchronized void close() {
        RuntimeException failure = null;
        for (String subscriberId : new ArrayList<>(subscribers.keySet())) {
            try {
                unregister(subscriberId);
            } catch (RuntimeException error) {
                if (failure == null) {
                    failure = error;
                } else {
                    failure.addSuppressed(error);
                }
            }
        }
        for (String subscriberId : new ArrayList<>(pendingDeclarations.keySet())) {
            try {
                deletePending(subscriberId);
            } catch (RuntimeException error) {
                if (failure == null) {
                    failure = error;
                } else {
                    failure.addSuppressed(error);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void deletePending(String subscriberId) {
        SubscriberQueue pending = pendingDeclarations.get(subscriberId);
        if (pending == null) {
            return;
        }
        if (!admin.deleteQueue(pending.queueName())) {
            throw new IllegalStateException("broker did not confirm deletion of unconfirmed subscriber '"
                    + subscriberId + "' queue '" + pending.queueName()
                    + "'; keeping pending ownership for retry");
        }
        pendingDeclarations.remove(subscriberId);
    }
}
