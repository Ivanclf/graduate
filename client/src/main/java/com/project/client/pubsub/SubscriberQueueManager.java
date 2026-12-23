package com.project.client.pubsub;

import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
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
 * <p>This class owns only queues that it declared. Queue names start with
 * {@code mq.t04.<namespace>.}. Namespace and subscriber identifiers are restricted to
 * 1-64 ASCII letters, digits, {@code _} or {@code -} so the composed queue name is
 * unambiguous and short enough for the AMQP shortstr limit. A namespace identifies queue
 * ownership and must not be shared by two live managers. Instances are thread-safe for
 * registration/management calls; a publish snapshots the target list.</p>
 */
public final class SubscriberQueueManager implements AutoCloseable {

    private static final String QUEUE_PREFIX = "mq.t04.";
    private static final Pattern COMPONENT = Pattern.compile("[A-Za-z0-9_-]{1,64}");

    private final AmqpAdmin admin;
    private final String namespace;
    private final Map<String, SubscriberQueue> subscribers = new LinkedHashMap<>();

    /**
     * Create an empty topology. No queue is declared until {@link #register(String)}.
     *
     * @param admin Spring AMQP admin connected to the shared broker
     * @param namespace short name distinguishing this subscription group's queues
     */
    public SubscriberQueueManager(AmqpAdmin admin, String namespace) {
        this.admin = Objects.requireNonNull(admin, "admin");
        if (namespace == null || !COMPONENT.matcher(namespace).matches()) {
            throw new IllegalArgumentException(
                    "namespace must match [A-Za-z0-9_-]{1,64}: " + namespace);
        }
        this.namespace = namespace;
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
        String queueName = QUEUE_PREFIX + namespace + "." + subscriberId;
        Queue queue = QueueBuilder.nonDurable(queueName).build();
        String declared = admin.declareQueue(queue);
        if (!queueName.equals(declared)) {
            throw new IllegalStateException("broker returned '" + declared + "' while declaring '"
                    + queueName + "'");
        }
        SubscriberQueue subscriber = new SubscriberQueue(subscriberId, queueName);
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
     * @return true when the subscriber was registered (its queue deletion was issued)
     */
    public synchronized boolean unregister(String subscriberId) {
        SubscriberQueue subscriber = subscribers.get(subscriberId);
        if (subscriber == null) {
            return false;
        }
        admin.deleteQueue(subscriber.queueName());
        subscribers.remove(subscriberId);
        return true;
    }

    /**
     * Delete all queues still owned by this manager. Cleanup attempts every remaining
     * subscriber; failures are rethrown after the remaining deletions were attempted.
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
        if (failure != null) {
            throw failure;
        }
    }
}
