package com.project.client.pubsub;

import java.util.Objects;

/**
 * A logical subscriber and the private queue that represents it.
 *
 * @param subscriberId application-visible subscriber name
 * @param queueName AMQP queue declared for that subscriber
 */
public record SubscriberQueue(String subscriberId, String queueName) {

    public SubscriberQueue {
        Objects.requireNonNull(subscriberId, "subscriberId");
        Objects.requireNonNull(queueName, "queueName");
    }
}
