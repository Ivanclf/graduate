package com.project.client.pubsub;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.util.List;
import java.util.Objects;

/**
 * Publish-side half of the T04 example: send one ordinary default-exchange publish for
 * every subscriber queue. The broker performs no fan-out for this path; the client
 * sends N copies for N subscribers.
 *
 * <p>The sends are ordinary AMQP publishes, not transactions or publisher confirms.
 * A failure between two sends can therefore leave some subscribers with the message
 * and others without it. That partial-delivery boundary is part of the cost of using
 * separate client-side deliveries instead of a broker fan-out exchange.</p>
 */
public final class ClientSideFanoutPublisher {

    private final RabbitTemplate rabbitTemplate;

    public ClientSideFanoutPublisher(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = Objects.requireNonNull(rabbitTemplate, "rabbitTemplate");
    }

    /**
     * Snapshot the current subscriber targets and issue one default-exchange publish to
     * each. The same content and properties are sent to every target. With zero
     * subscribers no publish is sent and the result reports zero copies.
     */
    public FanoutPublishResult publish(SubscriberQueueManager subscribers, Message message) {
        Objects.requireNonNull(subscribers, "subscribers");
        Objects.requireNonNull(message, "message");
        List<SubscriberQueue> targets = subscribers.subscribers();
        for (SubscriberQueue target : targets) {
            rabbitTemplate.send("", target.queueName(), message);
        }
        long bodyBytes = (long) targets.size() * message.getBody().length;
        return new FanoutPublishResult(targets.size(), bodyBytes,
                targets.stream().map(SubscriberQueue::queueName).toList());
    }
}
