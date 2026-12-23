package com.project.client.pubsub;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T04 cost measurement for the client-side fan-out path against the local mq server.
 *
 * <p>Counts are deterministic. Wall-clock time is printed only as an indicative
 * single-host observation and is never asserted. The broker-side fan-out comparison is
 * recorded separately by {@link RabbitMqFanoutReferenceTest}; this test establishes the
 * client-side numbers for the same subscriber counts, message count and payload size.</p>
 */
@EnabledIfSystemProperty(named = "mq.acceptance.port", matches = "[0-9]+")
class ClientSideFanoutCostAcceptanceTest {

    private static final int[] SUBSCRIBER_COUNTS = {1, 2, 4, 8};
    private static final int MESSAGE_COUNT = 200;
    private static final int PAYLOAD_BYTES = 1_024;
    private static final int TRIALS = 3;

    @Test
    void recordsPublisherCopiesAndQueueCopiesAsSubscriberCountGrows() throws Exception {
        CachingConnectionFactory factory = factory();
        RabbitAdmin admin = new RabbitAdmin(factory);
        RabbitTemplate template = new RabbitTemplate(factory);
        ClientSideFanoutPublisher publisher = new ClientSideFanoutPublisher(template);
        List<Message> messages = messages();
        try {
            System.out.println("T04 COST client_side payload_bytes=" + PAYLOAD_BYTES
                    + " messages_per_subscriber=" + MESSAGE_COUNT + " trials=" + TRIALS);
            for (int subscriberCount : SUBSCRIBER_COUNTS) {
                long[] trialNanos = new long[TRIALS];
                long publisherCalls = 0;
                long bodyBytesPublished = 0;
                long readyQueueCopies = 0;
                for (int trial = 0; trial < TRIALS; trial++) {
                    SubscriberQueueManager subscribers = new SubscriberQueueManager(admin,
                            "cost-" + compactUuid());
                    try {
                        for (int index = 0; index < subscriberCount; index++) {
                            subscribers.register("subscriber-" + index);
                        }
                        long started = System.nanoTime();
                        for (Message message : messages) {
                            FanoutPublishResult result = publisher.publish(subscribers, message);
                            assertEquals(subscriberCount, result.copies());
                            publisherCalls += result.copies();
                            bodyBytesPublished += result.bodyBytesPublished();
                        }
                        trialNanos[trial] = System.nanoTime() - started;
                        long ready = 0;
                        for (SubscriberQueue target : subscribers.subscribers()) {
                            await("messages did not reach " + target.queueName(), 5_000,
                                    () -> count(admin, target.queueName()) == MESSAGE_COUNT);
                            ready += count(admin, target.queueName());
                        }
                        assertEquals((long) subscriberCount * MESSAGE_COUNT, ready);
                        readyQueueCopies += ready;
                    } finally {
                        subscribers.close();
                    }
                }
                assertEquals((long) subscriberCount * MESSAGE_COUNT * TRIALS, publisherCalls);
                assertEquals((long) subscriberCount * MESSAGE_COUNT * TRIALS * PAYLOAD_BYTES,
                        bodyBytesPublished);
                assertEquals(publisherCalls, readyQueueCopies,
                        "client fan-out must leave exactly one broker queue copy per publisher call");

                long[] sorted = trialNanos.clone();
                Arrays.sort(sorted);
                double medianMillis = sorted[sorted.length / 2] / 1_000_000.0;
                System.out.printf(Locale.ROOT,
                        "T04 COST client_side subscribers=%d publisher_calls_per_message=%d "
                                + "publisher_calls=%d body_bytes_published=%d ready_queue_copies=%d "
                                + "median_publish_ms=%.3f trial_ms=%s%n",
                        subscriberCount, subscriberCount, publisherCalls, bodyBytesPublished,
                        readyQueueCopies, medianMillis, Arrays.toString(trialNanos));
            }
        } finally {
            factory.destroy();
        }
    }

    private static List<Message> messages() {
        byte[] body = new byte[PAYLOAD_BYTES];
        Arrays.fill(body, (byte) 'x');
        List<Message> messages = new ArrayList<>(MESSAGE_COUNT);
        for (int index = 0; index < MESSAGE_COUNT; index++) {
            messages.add(MessageBuilder.withBody(body.clone())
                    .setContentType("application/octet-stream")
                    .setMessageId("t04-cost-" + index)
                    .build());
        }
        return messages;
    }

    private static CachingConnectionFactory factory() {
        int port = Integer.parseInt(System.getProperty("mq.acceptance.port"));
        CachingConnectionFactory factory = new CachingConnectionFactory("127.0.0.1", port);
        factory.setUsername("guest");
        factory.setPassword("guest");
        factory.setVirtualHost("/");
        return factory;
    }

    private static int count(RabbitAdmin admin, String queueName) {
        Properties properties = admin.getQueueProperties(queueName);
        if (properties == null) {
            return -1;
        }
        return ((Number) properties.get("QUEUE_MESSAGE_COUNT")).intValue();
    }

    private static void await(String description, long timeoutMillis, Check condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (System.nanoTime() < deadline) {
            if (condition.evaluate()) {
                return;
            }
            Thread.sleep(25);
        }
        assertTrue(condition.evaluate(), description);
    }

    private static String compactUuid() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    @FunctionalInterface
    private interface Check {
        boolean evaluate() throws Exception;
    }
}
