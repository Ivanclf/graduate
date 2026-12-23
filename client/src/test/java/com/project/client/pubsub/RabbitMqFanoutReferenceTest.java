package com.project.client.pubsub;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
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
 * Optional broker-side fan-out reference for T04: one publish to a RabbitMQ fanout
 * exchange reaches every bound queue, with RabbitMQ doing the copies.
 *
 * <p>This test is disabled by default. Run it only against an isolated RabbitMQ process
 * and pass {@code -Dt04.rabbit.port=<port>} (plus optional {@code t04.rabbit.username}
 * and {@code t04.rabbit.password}). It uses the Spring AMQP client already present in
 * the project, adds no dependency, and creates only uniquely named temporary topology.
 * Wall-clock time is recorded for context, not asserted and not presented as a
 * like-for-like broker performance benchmark.</p>
 */
@EnabledIfSystemProperty(named = "t04.rabbit.port", matches = "[0-9]+")
class RabbitMqFanoutReferenceTest {

    private static final int[] SUBSCRIBER_COUNTS = {1, 2, 4, 8};
    private static final int MESSAGE_COUNT = 200;
    private static final int PAYLOAD_BYTES = 1_024;
    private static final int TRIALS = 3;

    @Test
    void oneExchangePublishReachesEveryBoundQueue() throws Exception {
        int port = Integer.parseInt(System.getProperty("t04.rabbit.port"));
        CachingConnectionFactory factory = new CachingConnectionFactory("127.0.0.1", port);
        factory.setUsername(System.getProperty("t04.rabbit.username", "t04reference"));
        factory.setPassword(System.getProperty("t04.rabbit.password", "t04reference"));
        factory.setVirtualHost("/");
        RabbitAdmin admin = new RabbitAdmin(factory);
        RabbitTemplate template = new RabbitTemplate(factory);
        List<Message> messages = messages();
        try {
            System.out.println("T04 COST broker_side reference=RabbitMQ payload_bytes=" + PAYLOAD_BYTES
                    + " messages_per_subscriber=" + MESSAGE_COUNT + " trials=" + TRIALS);
            for (int subscriberCount : SUBSCRIBER_COUNTS) {
                long[] trialNanos = new long[TRIALS];
                long publisherCalls = 0;
                long bodyBytesPublished = 0;
                long readyQueueCopies = 0;
                for (int trial = 0; trial < TRIALS; trial++) {
                    String exchangeName = "t04.ref." + compactUuid();
                    FanoutExchange exchange = new FanoutExchange(exchangeName, false, false);
                    List<Queue> queues = new ArrayList<>();
                    try {
                        admin.declareExchange(exchange);
                        for (int index = 0; index < subscriberCount; index++) {
                            Queue queue = QueueBuilder.nonDurable(
                                    exchangeName + ".subscriber-" + index).build();
                            admin.declareQueue(queue);
                            admin.declareBinding(BindingBuilder.bind(queue).to(exchange));
                            queues.add(queue);
                        }
                        long started = System.nanoTime();
                        for (Message message : messages) {
                            template.send(exchangeName, "", message);
                            publisherCalls++;
                            bodyBytesPublished += message.getBody().length;
                        }
                        trialNanos[trial] = System.nanoTime() - started;
                        long ready = 0;
                        for (Queue queue : queues) {
                            await("broker fan-out did not reach " + queue.getName(), 5_000,
                                    () -> count(admin, queue.getName()) == MESSAGE_COUNT);
                            ready += count(admin, queue.getName());
                        }
                        assertEquals((long) subscriberCount * MESSAGE_COUNT, ready);
                        readyQueueCopies += ready;
                    } finally {
                        for (Queue queue : queues) {
                            admin.deleteQueue(queue.getName());
                        }
                        admin.deleteExchange(exchangeName);
                    }
                }
                assertEquals((long) MESSAGE_COUNT * TRIALS, publisherCalls,
                        "broker fan-out needs only one producer publish per message");
                assertEquals((long) MESSAGE_COUNT * TRIALS * PAYLOAD_BYTES, bodyBytesPublished);
                assertEquals((long) subscriberCount * publisherCalls, readyQueueCopies,
                        "each producer publish becomes one copy in every bound queue");

                long[] sorted = trialNanos.clone();
                Arrays.sort(sorted);
                double medianMillis = sorted[sorted.length / 2] / 1_000_000.0;
                System.out.printf(Locale.ROOT,
                        "T04 COST broker_side reference=RabbitMQ subscribers=%d "
                                + "publisher_calls_per_message=1 publisher_calls=%d "
                                + "body_bytes_published=%d ready_queue_copies=%d "
                                + "median_publish_ms=%.3f trial_ms=%s%n",
                        subscriberCount, publisherCalls, bodyBytesPublished, readyQueueCopies,
                        medianMillis, Arrays.toString(trialNanos));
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
