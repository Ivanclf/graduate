package com.project.client.pubsub;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T04 acceptance against a separately started {@code mq} process. The examples use
 * only the real Spring AMQP client: one private queue per subscriber for pub/sub,
 * and independent competing consumers on one queue for point-to-point delivery.
 */
@EnabledIfSystemProperty(named = "mq.acceptance.port", matches = "[0-9]+")
class SpringAmqpFanoutAcceptanceTest {

    @Test
    void everySubscriberReceivesEveryPublishedMessageExactlyOnce() throws Exception {
        CachingConnectionFactory factory = factory();
        RabbitAdmin admin = new RabbitAdmin(factory);
        String namespace = "pubsub-" + compactUuid();
        SubscriberQueueManager subscribers = new SubscriberQueueManager(admin, namespace);
        List<SimpleMessageListenerContainer> containers = new ArrayList<>();
        int messageCount = 6;
        try {
            Map<String, BlockingQueue<ReceivedMessage>> inboxes = new LinkedHashMap<>();
            List<SubscriberQueue> targets = new ArrayList<>();
            for (int index = 0; index < 3; index++) {
                SubscriberQueue target = subscribers.register("subscriber-" + index);
                targets.add(target);
                BlockingQueue<ReceivedMessage> inbox = new LinkedBlockingQueue<>();
                inboxes.put(target.subscriberId(), inbox);
                SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(factory);
                container.setQueueNames(target.queueName());
                container.setPrefetchCount(1);
                container.setMessageListener(message -> inbox.add(received(message)));
                container.afterPropertiesSet();
                container.start();
                containers.add(container);
            }
            for (SubscriberQueue target : targets) {
                await("consumer was not active on " + target.queueName(), 5_000,
                        () -> count(admin, target.queueName(), "QUEUE_CONSUMER_COUNT") == 1);
            }

            RabbitTemplate template = new RabbitTemplate(factory);
            ClientSideFanoutPublisher publisher = new ClientSideFanoutPublisher(template);
            List<byte[]> payloads = new ArrayList<>();
            FanoutPublishResult lastResult = null;
            for (int index = 0; index < messageCount; index++) {
                byte[] payload = ("t04 fan-out message " + index + " " + "x".repeat(64))
                        .getBytes(StandardCharsets.UTF_8);
                payloads.add(payload);
                Message outbound = MessageBuilder.withBody(payload)
                        .setContentType("text/plain")
                        .setContentEncoding("UTF-8")
                        .setMessageId("t04-" + index)
                        .build();

                lastResult = publisher.publish(subscribers, outbound);

                assertEquals(targets.size(), lastResult.copies());
                assertEquals((long) targets.size() * payload.length, lastResult.bodyBytesPublished());
                assertEquals(List.of(targets.get(0).queueName(), targets.get(1).queueName(),
                        targets.get(2).queueName()), lastResult.queueNames());
            }

            for (SubscriberQueue target : targets) {
                BlockingQueue<ReceivedMessage> inbox = inboxes.get(target.subscriberId());
                for (int index = 0; index < messageCount; index++) {
                    ReceivedMessage actual = inbox.poll(15, TimeUnit.SECONDS);
                    assertNotNull(actual, target.subscriberId() + " missed message " + index);
                    assertArrayEquals(payloads.get(index), actual.body());
                    assertEquals("text/plain", actual.contentType());
                    assertEquals("UTF-8", actual.contentEncoding());
                    assertEquals("t04-" + index, actual.messageId());
                    assertEquals("", actual.exchange());
                    assertEquals(target.queueName(), actual.routingKey());
                }
                assertNull(inbox.poll(300, TimeUnit.MILLISECONDS),
                        target.subscriberId() + " received a duplicate message");
                await("acknowledged messages remained queued on " + target.queueName(), 5_000,
                        () -> count(admin, target.queueName(), "QUEUE_MESSAGE_COUNT") == 0);
                assertEquals(1, count(admin, target.queueName(), "QUEUE_CONSUMER_COUNT"));
                System.out.println("T04 ACCEPTANCE subscriber=" + target.subscriberId()
                        + " queue=" + target.queueName() + " received=" + messageCount
                        + " duplicates=0");
            }
            System.out.println("T04 ACCEPTANCE pub_sub=true subscribers=" + targets.size()
                    + " messages_per_subscriber=" + messageCount
                    + " total_publishes=" + lastResult.copies() * messageCount
                    + " body_bytes_published=" + lastResult.bodyBytesPublished() * messageCount
                    + " all_subscribers_received_all=true");

            destroy(containers);
            SubscriberQueue removed = subscribers.subscribers().get(0);
            assertTrue(subscribers.unregister(removed.subscriberId()));
            assertNull(admin.getQueueProperties(removed.queueName()),
                    "unregister must delete the subscriber's private queue");
            assertNotNull(admin.getQueueProperties(targets.get(1).queueName()),
                    "other subscribers' queues must survive one unsubscribe");
            System.out.println("T04 ACCEPTANCE unregister_deleted_private_queue=true remaining="
                    + subscribers.subscribers().size());
        } finally {
            try {
                destroy(containers);
            } finally {
                try {
                    subscribers.close();
                } finally {
                    factory.destroy();
                }
            }
        }
    }

    @Test
    void competingConsumersOnOneSubscriberQueueReceiveEveryMessageExactlyOnce() throws Exception {
        CachingConnectionFactory factory = factory();
        RabbitAdmin admin = new RabbitAdmin(factory);
        String namespace = "p2p-" + compactUuid();
        SubscriberQueueManager subscribers = new SubscriberQueueManager(admin, namespace);
        List<SimpleMessageListenerContainer> containers = new ArrayList<>();
        int messageCount = 16;
        try {
            SubscriberQueue sharedQueue = subscribers.register("workers");
            ConcurrentLinkedQueue<Delivery> deliveries = new ConcurrentLinkedQueue<>();
            CountDownLatch received = new CountDownLatch(messageCount);
            Map<String, AtomicInteger> perConsumer = new ConcurrentHashMap<>();
            for (int index = 0; index < 2; index++) {
                String consumerId = "worker-" + index;
                perConsumer.put(consumerId, new AtomicInteger());
                SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(factory);
                container.setQueueNames(sharedQueue.queueName());
                container.setPrefetchCount(1);
                container.setMessageListener(message -> {
                    deliveries.add(new Delivery(consumerId, new String(message.getBody(),
                            StandardCharsets.UTF_8)));
                    perConsumer.get(consumerId).incrementAndGet();
                    received.countDown();
                });
                container.afterPropertiesSet();
                container.start();
                containers.add(container);
            }
            await("both competing consumers must be registered on the shared queue", 5_000,
                    () -> count(admin, sharedQueue.queueName(), "QUEUE_CONSUMER_COUNT") == 2);

            RabbitTemplate template = new RabbitTemplate(factory);
            ClientSideFanoutPublisher publisher = new ClientSideFanoutPublisher(template);
            Set<String> expected = new LinkedHashSet<>();
            for (int index = 0; index < messageCount; index++) {
                String body = "t04-p2p-" + index;
                expected.add(body);
                FanoutPublishResult result = publisher.publish(subscribers,
                        MessageBuilder.withBody(body.getBytes(StandardCharsets.UTF_8))
                                .setContentType("text/plain").build());
                assertEquals(1, result.copies(), "one queue means one publish and one queue copy");
                assertEquals(body.length(), result.bodyBytesPublished());
            }

            assertTrue(received.await(15, TimeUnit.SECONDS),
                    "two consumers did not finish all point-to-point messages");
            Thread.sleep(300);
            List<Delivery> snapshot = List.copyOf(deliveries);
            Set<String> actual = new LinkedHashSet<>();
            for (Delivery delivery : snapshot) {
                actual.add(delivery.body());
            }
            assertEquals(messageCount, snapshot.size(), "a message must not be delivered twice");
            assertEquals(expected, actual, "every distinct message must be delivered");
            assertEquals(2, perConsumer.size());
            assertTrue(perConsumer.values().stream().allMatch(count -> count.get() > 0),
                    "both competing consumers must receive work: " + perConsumer);
            assertEquals(messageCount, perConsumer.values().stream().mapToInt(AtomicInteger::get).sum());
            await("acknowledged point-to-point messages remained queued", 5_000,
                    () -> count(admin, sharedQueue.queueName(), "QUEUE_MESSAGE_COUNT") == 0);
            System.out.println("T04 ACCEPTANCE point_to_point=true queue=" + sharedQueue.queueName()
                    + " consumers=2 messages=" + messageCount + " deliveries=" + snapshot.size()
                    + " distinct=" + actual.size() + " duplicates=0 per_consumer=" + perConsumer);
        } finally {
            try {
                destroy(containers);
            } finally {
                try {
                    subscribers.close();
                } finally {
                    factory.destroy();
                }
            }
        }
    }

    @Test
    void managersSharingANamespaceDoNotAdoptOrDeleteEachOthersQueues() {
        CachingConnectionFactory factory = factory();
        RabbitAdmin admin = new RabbitAdmin(factory);
        String namespace = "ownership-" + compactUuid();
        SubscriberQueueManager first = new SubscriberQueueManager(admin, namespace);
        SubscriberQueueManager replacement = new SubscriberQueueManager(admin, namespace);
        try {
            SubscriberQueue original = first.register("subscriber-0");
            new RabbitTemplate(factory).send("", original.queueName(),
                    MessageBuilder.withBody("older manager's message".getBytes(StandardCharsets.UTF_8))
                            .build());
            assertEquals(1, count(admin, original.queueName(), "QUEUE_MESSAGE_COUNT"));

            SubscriberQueue separate = replacement.register("subscriber-0");

            assertNotEquals(original.queueName(), separate.queueName());
            assertEquals(1, count(admin, original.queueName(), "QUEUE_MESSAGE_COUNT"),
                    "the replacement manager must leave the older manager's queue untouched");
            assertEquals(0, count(admin, separate.queueName(), "QUEUE_MESSAGE_COUNT"),
                    "the replacement subscriber must not inherit older ready messages");
            assertTrue(replacement.unregister("subscriber-0"));
            assertNull(admin.getQueueProperties(separate.queueName()));
            assertNotNull(admin.getQueueProperties(original.queueName()),
                    "unregistering in one manager must not delete another manager's queue");
            assertEquals(1, count(admin, original.queueName(), "QUEUE_MESSAGE_COUNT"));
            System.out.println("T04 REVIEW managers_shared_namespace=true distinct_queues=true"
                    + " old_queue_retained=true old_messages_untouched=true");
        } finally {
            try {
                replacement.close();
            } finally {
                try {
                    first.close();
                } finally {
                    factory.destroy();
                }
            }
        }
    }

    @Test
    void ownerConvergesWhenQueueWasAlreadyDeletedOutsideTheManager() {
        CachingConnectionFactory factory = factory();
        RabbitAdmin admin = new RabbitAdmin(factory);
        SubscriberQueueManager subscribers = new SubscriberQueueManager(admin,
                "delete-convergence-" + compactUuid());
        try {
            SubscriberQueue queue = subscribers.register("worker");
            assertTrue(admin.deleteQueue(queue.queueName()), "external deletion must succeed");

            assertTrue(subscribers.unregister("worker"),
                    "retry after an absent queue must converge instead of reporting false forever");
            assertTrue(subscribers.subscribers().isEmpty());
            assertNull(admin.getQueueProperties(queue.queueName()));
            System.out.println("T04 REVIEW delete_absent_converged=true");
        } finally {
            try {
                subscribers.close();
            } finally {
                factory.destroy();
            }
        }
    }

    private static CachingConnectionFactory factory() {
        int port = Integer.parseInt(System.getProperty("mq.acceptance.port"));
        CachingConnectionFactory factory = new CachingConnectionFactory("127.0.0.1", port);
        factory.setUsername("guest");
        factory.setPassword("guest");
        factory.setVirtualHost("/");
        return factory;
    }

    private static ReceivedMessage received(Message message) {
        return new ReceivedMessage(message.getBody(),
                message.getMessageProperties().getContentType(),
                message.getMessageProperties().getContentEncoding(),
                message.getMessageProperties().getMessageId(),
                message.getMessageProperties().getReceivedExchange(),
                message.getMessageProperties().getReceivedRoutingKey());
    }

    private static int count(RabbitAdmin admin, String queueName, String key) {
        Properties properties = admin.getQueueProperties(queueName);
        if (properties == null) {
            return -1;
        }
        return ((Number) properties.get(key)).intValue();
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

    private static void destroy(List<SimpleMessageListenerContainer> containers) {
        for (SimpleMessageListenerContainer container : containers) {
            container.stop();
            container.destroy();
        }
        containers.clear();
    }

    private static String compactUuid() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    @FunctionalInterface
    private interface Check {
        boolean evaluate() throws Exception;
    }

    private record ReceivedMessage(byte[] body, String contentType, String contentEncoding,
                                   String messageId, String exchange, String routingKey) {
    }

    private record Delivery(String consumerId, String body) {
    }
}
