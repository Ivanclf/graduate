package com.project.client.pubsub;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueInformation;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscriberQueueManagerTest {

    @Test
    void registerDeclaresAnIndependentNonDurableQueueForEverySubscriber() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");

        SubscriberQueue alice = manager.register("alice");
        SubscriberQueue bob = manager.register("bob");

        assertEquals(new SubscriberQueue("alice", "mq.t04.orders.alice"), alice);
        assertEquals(new SubscriberQueue("bob", "mq.t04.orders.bob"), bob);
        assertEquals(List.of(alice, bob), manager.subscribers());
        assertEquals(List.of("mq.t04.orders.alice", "mq.t04.orders.bob"),
                new ArrayList<>(admin.queues.keySet()));
        for (Queue queue : admin.queues.values()) {
            assertFalse(queue.isDurable());
            assertFalse(queue.isExclusive());
            assertFalse(queue.isAutoDelete());
            assertTrue(queue.getArguments().isEmpty());
        }
    }

    @Test
    void unregisterDeletesOnlyTheTargetQueueAndAllowsSubsequentPublishesToRemainingTargets() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        SubscriberQueue alice = manager.register("alice");
        SubscriberQueue bob = manager.register("bob");

        assertTrue(manager.unregister("alice"));
        assertFalse(manager.unregister("alice"));

        assertEquals(List.of(bob), manager.subscribers());
        assertFalse(admin.queues.containsKey(alice.queueName()));
        assertTrue(admin.queues.containsKey(bob.queueName()));
        assertEquals(List.of("declare:" + alice.queueName(), "declare:" + bob.queueName(),
                "delete:" + alice.queueName()), admin.operations);
    }

    @Test
    void closeDeletesEveryRemainingQueueAndIsIdempotent() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        manager.register("alice");
        manager.register("bob");

        manager.close();
        manager.close();

        assertTrue(manager.subscribers().isEmpty());
        assertTrue(admin.queues.isEmpty());
        assertEquals(4, admin.operations.size(), "each queue is deleted exactly once");
    }

    @Test
    void rejectsInvalidNamesAndDuplicateRegistrationsBeforeSendingAdminCommands() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();

        assertThrows(IllegalArgumentException.class, () -> new SubscriberQueueManager(admin, " "));
        assertThrows(IllegalArgumentException.class, () -> new SubscriberQueueManager(admin, "bad.name"));
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        assertThrows(IllegalArgumentException.class, () -> manager.register(" "));
        assertThrows(IllegalArgumentException.class, () -> manager.register("bad/id"));
        manager.register("alice");

        assertThrows(IllegalStateException.class, () -> manager.register("alice"));
        assertEquals(1, admin.operations.size());
        assertEquals(List.of("declare:mq.t04.orders.alice"), admin.operations);
    }

    private static final class InMemoryAmqpAdmin implements AmqpAdmin {

        private final Map<String, Queue> queues = new LinkedHashMap<>();
        private final List<String> operations = new ArrayList<>();

        @Override
        public String declareQueue(Queue queue) {
            operations.add("declare:" + queue.getName());
            queues.put(queue.getName(), queue);
            return queue.getName();
        }

        @Override
        public boolean deleteQueue(String queueName) {
            operations.add("delete:" + queueName);
            return queues.remove(queueName) != null;
        }

        @Override
        public void declareExchange(Exchange exchange) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean deleteExchange(String exchangeName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Queue declareQueue() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteQueue(String queueName, boolean unused, boolean empty) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void purgeQueue(String queueName, boolean noWait) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int purgeQueue(String queueName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void declareBinding(Binding binding) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void removeBinding(Binding binding) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Properties getQueueProperties(String queueName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public QueueInformation getQueueInfo(String queueName) {
            throw new UnsupportedOperationException();
        }
    }
}
