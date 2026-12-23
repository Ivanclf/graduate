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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscriberQueueManagerTest {

    @Test
    void registerDeclaresAnIndependentNonDurableQueueForEverySubscriber() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");

        SubscriberQueue alice = manager.register("alice");
        SubscriberQueue bob = manager.register("bob");

        assertEquals("alice", alice.subscriberId());
        assertEquals("bob", bob.subscriberId());
        assertTrue(alice.queueName().matches("mq\\.t04\\.orders\\.[0-9a-f]{32}\\.alice"),
                alice.queueName());
        assertTrue(bob.queueName().matches("mq\\.t04\\.orders\\.[0-9a-f]{32}\\.bob"),
                bob.queueName());
        String aliceInstance = alice.queueName().split("\\.")[3];
        String bobInstance = bob.queueName().split("\\.")[3];
        assertEquals(aliceInstance, bobInstance, "one manager must use one ownership namespace");
        assertEquals(List.of(alice, bob), manager.subscribers());
        assertEquals(List.of(alice.queueName(), bob.queueName()),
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
    void unregisterKeepsOwnershipWhenDeleteReturnsFalseAndAllowsRetry() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        SubscriberQueue alice = manager.register("alice");
        admin.failNextDelete = true;

        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> manager.unregister("alice"));

        assertTrue(failure.getMessage().contains(alice.queueName()), failure.getMessage());
        assertEquals(List.of(alice), manager.subscribers());
        assertTrue(admin.queues.containsKey(alice.queueName()),
                "a failed delete must leave the broker queue and ownership mapping intact");
        assertTrue(manager.unregister("alice"), "the retained subscriber must be retryable");
        assertTrue(manager.subscribers().isEmpty());
        assertFalse(admin.queues.containsKey(alice.queueName()));
        assertEquals(List.of("declare:" + alice.queueName(), "delete:" + alice.queueName(),
                "delete:" + alice.queueName()), admin.operations);
    }

    @Test
    void closeContinuesAfterAFailedDeleteAndRetriesOnlyTheStillOwnedQueue() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        SubscriberQueue alice = manager.register("alice");
        SubscriberQueue bob = manager.register("bob");
        admin.failNextDelete = true;

        IllegalStateException failure = assertThrows(IllegalStateException.class, manager::close);

        assertTrue(failure.getMessage().contains(alice.queueName()), failure.getMessage());
        assertEquals(List.of(alice), manager.subscribers(),
                "only the subscriber whose delete failed must remain owned");
        assertTrue(admin.queues.containsKey(alice.queueName()));
        assertFalse(admin.queues.containsKey(bob.queueName()));

        manager.close();

        assertTrue(manager.subscribers().isEmpty());
        assertTrue(admin.queues.isEmpty());
        assertEquals(List.of("declare:" + alice.queueName(), "declare:" + bob.queueName(),
                "delete:" + alice.queueName(), "delete:" + bob.queueName(),
                "delete:" + alice.queueName()), admin.operations);
    }

    @Test
    void separateManagersInTheSameNamespaceNeverShareOrDeleteEachOthersQueues() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager first = new SubscriberQueueManager(admin, "orders");
        SubscriberQueueManager second = new SubscriberQueueManager(admin, "orders");

        SubscriberQueue firstAlice = first.register("alice");
        SubscriberQueue secondAlice = second.register("alice");

        assertNotEquals(firstAlice.queueName(), secondAlice.queueName());
        assertTrue(admin.queues.containsKey(firstAlice.queueName()));
        assertTrue(admin.queues.containsKey(secondAlice.queueName()));
        assertEquals(List.of(firstAlice), first.subscribers());
        assertEquals(List.of(secondAlice), second.subscribers());

        assertTrue(second.unregister("alice"));

        assertFalse(admin.queues.containsKey(secondAlice.queueName()));
        assertTrue(admin.queues.containsKey(firstAlice.queueName()),
                "one manager must never delete another manager's queue");
        assertEquals(List.of(firstAlice), first.subscribers());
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
        assertEquals(List.of("declare:" + manager.subscribers().get(0).queueName()), admin.operations);
    }

    private static final class InMemoryAmqpAdmin implements AmqpAdmin {

        private final Map<String, Queue> queues = new LinkedHashMap<>();
        private final List<String> operations = new ArrayList<>();
        private boolean failNextDelete;

        @Override
        public String declareQueue(Queue queue) {
            operations.add("declare:" + queue.getName());
            queues.put(queue.getName(), queue);
            return queue.getName();
        }

        @Override
        public boolean deleteQueue(String queueName) {
            operations.add("delete:" + queueName);
            if (failNextDelete) {
                failNextDelete = false;
                return false;
            }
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
