package com.project.client.pubsub;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClientFanoutTest {

    @Test
    void closeAttemptsEveryQueueEvenWhenAdminReusesTheSameFailure() {
        FakeAdmin admin = new FakeAdmin();
        var manager = new SubscriberQueueManager(admin, "retry");
        for (String id : List.of("a", "b", "c")) manager.register(id);
        admin.deleteFailure = new AmqpException("disconnected");
        assertEquals(admin.deleteFailure, assertThrows(AmqpException.class, manager::close));
        assertEquals(3, admin.deleted.size());
        admin.deleteFailure = null;
        manager.close();
        assertTrue(admin.declared.isEmpty());
    }

    @Test
    void registerValidatesIdentifiersAndPublishesAnImmutableOrderedSnapshot() {
        FakeAdmin admin = new FakeAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "group_1");
        assertThrows(IllegalArgumentException.class, () -> manager.register("bad.id"));
        assertThrows(IllegalArgumentException.class, () -> new SubscriberQueueManager(admin, "bad/ns"));

        SubscriberQueue first = manager.register("b");
        SubscriberQueue second = manager.register("a");
        assertEquals("b", first.subscriberId());
        assertTrue(first.queueName().startsWith("mq.t04.group_1."));
        assertEquals(List.of(first, second), manager.subscribers());
        assertThrows(UnsupportedOperationException.class, () -> manager.subscribers().add(first));
        assertThrows(IllegalStateException.class, () -> manager.register("a"));

        manager.close();
        assertTrue(admin.declared.isEmpty());
        assertEquals(List.of(first.queueName(), second.queueName()), admin.deleted);
        assertThrows(IllegalStateException.class, () -> manager.register("c"));
    }

    @Test
    void unconfirmedDeclarationStaysPendingUntilCloseDeletesIt() {
        FakeAdmin admin = new FakeAdmin();
        admin.declareResponse = queue -> "some-other-queue";
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "lost");
        assertThrows(IllegalStateException.class, () -> manager.register("s"));
        assertEquals(1, admin.declared.size());
        assertFalse(manager.unregister("s"), "a pending declaration is not an active subscriber");

        admin.declareResponse = Queue::getName;
        manager.close();
        assertTrue(admin.declared.isEmpty(), "close must delete the queue whose declaration was unconfirmed");
        assertEquals(1, admin.deleted.size());
        assertFalse(manager.forget("s"));
    }

    @Test
    void unregisterAndCloseRetainOwnershipUntilBrokerConfirmsDeletion() {
        FakeAdmin admin = new FakeAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "retry");
        SubscriberQueue subscriber = manager.register("s");
        admin.deleteResult = false;

        assertThrows(IllegalStateException.class, () -> manager.unregister("s"));
        assertEquals(List.of(subscriber), manager.subscribers());
        admin.deleteResult = true;
        manager.close();
        assertTrue(admin.declared.isEmpty());
        assertEquals(2, admin.deleted.size(), "the failed attempt is retried by close");
    }

    @Test
    void forgetDetachesOwnershipWithoutIssuingABrokerDeletion() {
        FakeAdmin admin = new FakeAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "forget");
        manager.register("a");
        assertTrue(manager.forget("a"));
        assertFalse(manager.forget("a"));
        assertTrue(manager.subscribers().isEmpty());
        assertTrue(admin.deleted.isEmpty());
        assertEquals(1, admin.declared.size(), "forget deliberately abandons the queue");
    }

    @Test
    void fanoutSendsOneIdenticalCopyPerSubscriberAndCountsPayloadBytes() {
        FakeAdmin admin = new FakeAdmin();
        RecordingRabbitTemplate template = new RecordingRabbitTemplate();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "fanout");
        ClientSideFanoutPublisher publisher = new ClientSideFanoutPublisher(template);
        Message emptyBody = new Message(new byte[0]);

        FanoutPublishResult none = publisher.publish(manager, emptyBody);
        assertEquals(0, none.copies());
        assertEquals(0, none.bodyBytesPublished());
        assertTrue(template.sent.isEmpty());

        SubscriberQueue first = manager.register("one");
        SubscriberQueue second = manager.register("two");
        byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
        Message message = new Message(body);
        FanoutPublishResult result = publisher.publish(manager, message);

        assertEquals(2, result.copies());
        assertEquals(10, result.bodyBytesPublished());
        assertEquals(List.of(first.queueName(), second.queueName()), result.queueNames());
        assertEquals(List.of(first.queueName(), second.queueName()),
                template.sent.stream().map(Sent::routingKey).toList());
        assertTrue(template.sent.stream().allMatch(sent -> sent.message() == message),
                "each subscriber receives the same message content and properties");
    }

    @Test
    void partialFanoutFailureLeavesEarlierCopiesSentAndThrows() {
        FakeAdmin admin = new FakeAdmin();
        RecordingRabbitTemplate template = new RecordingRabbitTemplate();
        template.failOnCall = 2;
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "partial");
        manager.register("one");
        manager.register("two");
        ClientSideFanoutPublisher publisher = new ClientSideFanoutPublisher(template);

        assertThrows(AmqpException.class,
                () -> publisher.publish(manager, new Message("payload".getBytes(StandardCharsets.UTF_8))));
        assertEquals(1, template.sent.size(),
                "the already-issued publish is intentionally not rolled back");
    }

    @Test
    void independentManagersGenerateDistinctQueueNames() {
        FakeAdmin admin = new FakeAdmin();
        SubscriberQueueManager left = new SubscriberQueueManager(admin, "same");
        SubscriberQueueManager right = new SubscriberQueueManager(admin, "same");
        SubscriberQueue a = left.register("sub");
        SubscriberQueue b = right.register("sub");
        assertNotEquals(a.queueName(), b.queueName());
        left.close();
        assertEquals(1, admin.declared.size(), "closing one manager must not delete the other's queue");
        right.close();
        assertTrue(admin.declared.isEmpty());
    }

    @Test
    void reRegistrationAllocatesANewGenerationAndStaleSnapshotsKeepTheOldQueue() {
        FakeAdmin admin = new FakeAdmin();
        RecordingRabbitTemplate template = new RecordingRabbitTemplate();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "generations");
        SubscriberQueue firstA = manager.register("a");
        SubscriberQueue firstB = manager.register("b");
        List<SubscriberQueue> staleSnapshot = manager.subscribers();

        assertTrue(manager.unregister("b"));
        SubscriberQueue secondB = manager.register("b");
        assertNotEquals(firstB.queueName(), secondB.queueName(),
                "a new registration must allocate a new queue generation");
        assertEquals(List.of(firstA, secondB), manager.subscribers());

        for (SubscriberQueue target : staleSnapshot) {
            template.send("", target.queueName(), new Message(new byte[]{1}));
        }
        assertEquals(List.of(firstA.queueName(), firstB.queueName()),
                template.sent.stream().map(Sent::routingKey).toList(),
                "a snapshot taken before re-registration must not hit the new generation");
        assertTrue(template.sent.stream().noneMatch(sent -> sent.routingKey().equals(secondB.queueName())));
        manager.close();
    }

    @Test
    void failedDeclarationRemainsOwnedAndCloseDeletesIt() {
        FakeAdmin admin = new FakeAdmin();
        admin.declareFailure = new IllegalStateException("broker unavailable");
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "failure");
        assertThrows(IllegalStateException.class, () -> manager.register("s"));
        assertEquals(1, admin.declared.size());
        manager.close();
        assertTrue(admin.declared.isEmpty(), "close must delete a declaration whose broker call failed");
    }

    @Test
    void closeRejectsInFlightRegistrationAndDeletesItsQueue() throws Exception {
        FakeAdmin admin = new FakeAdmin();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        admin.declareEntered = entered;
        admin.releaseDeclare = release;
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "closing");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> registration = executor.submit(() -> manager.register("in-flight"));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            Future<?> closing = executor.submit(manager::close);
            Thread.sleep(100);
            assertFalse(closing.isDone(), "close must wait for the in-flight declaration lock");
            release.countDown();
            assertThrows(ExecutionException.class, () -> registration.get(5, TimeUnit.SECONDS));
            closing.get(5, TimeUnit.SECONDS);
            assertTrue(manager.subscribers().isEmpty());
            assertTrue(admin.declared.isEmpty(), "the pending queue must be deleted by close");
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    private record Sent(String routingKey, Message message) {
    }

    private static final class RecordingRabbitTemplate extends RabbitTemplate {
        final List<Sent> sent = new ArrayList<>();
        int calls;
        int failOnCall = -1;

        @Override
        public void send(String exchange, String routingKey, Message message) {
            calls++;
            if (calls == failOnCall) {
                throw new AmqpException("injected send failure");
            }
            sent.add(new Sent(routingKey, message));
        }
    }

    private static final class FakeAdmin implements AmqpAdmin {
        final Map<String, Queue> declared = new LinkedHashMap<>();
        final List<String> deleted = new ArrayList<>();
        Function<Queue, String> declareResponse = Queue::getName;
        RuntimeException declareFailure;
        CountDownLatch declareEntered;
        CountDownLatch releaseDeclare;
        boolean deleteResult = true;
        RuntimeException deleteFailure;

        @Override
        public String declareQueue(Queue queue) {
            declared.put(queue.getName(), queue);
            if (declareEntered != null) {
                declareEntered.countDown();
            }
            if (releaseDeclare != null) {
                try {
                    if (!releaseDeclare.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("timed out waiting to finish fake declaration");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted while declaring", interrupted);
                }
            }
            if (declareFailure != null) {
                throw declareFailure;
            }
            return declareResponse.apply(queue);
        }

        @Override
        public boolean deleteQueue(String queueName) {
            deleted.add(queueName);
            if (deleteFailure != null) throw deleteFailure;
            if (!deleteResult) {
                return false;
            }
            declared.remove(queueName);
            return true;
        }

        @Override public void declareExchange(Exchange exchange) { throw new UnsupportedOperationException(); }
        @Override public boolean deleteExchange(String exchangeName) { throw new UnsupportedOperationException(); }
        @Override public Queue declareQueue() { throw new UnsupportedOperationException(); }
        @Override public void deleteQueue(String queueName, boolean unused, boolean empty) {
            throw new UnsupportedOperationException();
        }
        @Override public void purgeQueue(String queueName, boolean noWait) {
            throw new UnsupportedOperationException();
        }
        @Override public int purgeQueue(String queueName) { throw new UnsupportedOperationException(); }
        @Override public void declareBinding(Binding binding) { throw new UnsupportedOperationException(); }
        @Override public void removeBinding(Binding binding) { throw new UnsupportedOperationException(); }
        @Override public Properties getQueueProperties(String queueName) {
            throw new UnsupportedOperationException();
        }
        @Override public QueueInformation getQueueInfo(String queueName) {
            throw new UnsupportedOperationException();
        }
    }
}
