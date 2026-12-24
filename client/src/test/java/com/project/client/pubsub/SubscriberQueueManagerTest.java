package com.project.client.pubsub;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueInformation;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubscriberQueueManagerTest {

    private static final long TIMEOUT_SECONDS = 5;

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
    void closeCleansUpQueueWhenDeclareReplyIsLostAfterBrokerCreatedIt() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        admin.failNextDeclareAfterCreate = true;

        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> manager.register("alice"));

        assertEquals("simulated lost declare reply", failure.getMessage());
        assertTrue(manager.subscribers().isEmpty(),
                "an unconfirmed declaration must not become a publish target");
        assertEquals(1, admin.queues.size(), "the broker already created the queue");

        manager.close();

        assertTrue(admin.queues.isEmpty(), "close must clean up the pending declaration");
        assertEquals(List.of("declare:" + admin.lastDeclaredQueueName,
                "delete:" + admin.lastDeclaredQueueName), admin.operations);
    }

    @Test
    void closeCleansUpRequestedQueueWhenBrokerReturnsAnotherName() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        admin.returnWrongDeclareName = true;

        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> manager.register("alice"));

        assertTrue(failure.getMessage().contains("broker returned"), failure.getMessage());
        assertTrue(manager.subscribers().isEmpty());
        assertEquals(List.of(admin.lastDeclaredQueueName),
                new ArrayList<>(admin.queues.keySet()));

        manager.close();

        assertTrue(admin.queues.isEmpty(), "the requested queue must remain owned until deleted");
    }

    @Test
    void pendingDeclarationCleanupCanBeRetriedAfterDeleteFailure() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        admin.failNextDeclareAfterCreate = true;
        assertThrows(IllegalStateException.class, () -> manager.register("alice"));
        admin.failNextDelete = true;

        assertThrows(IllegalStateException.class, manager::close);
        assertEquals(1, admin.queues.size(), "an unconfirmed deletion must keep the pending owner");

        manager.close();

        assertTrue(admin.queues.isEmpty());
        assertTrue(manager.subscribers().isEmpty());
    }

    @Test
    void closeDropsPendingDeclarationWhenBrokerNeverCreatedQueue() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        admin.failNextDeclareBeforeCreate = true;

        assertThrows(IllegalStateException.class, () -> manager.register("alice"));
        assertTrue(admin.queues.isEmpty());

        manager.close();

        int operationsAfterClose = admin.operations.size();
        assertEquals(List.of("declare:" + admin.lastDeclaredQueueName,
                "delete:" + admin.lastDeclaredQueueName), admin.operations);
        manager.close();
        assertEquals(operationsAfterClose, admin.operations.size(),
                "an idempotent delete clears a pending record even if the queue never existed");
    }

    @Test
    void retryRegisterAfterAmbiguousDeclarationReusesThePendingQueueName() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        admin.failNextDeclareAfterCreate = true;
        assertThrows(IllegalStateException.class, () -> manager.register("alice"));

        SubscriberQueue alice = manager.register("alice");

        assertEquals(List.of(alice), manager.subscribers());
        assertEquals(List.of(alice.queueName()), new ArrayList<>(admin.queues.keySet()),
                "retrying the declaration must adopt the same private queue instead of leaking a second one");
        manager.close();
        assertTrue(admin.queues.isEmpty());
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
    void unregisterConvergesWhenQueueWasAlreadyDeletedOutsideTheManager() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        SubscriberQueue alice = manager.register("alice");
        admin.queues.remove(alice.queueName());

        assertTrue(manager.unregister("alice"),
                "an idempotent delete confirms that an absent queue is no longer owned");
        assertTrue(manager.subscribers().isEmpty());
        assertTrue(admin.queues.isEmpty());
    }

    @Test
    void forgetDropsUncertainOwnershipOnlyOnExplicitRequest() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        SubscriberQueue alice = manager.register("alice");
        admin.queues.remove(alice.queueName());
        admin.failNextDelete = true;

        assertThrows(IllegalStateException.class, () -> manager.unregister("alice"));
        assertEquals(List.of(alice), manager.subscribers(),
                "a false result alone must never discard ownership");

        assertTrue(manager.forget("alice"));
        assertTrue(manager.subscribers().isEmpty());
        assertFalse(manager.forget("alice"));
        int operationsAfterForget = admin.operations.size();
        manager.close();
        assertEquals(operationsAfterForget, admin.operations.size(),
                "forget abandons local ownership without pretending a remote delete succeeded");
    }

    @Test
    void forgetCanAbandonAnUnconfirmedDeclaration() {
        InMemoryAmqpAdmin admin = new InMemoryAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        admin.failNextDeclareAfterCreate = true;
        assertThrows(IllegalStateException.class, () -> manager.register("alice"));

        assertTrue(manager.forget("alice"));
        assertFalse(manager.forget("alice"));
        int operationsAfterForget = admin.operations.size();
        manager.close();
        assertEquals(operationsAfterForget, admin.operations.size());
        assertEquals(1, admin.queues.size(),
                "forget abandons cleanup instead of claiming the unconfirmed queue was deleted");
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

    @Test
    void blockedBobDeclareDoesNotDelaySnapshotsOrUnregisteringAlice() throws Exception {
        BlockingAmqpAdmin admin = new BlockingAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        SubscriberQueue alice = manager.register("alice");
        CountDownLatch bobDeclareEntered = new CountDownLatch(1);
        CountDownLatch releaseBobDeclare = new CountDownLatch(1);
        admin.blockDeclare("bob", bobDeclareEntered, releaseBobDeclare);
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            Future<SubscriberQueue> bobFuture = executor.submit(() -> manager.register("bob"));
            assertTrue(bobDeclareEntered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "bob's declare must reach the admin before checking cross-subscriber progress");

            Future<List<SubscriberQueue>> snapshotFuture = executor.submit(manager::subscribers);
            assertEquals(List.of(alice), await(snapshotFuture,
                    "subscribers() must not wait for bob's blocked declare"));

            Future<Boolean> unregisterFuture = executor.submit(() -> manager.unregister("alice"));
            assertTrue(await(unregisterFuture,
                    "unregister(alice) must not wait for bob's blocked declare"));
            assertFalse(admin.queues.containsKey(alice.queueName()),
                    "alice's queue must already be deleted while bob is still blocked");
            assertTrue(manager.subscribers().isEmpty());
            assertFalse(bobFuture.isDone(), "bob's registration must still be waiting at the admin gate");

            Future<SubscriberQueue> charlieFuture = executor.submit(() -> manager.register("charlie"));
            SubscriberQueue charlie = await(charlieFuture,
                    "registering another subscriber must not wait for bob's blocked declare");
            assertEquals(List.of(charlie), manager.subscribers());

            releaseBobDeclare.countDown();
            SubscriberQueue bob = bobFuture.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(List.of(charlie, bob), manager.subscribers());
            assertTrue(admin.queues.containsKey(bob.queueName()));
            manager.close();
            assertTrue(admin.queues.isEmpty());
        } finally {
            releaseBobDeclare.countDown();
            executor.shutdownNow();
            executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    @Test
    void registerAfterCloseThrowsWithoutDeclaringAQueue() {
        BlockingAmqpAdmin admin = new BlockingAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        manager.close();
        int operationsAfterClose = admin.operationsSnapshot().size();

        assertThrows(IllegalStateException.class, () -> manager.register("alice"));
        assertThrows(IllegalStateException.class, () -> manager.register("bob"));

        assertTrue(manager.subscribers().isEmpty());
        assertTrue(admin.queues.isEmpty());
        assertEquals(operationsAfterClose, admin.operationsSnapshot().size(),
                "a rejected registration must not reach AmqpAdmin");
        manager.close();
    }

    @Test
    void closeDuringBlockedRegisterCleansItsQueueAndNeverPublishesItAsActive() throws Exception {
        BlockingAmqpAdmin admin = new BlockingAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        SubscriberQueue alice = manager.register("alice");

        CountDownLatch bobDeclareEntered = new CountDownLatch(1);
        CountDownLatch releaseBobDeclare = new CountDownLatch(1);
        admin.blockDeclare("bob", bobDeclareEntered, releaseBobDeclare);
        CountDownLatch aliceDeleteEntered = new CountDownLatch(1);
        CountDownLatch releaseAliceDelete = new CountDownLatch(1);
        admin.blockDelete("alice", aliceDeleteEntered, releaseAliceDelete);

        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            Future<SubscriberQueue> bobFuture = executor.submit(() -> manager.register("bob"));
            assertTrue(bobDeclareEntered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "bob's declare must be in flight before close starts");

            Future<?> closeFuture = executor.submit(manager::close);
            assertTrue(aliceDeleteEntered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "close must become terminal and start deleting alice while bob's declare is blocked");

            Future<SubscriberQueue> lateRegister = executor.submit(() -> manager.register("late"));
            Throwable lateFailure = failureOf(lateRegister,
                    "register after close must fail without waiting for bob's blocked declare");
            assertTrue(lateFailure instanceof IllegalStateException,
                    "register after close must throw IllegalStateException but got " + lateFailure);
            assertFalse(admin.operationsSnapshot().stream().anyMatch(op -> op.endsWith(".late")),
                    "a rejected late registration must not reach AmqpAdmin");

            releaseBobDeclare.countDown();
            Throwable bobFailure = failureOf(bobFuture,
                    "the in-flight registration must fail after close instead of returning a subscriber");
            assertTrue(bobFailure instanceof IllegalStateException,
                    "in-flight register must throw IllegalStateException but got " + bobFailure);
            assertFalse(manager.subscribers().stream().anyMatch(s -> s.subscriberId().equals("bob")),
                    "the in-flight registration must never become an active subscriber after close");

            releaseAliceDelete.countDown();
            closeFuture.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            assertTrue(admin.queues.isEmpty(), "close must delete both alice's and bob's queues");
            assertTrue(manager.subscribers().isEmpty());
            List<String> operations = admin.operationsSnapshot();
            String bobDeclare = operations.stream()
                    .filter(op -> op.startsWith("declare:") && op.endsWith(".bob"))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("bob's declare must have been attempted: " + operations));
            String bobQueueName = bobDeclare.substring("declare:".length());
            assertTrue(operations.contains("delete:" + bobQueueName),
                    "close must delete the queue created by the pre-close in-flight registration: " + operations);
            assertEquals(1, operations.stream().filter(op -> op.equals("delete:" + bobQueueName)).count(),
                    "the raced queue must be deleted exactly once: " + operations);
            assertFalse(operations.stream().anyMatch(op -> op.endsWith(".late")),
                    "a rejected late registration must never be declared or deleted");
        } finally {
            releaseBobDeclare.countDown();
            releaseAliceDelete.countDown();
            executor.shutdownNow();
            executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    @Test
    void failedCloseRemainsTerminalAndCanRetryCleanup() {
        BlockingAmqpAdmin admin = new BlockingAmqpAdmin();
        SubscriberQueueManager manager = new SubscriberQueueManager(admin, "orders");
        SubscriberQueue alice = manager.register("alice");
        admin.failNextDelete();

        IllegalStateException failure = assertThrows(IllegalStateException.class, manager::close);
        assertTrue(failure.getMessage().contains(alice.queueName()), failure.getMessage());
        assertTrue(admin.queues.containsKey(alice.queueName()),
                "a failed delete must keep ownership for a later retry");

        assertThrows(IllegalStateException.class, () -> manager.register("bob"));
        assertFalse(admin.operationsSnapshot().stream().anyMatch(op -> op.endsWith(".bob")),
                "a failed close is still terminal and must not allow a new declaration");
        assertTrue(admin.queues.containsKey(alice.queueName()));

        manager.close();

        assertTrue(admin.queues.isEmpty());
        assertTrue(manager.subscribers().isEmpty());
        assertThrows(IllegalStateException.class, () -> manager.register("bob"));
        assertFalse(admin.operationsSnapshot().stream().anyMatch(op -> op.endsWith(".bob")));
        manager.close();
    }

    @Test
    void perSubscriberLocksAreReferenceCountedAndRemovedAfterUse() throws Exception {
        SubscriberQueueManager manager = new SubscriberQueueManager(new InMemoryAmqpAdmin(), "orders");
        for (int i = 0; i < 1_000; i++) {
            String id = "subscriber-" + i;
            manager.register(id);
            assertTrue(manager.unregister(id));
        }
        for (int i = 0; i < 1_000; i++) {
            assertFalse(manager.unregister("unknown-" + i));
            assertFalse(manager.forget("unknown-" + i));
        }
        Field locks = SubscriberQueueManager.class.getDeclaredField("subscriberLocks");
        locks.setAccessible(true);
        assertTrue(((Map<?, ?>) locks.get(manager)).isEmpty(),
                "lock references must not accumulate for long-lived managers or unknown IDs");
    }

    private static <T> T await(Future<T> future, String failureMessage) throws Exception {
        try {
            return future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException timeout) {
            throw new AssertionError(failureMessage, timeout);
        }
    }

    private static Throwable failureOf(Future<?> future, String failureMessage) throws Exception {
        try {
            future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException expected) {
            return expected.getCause();
        } catch (TimeoutException timeout) {
            throw new AssertionError(failureMessage, timeout);
        }
        throw new AssertionError(failureMessage);
    }

    private static final class InMemoryAmqpAdmin implements AmqpAdmin {

        private final Map<String, Queue> queues = new LinkedHashMap<>();
        private final List<String> operations = new ArrayList<>();
        private boolean failNextDelete;
        private boolean failNextDeclareBeforeCreate;
        private boolean failNextDeclareAfterCreate;
        private boolean returnWrongDeclareName;
        private String lastDeclaredQueueName;

        @Override
        public String declareQueue(Queue queue) {
            operations.add("declare:" + queue.getName());
            lastDeclaredQueueName = queue.getName();
            if (failNextDeclareBeforeCreate) {
                failNextDeclareBeforeCreate = false;
                throw new IllegalStateException("simulated declare transport failure");
            }
            queues.put(queue.getName(), queue);
            if (failNextDeclareAfterCreate) {
                failNextDeclareAfterCreate = false;
                throw new IllegalStateException("simulated lost declare reply");
            }
            if (returnWrongDeclareName) {
                return "broker-returned-another-name";
            }
            return queue.getName();
        }

        @Override
        public boolean deleteQueue(String queueName) {
            operations.add("delete:" + queueName);
            if (failNextDelete) {
                failNextDelete = false;
                return false;
            }
            queues.remove(queueName);
            return true;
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

    /**
     * Test double whose admin calls block independently: waiting for one queue name never
     * holds a shared admin lock, so the test can prove that unrelated RPCs complete.
     */
    private static final class BlockingAmqpAdmin implements AmqpAdmin {

        private final Map<String, Queue> queues = new ConcurrentHashMap<>();
        private final List<String> operations = Collections.synchronizedList(new ArrayList<>());
        private final Map<String, Gate> declareGates = new ConcurrentHashMap<>();
        private final Map<String, Gate> deleteGates = new ConcurrentHashMap<>();
        private final AtomicBoolean failNextDelete = new AtomicBoolean();

        void blockDeclare(String subscriberId, CountDownLatch entered, CountDownLatch release) {
            declareGates.put(subscriberId, new Gate(entered, release));
        }

        void blockDelete(String subscriberId, CountDownLatch entered, CountDownLatch release) {
            deleteGates.put(subscriberId, new Gate(entered, release));
        }

        void failNextDelete() {
            failNextDelete.set(true);
        }

        List<String> operationsSnapshot() {
            synchronized (operations) {
                return List.copyOf(operations);
            }
        }

        @Override
        public String declareQueue(Queue queue) {
            operations.add("declare:" + queue.getName());
            Gate gate = declareGates.get(subscriberSuffix(queue.getName()));
            if (gate != null) {
                gate.await();
            }
            queues.put(queue.getName(), queue);
            return queue.getName();
        }

        @Override
        public boolean deleteQueue(String queueName) {
            operations.add("delete:" + queueName);
            Gate gate = deleteGates.get(subscriberSuffix(queueName));
            if (gate != null) {
                gate.await();
            }
            if (failNextDelete.compareAndSet(true, false)) {
                return false;
            }
            queues.remove(queueName);
            return true;
        }

        private static String subscriberSuffix(String queueName) {
            return queueName.substring(queueName.lastIndexOf('.') + 1);
        }

        private record Gate(CountDownLatch entered, CountDownLatch release) {

            void await() {
                entered.countDown();
                try {
                    if (!release.await(30, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("test gate was not released");
                    }
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted while waiting at test gate", error);
                }
            }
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
