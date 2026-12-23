package com.project.mq.benchmark;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.MessageContent;
import com.project.mq.storage.QueueLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GroupCommitWriterTest {

    @TempDir
    Path tempDir;

    @Test
    void concurrentCallersReceiveEverySequenceOnceAndAllMessagesSurviveReopen() throws Exception {
        int producers = 8;
        int perProducer = 64;
        int total = producers * perProducer;
        MessageContent[] messages = new MessageContent[total];
        for (int i = 0; i < total; i++) {
            messages[i] = message(i);
        }
        List<Long> sequences = Collections.synchronizedList(new ArrayList<>());
        Map<Long, Integer> messageBySequence = new ConcurrentHashMap<>();
        List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch ready = new CountDownLatch(producers);
        CountDownLatch start = new CountDownLatch(1);
        Thread[] threads = new Thread[producers];
        Path directory = tempDir.resolve("group");

        try (QueueLog log = new QueueLog(directory, LogConfig.defaults());
             GroupCommitWriter writer = new GroupCommitWriter(log)) {
            for (int p = 0; p < producers; p++) {
                int producer = p;
                threads[p] = new Thread(() -> {
                    try {
                        ready.countDown();
                        start.await();
                        for (int i = 0; i < perProducer; i++) {
                            int messageId = producer * perProducer + i;
                            long sequence = writer.append(messages[messageId]);
                            sequences.add(sequence);
                            messageBySequence.put(sequence, messageId);
                        }
                    } catch (Throwable failure) {
                        errors.add(failure);
                    }
                }, "group-test-producer-" + p);
                threads[p].start();
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            for (Thread thread : threads) {
                thread.join(30_000);
                assertFalse(thread.isAlive(), "a producer must not hang waiting for a group completion");
            }
            if (!errors.isEmpty()) {
                throw new AssertionError("concurrent append failed", errors.get(0));
            }

            assertEquals(total, sequences.size());
            List<Long> ordered = new ArrayList<>(sequences);
            Collections.sort(ordered);
            for (int i = 0; i < total; i++) {
                assertEquals(i, ordered.get(i), "each submitted message must get one unique contiguous seq");
            }
            assertEquals(total, writer.committedMessages());
            assertTrue(writer.committedGroups() >= 1 && writer.committedGroups() <= total);
        }

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(total, reopened.nextSequence());
            assertEquals(total, reopened.recoveryReport().messages());
            assertEquals(0, reopened.recoveryReport().discardedTailBytes());
            for (Map.Entry<Long, Integer> assignment : messageBySequence.entrySet()) {
                assertEquals(messages[assignment.getValue()],
                        reopened.read(assignment.getKey()).orElseThrow().content(),
                        "a returned seq must identify the caller's own message");
            }
        }
    }

    @Test
    void closeRejectsLaterSubmissionsAndAStorageFailureIsReportedInsteadOfHanging() throws Exception {
        Path directory = tempDir.resolve("failed");
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults());
             GroupCommitWriter writer = new GroupCommitWriter(log)) {
            assertEquals(0, writer.append(message(0)));
            log.close();
            assertThrows(Exception.class, () -> writer.append(message(1)));
        }
        try (QueueLog log = new QueueLog(tempDir.resolve("closed"), LogConfig.defaults())) {
            GroupCommitWriter writer = new GroupCommitWriter(log);
            writer.close();
            assertThrows(IllegalStateException.class, () -> writer.append(message(2)));
        }
    }

    @Test
    void failureAfterSuccessfulAppendBeforeForceNeverReturnsSequenceOrAdvancesCounters() throws Exception {
        Path directory = tempDir.resolve("force-failure");
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            AtomicInteger flushCalls = new AtomicInteger();
            GroupCommitWriter writer = new GroupCommitWriter(messages -> {
                flushCalls.incrementAndGet();
                log.appendBatch(messages);
                throw new IOException("simulated force failure after append");
            }, 4);
            try {
                IOException error = assertThrows(IOException.class, () -> writer.append(message(0)));
                assertEquals("group commit failed: java.io.IOException: simulated force failure after append",
                        error.getMessage());
                assertTrue(error.getCause() instanceof IOException);
                assertEquals(1, flushCalls.get());
                assertEquals(0, writer.committedMessages());
                assertEquals(0, writer.committedGroups());
                assertThrows(IOException.class, () -> writer.append(message(1)),
                        "a failed coordinator must stay failed instead of starting another group");
                assertEquals(1, flushCalls.get());
            } finally {
                writer.close();
            }
        }

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(1, reopened.nextSequence(),
                    "the simulated force failure occurred after the real append, yet no caller was told it succeeded");
            assertEquals(message(0), reopened.read(0).orElseThrow().content());
        }
    }

    @Test
    void interruptDuringWaitDoesNotCancelOrDuplicateTheAcceptedRequestAndIsRestored() throws Exception {
        CountDownLatch flusherEntered = new CountDownLatch(1);
        CountDownLatch releaseFlusher = new CountDownLatch(1);
        List<Integer> groupSizes = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> error = new AtomicReference<>();
        AtomicLong returnedSequence = new AtomicLong(-1);
        AtomicBoolean interruptObservedAfterReturn = new AtomicBoolean();
        GroupCommitWriter writer = new GroupCommitWriter(messages -> {
            groupSizes.add(messages.size());
            flusherEntered.countDown();
            awaitLatch(releaseFlusher);
            return 0;
        }, 4);
        Thread caller = new Thread(() -> {
            try {
                returnedSequence.set(writer.append(message(0)));
                interruptObservedAfterReturn.set(Thread.currentThread().isInterrupted());
            } catch (Throwable thrown) {
                error.set(thrown);
            }
        }, "group-test-interrupted-caller");
        try {
            caller.start();
            assertTrue(flusherEntered.await(5, TimeUnit.SECONDS));
            assertTrue(waitForState(caller, Thread.State.WAITING), "caller must be waiting for its group");
            caller.interrupt();
            Thread.sleep(50);
            assertTrue(caller.isAlive(), "interrupt must not cancel an already accepted durable request");
            assertEquals(-1, returnedSequence.get());
            assertNull(error.get());

            releaseFlusher.countDown();
            caller.join(5_000);
            assertFalse(caller.isAlive(), "the caller must finish after the group is flushed");
            assertNull(error.get());
            assertEquals(0, returnedSequence.get());
            assertTrue(interruptObservedAfterReturn.get(), "the interrupt must be reasserted before return");
            assertEquals(List.of(1), groupSizes);
            assertEquals(1, writer.committedMessages());
            assertEquals(1, writer.committedGroups());
        } finally {
            releaseFlusher.countDown();
            writer.close();
        }
    }

    @Test
    void closeStopsAdmissionButDrainsAcceptedInFlightAndQueuedRequests() throws Exception {
        CountDownLatch firstFlushEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstFlush = new CountDownLatch(1);
        AtomicInteger flushCalls = new AtomicInteger();
        AtomicLong nextSequence = new AtomicLong();
        long[] returned = {-1, -1};
        Throwable[] errors = new Throwable[2];
        Throwable[] closeError = new Throwable[1];
        try (GroupCommitWriter writer = new GroupCommitWriter(messages -> {
            int call = flushCalls.getAndIncrement();
            if (call == 0) {
                firstFlushEntered.countDown();
                awaitLatch(releaseFirstFlush);
            }
            return nextSequence.getAndAdd(messages.size());
        }, 1)) {
            Thread first = appendThread(writer, message(0), 0, returned, errors);
            first.start();
            assertTrue(firstFlushEntered.await(5, TimeUnit.SECONDS));
            Thread second = appendThread(writer, message(1), 1, returned, errors);
            second.start();
            assertTrue(waitForState(second, Thread.State.WAITING), "second accepted request should be queued");

            Thread closer = new Thread(() -> {
                try {
                    writer.close();
                } catch (Throwable thrown) {
                    closeError[0] = thrown;
                }
            }, "group-test-closer");
            closer.start();
            assertTrue(waitForState(closer, Thread.State.WAITING), "close must wait for accepted requests to drain");
            assertThrows(IllegalStateException.class, () -> writer.append(message(2)));

            releaseFirstFlush.countDown();
            first.join(5_000);
            second.join(5_000);
            closer.join(5_000);
            assertFalse(first.isAlive());
            assertFalse(second.isAlive());
            assertFalse(closer.isAlive());
            assertNull(errors[0], () -> "first accepted caller failed: " + errors[0]);
            assertNull(errors[1], () -> "second accepted caller failed: " + errors[1]);
            assertNull(closeError[0]);
            assertEquals(0, returned[0]);
            assertEquals(1, returned[1]);
            assertEquals(2, flushCalls.get());
            assertEquals(2, writer.committedMessages());
            assertEquals(2, writer.committedGroups());
        }
    }

    @Test
    void maxGroupMessagesCapsEveryGroupAndAllQueuedCallersStillComplete() throws Exception {
        int callers = 5;
        CountDownLatch firstFlushEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstFlush = new CountDownLatch(1);
        AtomicInteger flushCalls = new AtomicInteger();
        AtomicLong nextSequence = new AtomicLong();
        List<Integer> groupSizes = Collections.synchronizedList(new ArrayList<>());
        long[] returned = new long[callers];
        Throwable[] errors = new Throwable[callers];
        try (GroupCommitWriter writer = new GroupCommitWriter(messages -> {
            groupSizes.add(messages.size());
            int call = flushCalls.getAndIncrement();
            if (call == 0) {
                firstFlushEntered.countDown();
                awaitLatch(releaseFirstFlush);
            }
            return nextSequence.getAndAdd(messages.size());
        }, 2)) {
            Thread first = appendThread(writer, message(0), 0, returned, errors);
            first.start();
            assertTrue(firstFlushEntered.await(5, TimeUnit.SECONDS));
            Thread[] queued = new Thread[callers - 1];
            for (int i = 1; i < callers; i++) {
                queued[i - 1] = appendThread(writer, message(i), i, returned, errors);
                queued[i - 1].start();
            }
            for (Thread thread : queued) {
                assertTrue(waitForState(thread, Thread.State.WAITING),
                        "every later caller must be pending before the first flush is released");
            }
            releaseFirstFlush.countDown();
            first.join(5_000);
            for (Thread thread : queued) {
                thread.join(5_000);
                assertFalse(thread.isAlive());
            }
            for (int i = 0; i < callers; i++) {
                assertNull(errors[i], "caller " + i + " failed: " + errors[i]);
            }

            long[] ordered = returned.clone();
            Arrays.sort(ordered);
            for (int i = 0; i < callers; i++) {
                assertEquals(i, ordered[i]);
            }
            assertEquals(List.of(1, 2, 2), groupSizes,
                    "the first in-flight group is alone, then four queued callers drain under cap two");
            assertEquals(callers, writer.committedMessages());
            assertEquals(3, writer.committedGroups());
            assertEquals(3, flushCalls.get());
        }
    }

    private static Thread appendThread(GroupCommitWriter writer, MessageContent message, int index,
                                       long[] returned, Throwable[] errors) {
        return new Thread(() -> {
            try {
                returned[index] = writer.append(message);
            } catch (Throwable thrown) {
                errors[index] = thrown;
            }
        }, "group-test-caller-" + index);
    }

    private static boolean waitForState(Thread thread, Thread.State expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (thread.getState() == expected) {
                return true;
            }
            Thread.sleep(1);
        }
        return thread.getState() == expected;
    }

    private static void awaitLatch(CountDownLatch latch) throws IOException {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IOException("timed out waiting for controlled group flush");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while waiting for controlled group flush", interrupted);
        }
    }

    private static MessageContent message(int id) {
        byte[] body = new byte[32];
        ByteBuffer.wrap(body).putInt(id);
        Arrays.fill(body, 4, body.length, (byte) (id * 31));
        byte[] header = ByteBuffer.allocate(15)
                .putShort((short) 60)
                .putShort((short) 0)
                .putLong(body.length)
                .putShort((short) 0x1000)
                .put((byte) 2)
                .array();
        return new MessageContent(List.of(
                new AmqpFrame(AmqpFrameType.HEADER, 1, header),
                new AmqpFrame(AmqpFrameType.BODY, 1, body)));
    }
}
