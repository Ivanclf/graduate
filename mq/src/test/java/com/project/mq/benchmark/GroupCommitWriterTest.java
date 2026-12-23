package com.project.mq.benchmark;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.MessageContent;
import com.project.mq.storage.QueueLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
