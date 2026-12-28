package com.project.mq.storage;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueueLogRecoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void appendAfterAClosedActiveChannelFailureReopensAndPersistsTheRetry() throws Exception {
        Path directory = tempDir.resolve("closed-channel-recovery");
        MessageContent first = message(1);
        MessageContent retry = message(2);

        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(0, log.append(first));
            closeAppendChannel(log);

            assertThrows(IOException.class, () -> log.append(message(3)));
            assertEquals(1, log.nextSequence(), "a failed append must not advance the sequence");

            assertEquals(1, log.append(retry), "the same log instance must recover its append channel");
            log.forceData();
            assertEquals(2, log.nextSequence());
        }

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(2, reopened.recoveryReport().messages());
            assertEquals(0, reopened.recoveryReport().discardedTailBytes());
            assertArrayEquals(first.body(), reopened.read(0).orElseThrow().content().body());
            assertArrayEquals(retry.body(), reopened.read(1).orElseThrow().content().body());
        }
    }

    @Test
    void forceDataRetriesWithAFreshChannelAfterTheActiveAppendChannelWasClosed() throws Exception {
        Path directory = tempDir.resolve("force-after-closed-channel");
        MessageContent first = message(11);
        MessageContent second = message(12);

        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(0, log.append(first));
            closeAppendChannel(log);

            assertThrows(IOException.class, log::forceData,
                    "the first force on the cached closed channel must report the I/O failure");
            log.forceData();

            assertEquals(1, log.append(second), "the log must remain appendable after the failed force");
            log.forceData();
        }

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(2, reopened.recoveryReport().messages());
            assertEquals(0, reopened.recoveryReport().discardedTailBytes());
            assertArrayEquals(first.body(), reopened.read(0).orElseThrow().content().body());
            assertArrayEquals(second.body(), reopened.read(1).orElseThrow().content().body());
        }
    }

    @Test
    void failedRollbackPoisonsTheLogThenReopenKeepsOnlyTheDurablePrefix() throws Exception {
        Path directory = tempDir.resolve("failed-rollback");
        MessageContent first = message(4);

        QueueLog log = new QueueLog(directory, LogConfig.defaults());
        try {
            assertEquals(0, log.append(first));
            closeAppendChannel(log);
            Path data = onlyLog(directory);
            Path moved = directory.resolveSibling("moved-during-failure.log");
            Files.move(data, moved);
            try {
                assertThrows(IOException.class, () -> log.append(message(5)));
            } finally {
                Files.move(moved, data);
            }

            IOException poisoned = assertThrows(IOException.class, () -> log.append(message(6)),
                    "a log whose failed append could not be rolled back must not report itself usable");
            assertTrue(poisoned.getMessage().contains("poisoned"), poisoned.getMessage());
            assertEquals(1, log.nextSequence());
        } finally {
            log.close();
        }

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(1, reopened.recoveryReport().messages());
            assertArrayEquals(first.body(), reopened.read(0).orElseThrow().content().body());
        }
    }

    @Test
    void secondQueueLogOnTheSameDirectoryIsRejectedUntilTheFirstCloses() throws Exception {
        Path directory = tempDir.resolve("single-writer");
        MessageContent first = message(7);

        try (QueueLog owner = new QueueLog(directory, LogConfig.defaults())) {
            IOException conflict = assertThrows(IOException.class,
                    () -> new QueueLog(directory, LogConfig.defaults()));
            assertTrue(conflict.getMessage().contains("already open"), conflict.getMessage());
            assertEquals(0, owner.append(first));
            owner.forceData();
        }

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(1, reopened.recoveryReport().messages());
            assertArrayEquals(first.body(), reopened.read(0).orElseThrow().content().body());
        }
    }

    @Test
    void secondLogStoreCannotOpenAQueueWhoseLogIsStillOwned() throws Exception {
        Path root = tempDir.resolve("two-stores");
        try (LogStore first = new LogStore(root, LogConfig.defaults());
             LogStore second = new LogStore(root, LogConfig.defaults())) {
            QueueLog active = first.openQueue("orders");
            active.append(message(8));
            assertThrows(IOException.class, () -> second.openQueue("orders"));
            active.close();
            try (QueueLog reopened = second.openQueue("orders")) {
                assertEquals(1, reopened.recoveryReport().messages());
            }
        }
    }

    @Test
    void anotherLogStoreCannotDeleteAGenerationWhoseWriterIsStillAlive() throws Exception {
        Path root = tempDir.resolve("delete-while-owned");
        try (LogStore owner = new LogStore(root, LogConfig.defaults());
             LogStore deleter = new LogStore(root, LogConfig.defaults())) {
            QueueLog active = owner.openQueue("orders");
            active.append(message(9));

            IOException conflict = assertThrows(IOException.class, () -> deleter.deleteQueue("orders"));
            assertTrue(conflict.getMessage().contains("already open"), conflict.getMessage());
            assertArrayEquals(message(9).body(), active.read(0).orElseThrow().content().body(),
                    "a refused delete must leave the active generation and its lock untouched");

            active.close();
            deleter.deleteQueue("orders");
            Path directory = deleter.queueDirectory("orders");
            try (var files = Files.list(directory)) {
                assertEquals(List.of(".lock"), files.map(path -> path.getFileName().toString()).toList(),
                        "deletion removes persisted data/index but retains the lock inode");
            }
            try (QueueLog replacement = deleter.openQueue("orders")) {
                assertEquals(0, replacement.nextSequence());
                assertTrue(replacement.read(0).isEmpty());
            }
        }
    }

    private static void closeAppendChannel(QueueLog log) throws Exception {
        Field activeField = QueueLog.class.getDeclaredField("active");
        activeField.setAccessible(true);
        Object active = activeField.get(log);
        Field channelField = active.getClass().getDeclaredField("appendChannel");
        channelField.setAccessible(true);
        ((FileChannel) channelField.get(active)).close();
    }

    private static Path onlyLog(Path directory) throws IOException {
        try (var files = Files.list(directory)) {
            List<Path> logs = files.filter(path -> path.getFileName().toString().endsWith(".log")).toList();
            assertEquals(1, logs.size());
            return logs.get(0);
        }
    }

    private static MessageContent message(int seed) {
        byte[] body = new byte[64];
        Arrays.fill(body, (byte) seed);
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
