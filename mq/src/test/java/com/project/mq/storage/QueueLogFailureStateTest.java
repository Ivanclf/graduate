package com.project.mq.storage;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueueLogFailureStateTest {

    @TempDir
    Path tempDir;

    @Test
    void failedNewSegmentCleanupPoisonsInsteadOfLeavingAReusablePathCollision() throws Exception {
        Path directory = tempDir.resolve("poison-cleanup");
        LogConfig config = new LogConfig(100, 64, 1_000_000);
        AtomicBoolean failWrite = new AtomicBoolean(true);
        QueueLog log = new QueueLog(directory, config, CheckpointObserver.NONE,
                path -> {
                    if (path.getFileName().toString().endsWith(".log")) {
                        throw new IOException("injected delete failure");
                    }
                    return Files.deleteIfExists(path);
                },
                (path, created, start) -> {
                    if (created && failWrite.compareAndSet(true, false)) {
                        throw new IOException("injected new-segment write failure");
                    }
                });
        try {
            IOException first = assertThrows(IOException.class, () -> log.append(message(1)));
            assertTrue(first.getMessage().contains("injected new-segment write failure"), first.toString());

            IOException retry = assertThrows(IOException.class, () -> log.append(message(2)));
            assertTrue(retry.getMessage().contains("poisoned"), retry.toString());
            assertEquals(0, log.nextSequence());
        } finally {
            log.close();
        }

        try (QueueLog reopened = new QueueLog(directory, config)) {
            assertEquals(0, reopened.nextSequence(), "recovery removes the incomplete empty segment");
            assertEquals(0, reopened.append(message(3)));
            assertArrayEquals(message(3).body(), reopened.read(0).orElseThrow().content().body());
        }
    }

    @Test
    void sequenceOverflowFailsBeforeMutatingSegmentMetadata() throws Exception {
        Path directory = tempDir.resolve("sequence-overflow");
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(0, log.append(message(1)));
            Field nextSequence = QueueLog.class.getDeclaredField("nextSequence");
            nextSequence.setAccessible(true);
            nextSequence.setLong(log, Long.MAX_VALUE);

            assertThrows(ArithmeticException.class, () -> log.append(message(2)));

            nextSequence.setLong(log, 1);
            assertEquals(1, log.append(message(3)));
            log.forceData();
        }

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(2, reopened.recoveryReport().messages());
            assertEquals(0, reopened.recoveryReport().discardedTailBytes());
            assertArrayEquals(message(1).body(), reopened.read(0).orElseThrow().content().body());
            assertArrayEquals(message(3).body(), reopened.read(1).orElseThrow().content().body());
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
