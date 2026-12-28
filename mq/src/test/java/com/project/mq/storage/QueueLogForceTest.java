package com.project.mq.storage;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueueLogForceTest {

    @TempDir
    Path tempDir;

    @Test
    void forceDataReportsAnUnflushableDirtySealedSegmentAndCompletesAfterItIsRestored() throws Exception {
        Path directory = tempDir.resolve("sealed-and-active");
        LogConfig config = new LogConfig(120, 4096, 1024 * 1024);
        MessageContent message = message(0);
        try (QueueLog log = new QueueLog(directory, config)) {
            assertEquals(0, log.append(message));
            assertEquals(1, log.segments().size());
            assertEquals(1, log.append(message));
            assertEquals(2, log.segments().size(), "the second append must roll to a new active segment");

            List<Path> dataFiles;
            try (var paths = Files.list(directory)) {
                dataFiles = paths.filter(path -> path.getFileName().toString().endsWith(".log"))
                        .sorted(Comparator.comparing(path -> path.getFileName().toString()))
                        .toList();
            }
            assertEquals(2, dataFiles.size());
            Path dirtySealed = dataFiles.get(0);
            Path moved = dirtySealed.resolveSibling("sealed-away.bin");
            Files.move(dirtySealed, moved);
            try {
                assertThrows(IOException.class, log::forceData,
                        "a force must include older dirty segments, not only the active channel");
            } finally {
                Files.move(moved, dirtySealed);
            }

            log.forceData();
            log.forceData();
        }

        try (QueueLog reopened = new QueueLog(directory, config)) {
            assertEquals(2, reopened.recoveryReport().messages());
            assertEquals(0, reopened.recoveryReport().discardedTailBytes());
            assertEquals(message, reopened.read(0).orElseThrow().content());
            assertEquals(message, reopened.read(1).orElseThrow().content());
        }
    }

    @Test
    void forceDataOnAnEmptyLogIsAHarmlessNoOpAndAClosedLogRejectsIt() throws Exception {
        QueueLog log = new QueueLog(tempDir.resolve("empty"), LogConfig.defaults());
        log.forceData();
        log.close();
        assertThrows(IllegalStateException.class, log::forceData);
    }

    @Test
    void reopenedLogForcesQueueDirectoryBeforeTheNextCheckpointBoundary() throws Exception {
        Path directory = tempDir.resolve("reopen-directory-barrier");
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            log.append(message(1));
            log.forceDataAndDirectory();
        }
        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            var dirtyField = QueueLog.class.getDeclaredField("directoryEntryDirty");
            dirtyField.setAccessible(true);
            assertTrue(dirtyField.getBoolean(reopened),
                    "recovery cannot assume retained segment directory entries were synced");
            reopened.forceDataAndDirectory();
            assertFalse(dirtyField.getBoolean(reopened));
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
