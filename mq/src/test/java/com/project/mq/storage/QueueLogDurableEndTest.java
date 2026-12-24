package com.project.mq.storage;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueueLogDurableEndTest {

    @TempDir
    Path tempDir;

    @Test
    void committedPublicationRejectsASilentlyMissingNewestSegment() throws Exception {
        Path directory = tempDir.resolve("committed-end-missing");
        LogConfig config = new LogConfig(120, 4096, 1024 * 1024);
        try (QueueLog log = new QueueLog(directory, config)) {
            for (int i = 0; i < 4; i++) {
                assertEquals(i, log.append(message(i)));
                log.commitDurablePublication();
            }
            assertEquals(4, log.segments().size(), "the fixture must have four separately forced segments");
        }
        Path latest = logs(directory).get(logs(directory).size() - 1);
        Files.delete(latest);
        Files.deleteIfExists(latest.resolveSibling(latest.getFileName().toString().replace(".log", ".index")));

        CorruptedLogException failure = assertThrows(CorruptedLogException.class,
                () -> new QueueLog(directory, config));
        assertTrue(failure.getMessage().contains("durable end checkpoint records next sequence 4"),
                failure.getMessage());
    }

    @Test
    void committedEndAllowsNewerUnconfirmedTailToDisappear() throws Exception {
        Path directory = tempDir.resolve("newer-unconfirmed-tail");
        LogConfig config = new LogConfig(120, 4096, 1024 * 1024);
        try (QueueLog log = new QueueLog(directory, config)) {
            log.append(message(10));
            log.commitDurablePublication();
            log.append(message(11));
            assertEquals(2, log.segments().size());
        }
        Path latest = logs(directory).get(logs(directory).size() - 1);
        Files.delete(latest);
        Files.deleteIfExists(latest.resolveSibling(latest.getFileName().toString().replace(".log", ".index")));

        try (QueueLog reopened = new QueueLog(directory, config)) {
            assertEquals(1, reopened.nextSequence(),
                    "the durable-end checkpoint only promises the previously confirmed sequence");
            assertEquals(1, reopened.recoveryReport().messages());
            assertTrue(reopened.read(1).isEmpty());
        }
    }

    @Test
    void corruptDurableEndCheckpointFailsClosed() throws Exception {
        Path directory = tempDir.resolve("corrupt-end");
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            log.append(message(20));
            log.commitDurablePublication();
        }
        Path checkpoint = directory.resolve("durable-end.checkpoint");
        byte[] damaged = Files.readAllBytes(checkpoint);
        damaged[damaged.length - 1] ^= 0x25;
        Files.write(checkpoint, damaged);

        CorruptedLogException failure = assertThrows(CorruptedLogException.class,
                () -> new QueueLog(directory, LogConfig.defaults()));
        assertTrue(failure.getMessage().contains("durable end checkpoint"), failure.getMessage());
    }

    private static List<Path> logs(Path directory) throws Exception {
        try (Stream<Path> files = Files.list(directory)) {
            return files.filter(path -> path.getFileName().toString().endsWith(".log")).sorted().toList();
        }
    }

    private static MessageContent message(int id) {
        byte[] body = ("message-" + id + "-" + "x".repeat(48)).getBytes(StandardCharsets.UTF_8);
        byte[] header = ByteBuffer.allocate(15).putShort((short) 60).putShort((short) 0)
                .putLong(body.length).putShort((short) 0x1000).put((byte) 2).array();
        return new MessageContent(List.of(new AmqpFrame(AmqpFrameType.HEADER, 1, header),
                new AmqpFrame(AmqpFrameType.BODY, 1, body)));
    }
}
