package com.project.mq.storage;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class QueueLogZeroTailRecoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void zeroByteTailSegmentDoesNotSealThePreviousRecoverableTail() throws Exception {
        Path directory = tempDir.resolve("zero-tail");
        LogConfig config = new LogConfig(250, 1, 100_000);
        try (QueueLog log = new QueueLog(directory, config)) {
            for (int i = 0; i < 4; i++) {
                log.append(message(i));
            }
        }
        List<Path> logs;
        try (Stream<Path> files = Files.list(directory)) {
            logs = files.filter(path -> path.toString().endsWith(".log")).sorted().toList();
        }
        Path newest = logs.get(logs.size() - 1);
        long size = Files.size(newest);
        try (FileChannel channel = FileChannel.open(newest, StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.wrap(new byte[]{0x55}), size - 1);
        }
        Files.createFile(directory.resolve("00000000000000000004.log"));

        try (QueueLog reopened = new QueueLog(directory, config)) {
            assertEquals(3, reopened.nextSequence());
            assertEquals(111, reopened.recoveryReport().discardedTailBytes());
            assertEquals(2, reopened.segments().size());
            assertEquals(3, reopened.append(message(10)));
        }
    }

    private static MessageContent message(int seed) {
        byte[] body = new byte[64];
        java.util.Arrays.fill(body, (byte) seed);
        byte[] header = ByteBuffer.allocate(15).putShort((short) 60).putShort((short) 0)
                .putLong(body.length).putShort((short) 0x1000).put((byte) 2).array();
        return new MessageContent(List.of(new AmqpFrame(AmqpFrameType.HEADER, 1, header),
                new AmqpFrame(AmqpFrameType.BODY, 1, body)));
    }
}
