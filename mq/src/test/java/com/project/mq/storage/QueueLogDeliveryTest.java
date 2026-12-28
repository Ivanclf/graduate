package com.project.mq.storage;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueueLogDeliveryTest {

    @TempDir
    Path tempDir;

    @Test
    void deliveryAttemptsPersistBeforeReturnAndSurviveReopenWithoutChangingAcknowledgedData()
            throws Exception {
        Path directory = tempDir.resolve("delivery-attempts");
        byte[] firstData;
        byte[] secondData;
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            for (int seq = 0; seq < 4; seq++) {
                assertEquals(seq, log.append(message("m" + seq)));
            }
            firstData = segmentBytes(directory);
            assertFalse(log.wasDeliveryAttempted(0));
            log.recordDeliveryAttempt(0);
            log.recordDeliveryAttempt(2);
            assertTrue(log.wasDeliveryAttempted(0));
            assertFalse(log.wasDeliveryAttempted(1));
            assertTrue(log.wasDeliveryAttempted(2));
            assertFalse(log.isAcknowledged(0), "a delivery attempt is not an acknowledgement");
            secondData = segmentBytes(directory);
            assertArrayEquals(firstData, secondData, "delivery state must stay out of the data log");
            assertTrue(Files.isRegularFile(directory.resolve(DeliveryCheckpointFile.FILE_NAME)));
            assertFalse(Files.exists(directory.resolve(DeliveryCheckpointFile.TEMP_FILE_NAME)));

            // This is deliberately a no-op after the first durable record.
            log.recordDeliveryAttempt(0);
        }

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertArrayEquals(secondData, segmentBytes(directory));
            assertTrue(reopened.wasDeliveryAttempted(0));
            assertFalse(reopened.wasDeliveryAttempted(1));
            assertTrue(reopened.wasDeliveryAttempted(2));
            assertFalse(reopened.wasDeliveryAttempted(3));
            assertFalse(reopened.isAcknowledged(0));

            reopened.acknowledgeAll(0, 1, 2, 3);
            assertEquals(4, reopened.reclaimedThrough());
            assertFalse(reopened.wasDeliveryAttempted(0), "reclaimed sequences have no retained delivery flag");
            assertFalse(reopened.wasDeliveryAttempted(2));
            reopened.append(message("later"));
            assertFalse(reopened.wasDeliveryAttempted(4));
        }

        try (QueueLog reopenedAgain = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(4, reopenedAgain.reclaimedThrough());
            assertFalse(reopenedAgain.wasDeliveryAttempted(0));
            assertFalse(reopenedAgain.wasDeliveryAttempted(2));
            assertFalse(reopenedAgain.wasDeliveryAttempted(3));
            assertFalse(reopenedAgain.isAcknowledged(4));
        }
    }

    @Test
    void deliveryAttemptRejectsUnassignedSequencesWithoutCreatingAFile() throws Exception {
        Path directory = tempDir.resolve("delivery-bounds");
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            log.append(message("only"));
            assertThrows(IllegalArgumentException.class, () -> log.recordDeliveryAttempt(-1));
            assertThrows(IllegalArgumentException.class, () -> log.recordDeliveryAttempt(1));
            assertThrows(IllegalArgumentException.class, () -> log.recordDeliveryAttempt(99));
            assertFalse(Files.exists(directory.resolve(DeliveryCheckpointFile.FILE_NAME)));
        }
    }

    @Test
    void corruptDeliveryCheckpointFailsClosedInsteadOfForgettingAttempts() throws Exception {
        Path directory = tempDir.resolve("delivery-corrupt");
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            log.append(message("first"));
            log.recordDeliveryAttempt(0);
        }
        Path checkpoint = directory.resolve(DeliveryCheckpointFile.FILE_NAME);
        byte[] bytes = Files.readAllBytes(checkpoint);
        bytes[bytes.length - 1] ^= 0x5A;
        Files.write(checkpoint, bytes);
        assertThrows(CorruptedLogException.class, () -> new QueueLog(directory, LogConfig.defaults()));
    }

    @Test
    void deliveryCheckpointAheadOfRepairableLogTailFailsBeforeTruncatingTheData() throws Exception {
        Path directory = tempDir.resolve("delivery-ahead");
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            log.append(message("first"));
            log.append(message("second"));
            log.recordDeliveryAttempt(1);
        }
        Path data;
        try (var files = Files.list(directory)) {
            data = files.filter(path -> path.getFileName().toString().endsWith(".log"))
                    .findFirst().orElseThrow();
        }
        try (FileChannel channel = FileChannel.open(data, StandardOpenOption.WRITE)) {
            channel.truncate(Files.size(data) - 1);
        }
        byte[] damaged = Files.readAllBytes(data);
        CorruptedLogException failure = assertThrows(CorruptedLogException.class,
                () -> new QueueLog(directory, LogConfig.defaults()));
        assertTrue(failure.getMessage().contains("delivery checkpoint records next sequence"),
                failure.getMessage());
        assertArrayEquals(damaged, Files.readAllBytes(data),
                "the repairable invalid tail must not be truncated before delivery metadata is validated");
    }

    @Test
    void temporaryDeliveryCheckpointIsNeverAuthoritativeAndIsRemovedOnRecovery() throws Exception {
        Path directory = tempDir.resolve("delivery-temp");
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            log.append(message("first"));
            log.recordDeliveryAttempt(0);
        }
        Files.write(directory.resolve(DeliveryCheckpointFile.TEMP_FILE_NAME),
                new byte[]{1, 2, 3, 4, 5});
        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertTrue(reopened.wasDeliveryAttempted(0));
            assertFalse(Files.exists(directory.resolve(DeliveryCheckpointFile.TEMP_FILE_NAME)));
        }
    }

    private static byte[] segmentBytes(Path directory) throws IOException {
        try (var files = Files.list(directory)) {
            Path data = files.filter(path -> path.getFileName().toString().endsWith(".log"))
                    .findFirst().orElseThrow();
            return Files.readAllBytes(data);
        }
    }

    private static MessageContent message(String body) {
        byte[] payload = body.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] header = ByteBuffer.allocate(15)
                .putShort((short) 60)
                .putShort((short) 0)
                .putLong(payload.length)
                .putShort((short) 0x1000)
                .put((byte) 2)
                .array();
        List<AmqpFrame> frames = new ArrayList<>();
        frames.add(new AmqpFrame(AmqpFrameType.HEADER, 1, header));
        if (payload.length > 0) {
            frames.add(new AmqpFrame(AmqpFrameType.BODY, 1, payload));
        }
        return new MessageContent(frames);
    }
}
