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
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueueLogAckTest {

    private static final LogConfig THREE_SEGMENTS = new LogConfig(300, 100, 1024 * 1024);

    @TempDir
    Path tempDir;

    @Test
    void acknowledgementsLiveInSidecarRangesAndDoNotRewriteDataSegments() throws Exception {
        Path directory = tempDir.resolve("sidecar-ranges");
        List<MessageContent> messages = messages(12);
        Map<String, byte[]> dataBefore = new TreeMap<>();

        try (QueueLog log = new QueueLog(directory, THREE_SEGMENTS)) {
            for (MessageContent message : messages) {
                log.append(message);
            }
            assertEquals(List.of(0L, 5L, 10L), bases(log), "12 small records roll as 5 + 5 + 2");

            for (Path data : segmentLogs(directory)) {
                dataBefore.put(data.getFileName().toString(), Files.readAllBytes(data));
            }

            log.acknowledge(3);
            log.acknowledge(1);
            log.acknowledge(2);
            assertTrue(log.isAcknowledged(1));
            assertTrue(log.isAcknowledged(2));
            assertTrue(log.isAcknowledged(3));
            assertFalse(log.isAcknowledged(0));
            assertFalse(log.isAcknowledged(4));
            assertEquals(List.of(new AckRange(1, 4)), log.acknowledgedRanges(),
                    "out-of-order acknowledgements are coalesced in the sidecar range set");
            assertEquals(0, log.reclaimedThrough());
            assertEquals(3, log.segments().size(), "a non-prefix acknowledgement must not delete a segment");

            for (Path data : segmentLogs(directory)) {
                assertArrayEquals(dataBefore.get(data.getFileName().toString()), Files.readAllBytes(data),
                        "acknowledgement state must not mutate the append-only data log");
            }
            assertTrue(Files.isRegularFile(directory.resolve(AckCheckpointFile.FILE_NAME)));
            assertFalse(Files.exists(directory.resolve(AckCheckpointFile.TEMP_FILE_NAME)));

            assertThrows(IllegalArgumentException.class, () -> log.acknowledge(-1));
            assertThrows(IllegalArgumentException.class, () -> log.acknowledge(12));
            assertEquals(List.of(new AckRange(1, 4)), log.acknowledgedRanges(),
                    "an invalid sequence must not partially alter acknowledgement state");
        }

        try (QueueLog reopened = new QueueLog(directory, THREE_SEGMENTS)) {
            assertEquals(12, reopened.nextSequence());
            assertEquals(12, reopened.recoveryReport().messages());
            assertEquals(0, reopened.reclaimedThrough());
            assertEquals(List.of(new AckRange(1, 4)), reopened.acknowledgedRanges());
            assertTrue(reopened.isAcknowledged(1));
            assertFalse(reopened.isAcknowledged(0));
            assertFalse(reopened.isAcknowledged(4));
            for (int seq = 0; seq < messages.size(); seq++) {
                assertArrayEquals(messages.get(seq).body(), reopened.read(seq).orElseThrow().content().body());
            }

            byte[] checkpointBeforeAppends = Files.readAllBytes(directory.resolve(AckCheckpointFile.FILE_NAME));
            assertEquals(12, reopened.append(message(50)));
            assertEquals(13, reopened.append(message(51)));
            assertArrayEquals(checkpointBeforeAppends,
                    Files.readAllBytes(directory.resolve(AckCheckpointFile.FILE_NAME)),
                    "appending data alone does not have to rewrite acknowledgement state");
        }

        try (QueueLog withUncheckpointedTail = new QueueLog(directory, THREE_SEGMENTS)) {
            assertEquals(14, withUncheckpointedTail.nextSequence());
            assertEquals(14, withUncheckpointedTail.recoveryReport().messages());
            assertEquals(List.of(new AckRange(1, 4)), withUncheckpointedTail.acknowledgedRanges());
            assertArrayEquals(message(51).body(), withUncheckpointedTail.read(13).orElseThrow().content().body());
        }
    }

    @Test
    void reclaimsWholeSegmentsOnlyAlongTheContiguousAcknowledgedPrefix() throws Exception {
        Path directory = tempDir.resolve("prefix-reclamation");
        try (QueueLog log = new QueueLog(directory, THREE_SEGMENTS)) {
            for (MessageContent message : messages(12)) {
                log.append(message);
            }
            assertEquals(List.of(0L, 5L, 10L), bases(log));

            log.acknowledgeAll(5, 6, 7, 8, 9);
            assertEquals(0, log.reclaimedThrough(),
                    "the middle segment is fully acknowledged but an earlier gap holds the low watermark");
            assertEquals(3, log.segments().size());
            assertEquals(List.of(new AckRange(5, 10)), log.acknowledgedRanges());

            log.acknowledgeAll(0, 1, 2, 3, 4);
            assertEquals(10, log.reclaimedThrough());
            assertEquals(List.of(10L), bases(log));
            assertEquals(List.of(), log.acknowledgedRanges(),
                    "ranges below the new low watermark are represented by the watermark itself");
            assertFalse(Files.exists(directory.resolve("00000000000000000000.log")));
            assertFalse(Files.exists(directory.resolve("00000000000000000000.index")));
            assertFalse(Files.exists(directory.resolve("00000000000000000005.log")));
            assertFalse(Files.exists(directory.resolve("00000000000000000005.index")));
            assertTrue(log.read(0).isEmpty(), "reclaimed sequences are no longer readable");
            assertTrue(log.read(5).isEmpty());
            assertTrue(log.isAcknowledged(4), "everything below the low watermark is acknowledged");
            assertTrue(log.isAcknowledged(9));
            assertFalse(log.isAcknowledged(10));
            assertFalse(log.read(10).isEmpty());

            assertEquals(12, log.append(message(30)));
            log.acknowledgeAll(10, 11);
            assertEquals(10, log.reclaimedThrough(), "the active segment contains a new unacknowledged tail");
            assertEquals(1, log.segments().size());
            log.acknowledge(12);
            assertEquals(13, log.reclaimedThrough());
            assertTrue(log.segments().isEmpty());
            assertTrue(log.read(12).isEmpty());
            assertEquals(13, log.append(message(31)));
        }

        try (QueueLog reopened = new QueueLog(directory, THREE_SEGMENTS)) {
            assertEquals(14, reopened.nextSequence());
            assertEquals(13, reopened.reclaimedThrough());
            assertEquals(List.of(13L), bases(reopened));
            assertTrue(reopened.isAcknowledged(12));
            assertFalse(reopened.isAcknowledged(13));
            assertArrayEquals(message(31).body(), reopened.read(13).orElseThrow().content().body());
        }
    }

    @Test
    void reclaimingEverySegmentKeepsTheNextSequenceForLaterAppendsAndRestart() throws Exception {
        Path directory = tempDir.resolve("all-reclaimed");
        try (QueueLog log = new QueueLog(directory, THREE_SEGMENTS)) {
            for (MessageContent message : messages(12)) {
                log.append(message);
            }
            for (long sequence = 0; sequence < 12; sequence++) {
                log.acknowledge(sequence);
            }
            assertEquals(12, log.nextSequence());
            assertEquals(12, log.reclaimedThrough());
            assertTrue(log.segments().isEmpty());
            assertTrue(segmentLogs(directory).isEmpty());
            assertTrue(indexFiles(directory).isEmpty());
            assertTrue(log.read(0).isEmpty());
            assertTrue(log.read(11).isEmpty());
            assertEquals(List.of(), log.acknowledgedRanges());

            assertEquals(12, log.append(message(42)));
            assertArrayEquals(message(42).body(), log.read(12).orElseThrow().content().body());
        }

        try (QueueLog reopened = new QueueLog(directory, THREE_SEGMENTS)) {
            assertEquals(13, reopened.nextSequence());
            assertEquals(12, reopened.reclaimedThrough());
            assertEquals(List.of(12L), bases(reopened));
            assertTrue(reopened.isAcknowledged(11));
            assertFalse(reopened.isAcknowledged(12));
            assertArrayEquals(message(42).body(), reopened.read(12).orElseThrow().content().body());
            reopened.acknowledge(12);
            assertEquals(13, reopened.reclaimedThrough());
            assertTrue(reopened.segments().isEmpty());
            assertEquals(13, reopened.append(message(43)));
        }

        try (QueueLog afterSecondReclaim = new QueueLog(directory, THREE_SEGMENTS)) {
            assertEquals(14, afterSecondReclaim.nextSequence());
            assertEquals(13, afterSecondReclaim.reclaimedThrough());
            assertTrue(afterSecondReclaim.isAcknowledged(12));
            assertArrayEquals(message(43).body(), afterSecondReclaim.read(13).orElseThrow().content().body());
        }
    }

    @Test
    void checkpointInterruptedAtEveryStageRecoversOnlyThePreviousOrPublishedState() throws Exception {
        for (CheckpointStage failAt : CheckpointStage.values()) {
            Path directory = tempDir.resolve("fault-" + failAt.name().toLowerCase());
            Path crashImage = tempDir.resolve("crash-image-" + failAt.name().toLowerCase());
            boolean[] armed = {false};
            CheckpointObserver observer = stage -> {
                if (armed[0] && stage == failAt) {
                    copyForCrash(directory, crashImage);
                    throw new IOException("simulated interruption at " + stage);
                }
            };
            QueueLog log = new QueueLog(directory, THREE_SEGMENTS, observer);
            try {
                for (MessageContent message : messages(12)) {
                    log.append(message);
                }
                log.acknowledge(0);
                armed[0] = true;
                IOException failure = assertThrows(IOException.class,
                        () -> log.acknowledgeAll(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11),
                        "the injected interruption must reach the caller at " + failAt);
                assertTrue(failure.getMessage().contains(failAt.name()), failure.getMessage());
                armed[0] = false;
            } finally {
                log.close();
            }

            boolean published = failAt == CheckpointStage.AFTER_REPLACE
                    || failAt == CheckpointStage.AFTER_DIRECTORY_FORCE;
            try (QueueLog recovered = new QueueLog(crashImage, THREE_SEGMENTS)) {
                assertEquals(12, recovered.nextSequence(), "the sequence space survives at " + failAt);
                assertFalse(Files.exists(crashImage.resolve(AckCheckpointFile.TEMP_FILE_NAME)),
                        "a temporary checkpoint is never authoritative and is cleaned up");
                if (!published) {
                    assertEquals(0, recovered.reclaimedThrough(), "only the previous checkpoint is visible at " + failAt);
                    assertEquals(List.of(0L, 5L, 10L), bases(recovered));
                    assertEquals(List.of(new AckRange(0, 1)), recovered.acknowledgedRanges());
                    assertTrue(recovered.isAcknowledged(0));
                    assertFalse(recovered.isAcknowledged(1));
                    assertEquals(12, recovered.recoveryReport().messages());
                    assertArrayEquals(message(11).body(), recovered.read(11).orElseThrow().content().body());
                } else {
                    assertEquals(12, recovered.reclaimedThrough(), "the committed checkpoint is visible at " + failAt);
                    assertTrue(recovered.segments().isEmpty());
                    assertTrue(segmentLogs(crashImage).isEmpty(),
                            "recovery finishes deleting the old generation below the committed low watermark");
                    assertEquals(List.of(), recovered.acknowledgedRanges());
                    for (long seq = 0; seq < 12; seq++) {
                        assertTrue(recovered.isAcknowledged(seq), "seq " + seq + " at " + failAt);
                    }
                    assertEquals(0, recovered.recoveryReport().messages());
                    assertTrue(recovered.read(11).isEmpty());
                    assertEquals(12, recovered.append(message(99)));
                }
            }
        }
    }

    @Test
    void anUncertainPostReplaceFailureDoesNotAppendIntoTheOldSegmentBeforeRetryingTheCheckpoint()
            throws Exception {
        Path directory = tempDir.resolve("retry-after-replace");
        boolean[] failOnce = {false};
        CheckpointObserver observer = stage -> {
            if (stage == CheckpointStage.AFTER_REPLACE && failOnce[0]) {
                failOnce[0] = false;
                throw new IOException("simulated failure after atomic replacement");
            }
        };
        try (QueueLog log = new QueueLog(directory, THREE_SEGMENTS, observer)) {
            for (MessageContent message : messages(12)) {
                log.append(message);
            }
            log.acknowledge(0);
            failOnce[0] = true;
            assertThrows(IOException.class,
                    () -> log.acknowledgeAll(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11));
            assertEquals(0, log.reclaimedThrough(),
                    "in-memory reclamation waits until the checkpoint write returns normally");
            assertEquals(3, log.segments().size());

            assertEquals(12, log.append(message(77)),
                    "append retries the pending checkpoint before choosing a segment");
            assertEquals(12, log.reclaimedThrough());
            assertEquals(List.of(12L), bases(log), "the new message must not be appended below the reclaimed boundary");
            assertFalse(Files.exists(directory.resolve("00000000000000000000.log")));
            assertArrayEquals(message(77).body(), log.read(12).orElseThrow().content().body());
        }

        try (QueueLog reopened = new QueueLog(directory, THREE_SEGMENTS)) {
            assertEquals(13, reopened.nextSequence());
            assertEquals(12, reopened.reclaimedThrough());
            assertTrue(reopened.isAcknowledged(11));
            assertFalse(reopened.isAcknowledged(12));
            assertArrayEquals(message(77).body(), reopened.read(12).orElseThrow().content().body());
        }
    }

    @Test
    void rejectsACorruptCheckpointInsteadOfSilentlyForgettingAcknowledgements() throws Exception {
        Path directory = tempDir.resolve("corrupt-checkpoint");
        try (QueueLog log = new QueueLog(directory, THREE_SEGMENTS)) {
            for (MessageContent message : messages(3)) {
                log.append(message);
            }
            log.acknowledge(1);
        }
        Path checkpoint = directory.resolve(AckCheckpointFile.FILE_NAME);
        byte[] corrupt = Files.readAllBytes(checkpoint);
        corrupt[corrupt.length - 1] ^= 0x55;
        Files.write(checkpoint, corrupt, StandardOpenOption.TRUNCATE_EXISTING);

        assertThrows(CorruptedLogException.class, () -> new QueueLog(directory, THREE_SEGMENTS),
                "a checkpoint with a bad CRC must not be treated as an empty acknowledged set");
    }

    @Test
    void acknowledgementForcesEveryAppendedSequenceBeforeItPublishesTheCheckpoint() throws Exception {
        Path directory = tempDir.resolve("force-data-before-checkpoint");
        QueueLog[] holder = new QueueLog[1];
        boolean[] unforcedWhenCheckpointOpens = {true};
        CheckpointObserver observer = stage -> {
            if (stage == CheckpointStage.BEFORE_TEMP_OPEN) {
                try {
                    unforcedWhenCheckpointOpens[0] = hasUnforcedData(holder[0]);
                } catch (ReflectiveOperationException failure) {
                    throw new IOException(failure);
                }
            }
        };
        try (QueueLog log = new QueueLog(directory, THREE_SEGMENTS, observer)) {
            holder[0] = log;
            for (MessageContent message : messages(7)) {
                log.append(message);
            }
            assertTrue(hasUnforcedData(log), "appends alone leave durable forcing to the caller");
            log.acknowledge(0);
            assertFalse(unforcedWhenCheckpointOpens[0],
                    "all appended data, including the unacknowledged tail, is forced before the checkpoint");
            assertFalse(hasUnforcedData(log));

            unforcedWhenCheckpointOpens[0] = true;
            log.append(message(70));
            assertTrue(hasUnforcedData(log));
            log.acknowledge(1);
            assertFalse(unforcedWhenCheckpointOpens[0],
                    "a later acknowledgement also forces the new unforced tail before publishing");
            assertFalse(hasUnforcedData(log));
        }
    }

    @Test
    void reopenedSegmentsAreConservativelyForcedBeforeTheFirstCheckpoint() throws Exception {
        Path directory = tempDir.resolve("force-reopened-before-checkpoint");
        try (QueueLog original = new QueueLog(directory, THREE_SEGMENTS)) {
            for (MessageContent message : messages(3)) {
                original.append(message);
            }
            // Deliberately no forceData() here: a reopen cannot assume these came from
            // this process's successful append path, nor that the prior close forced them.
        }
        QueueLog[] holder = new QueueLog[1];
        boolean[] unforcedWhenCheckpointOpens = {false};
        CheckpointObserver observer = stage -> {
            if (stage == CheckpointStage.BEFORE_TEMP_OPEN) {
                try {
                    unforcedWhenCheckpointOpens[0] = hasUnforcedData(holder[0]);
                } catch (ReflectiveOperationException failure) {
                    throw new IOException(failure);
                }
            }
        };
        try (QueueLog reopened = new QueueLog(directory, THREE_SEGMENTS, observer)) {
            holder[0] = reopened;
            assertTrue(hasUnforcedData(reopened),
                    "a recovered segment must not be mistaken for data already forced by this instance");
            reopened.acknowledge(1);
            assertFalse(unforcedWhenCheckpointOpens[0],
                    "the checkpoint must force recovered data before publishing nextSequence");
            assertFalse(hasUnforcedData(reopened));
        }

        try (QueueLog readBack = new QueueLog(directory, THREE_SEGMENTS)) {
            assertTrue(readBack.isAcknowledged(1));
            assertArrayEquals(message(1).body(), readBack.read(1).orElseThrow().content().body());
        }
    }

    @Test
    void aLowWatermarkInsideASegmentFailsBeforeDeletingOrTruncatingAnything() throws Exception {
        Path directory = tempDir.resolve("low-watermark-inside-segment");
        try (QueueLog log = new QueueLog(directory, THREE_SEGMENTS)) {
            for (MessageContent message : messages(12)) {
                log.append(message);
            }
        }
        // Well-formed, CRC-valid checkpoint whose low watermark 7 points into [5, 10).
        AckCheckpointFile.write(directory, new AckCheckpoint(12, 7, List.of()), CheckpointObserver.NONE);
        Map<String, byte[]> before = new TreeMap<>();
        try (Stream<Path> files = Files.list(directory)) {
            for (Path file : files.filter(Files::isRegularFile).toList()) {
                if (file.getFileName().toString().endsWith(".log")
                        || file.getFileName().toString().endsWith(".index")) {
                    before.put(file.getFileName().toString(), Files.readAllBytes(file));
                }
            }
        }

        CorruptedLogException failure = assertThrows(CorruptedLogException.class,
                () -> new QueueLog(directory, THREE_SEGMENTS));
        assertTrue(failure.getMessage().contains("splits segment"), failure.getMessage());
        for (Map.Entry<String, byte[]> original : before.entrySet()) {
            assertArrayEquals(original.getValue(), Files.readAllBytes(directory.resolve(original.getKey())),
                    "failed preflight must not unlink or alter " + original.getKey());
        }
    }

    @Test
    void aCheckpointLongerThanTheValidLogFailsBeforeTruncatingTheNewestInvalidTail() throws Exception {
        Path directory = tempDir.resolve("checkpoint-longer-than-log");
        try (QueueLog log = new QueueLog(directory, THREE_SEGMENTS)) {
            for (MessageContent message : messages(3)) {
                log.append(message);
            }
        }
        Path data = segmentLogs(directory).get(0);
        byte[] valid = Files.readAllBytes(data);
        byte[] withGarbageTail = Arrays.copyOf(valid, valid.length + 13);
        Arrays.fill(withGarbageTail, valid.length, withGarbageTail.length, (byte) 0x5A);
        Files.write(data, withGarbageTail);
        AckCheckpointFile.write(directory, new AckCheckpoint(4, 0, List.of(new AckRange(0, 1))),
                CheckpointObserver.NONE);

        assertThrows(CorruptedLogException.class, () -> new QueueLog(directory, THREE_SEGMENTS));
        assertArrayEquals(withGarbageTail, Files.readAllBytes(data),
                "a checkpoint mismatch must be reported before tail repair modifies the data file");
    }

    @Test
    void reopeningRemovesOrphanIndexFilesBelowTheCommittedLowWatermark() throws Exception {
        Path directory = tempDir.resolve("orphan-reclaimed-indexes");
        try (QueueLog log = new QueueLog(directory, THREE_SEGMENTS)) {
            for (MessageContent message : messages(12)) {
                log.append(message);
            }
            for (long sequence = 0; sequence < 12; sequence++) {
                log.acknowledge(sequence);
            }
        }
        Path orphan = directory.resolve("00000000000000000000.index");
        Path orphanTemp = directory.resolve("00000000000000000005.index.tmp");
        Files.write(orphan, new byte[]{1, 2, 3});
        Files.write(orphanTemp, new byte[]{4, 5, 6});

        try (QueueLog reopened = new QueueLog(directory, THREE_SEGMENTS)) {
            assertEquals(12, reopened.nextSequence());
            assertFalse(Files.exists(orphan));
            assertFalse(Files.exists(orphanTemp));
        }
    }

    @Test
    void aFailedObsoleteSegmentDeletionKeepsLaterSegmentsRecoverableAfterRestart() throws Exception {
        Path directory = tempDir.resolve("partial-obsolete-delete");
        Path blockedIndex = directory.resolve("00000000000000000000.index");
        Path blockedChild = blockedIndex.resolve("busy");
        try (QueueLog log = new QueueLog(directory, THREE_SEGMENTS)) {
            for (MessageContent message : messages(12)) {
                log.append(message);
            }
            for (long sequence = 1; sequence < 12; sequence++) {
                log.acknowledge(sequence);
            }
            // Make the first obsolete index impossible to delete without relying on
            // platform-specific file permissions. The other two segments are removable.
            Files.delete(blockedIndex);
            Files.createDirectory(blockedIndex);
            Files.writeString(blockedChild, "in use");

            assertThrows(IOException.class, () -> log.acknowledge(0));
            assertEquals(12, log.reclaimedThrough(),
                    "the checkpoint with the published low watermark remains authoritative");
            assertTrue(log.segments().isEmpty());
            assertTrue(Files.exists(directory.resolve("00000000000000000005.log")),
                    "a failure on an earlier obsolete segment must not delete a later segment");
            assertTrue(Files.exists(directory.resolve("00000000000000000010.log")),
                    "all later obsolete segments must be left for the next retry");
            assertThrows(IOException.class, log::close,
                    "the still-blocked cleanup must keep reporting its failure");
        }

        Files.delete(blockedChild);
        Files.delete(blockedIndex);
        try (QueueLog reopened = new QueueLog(directory, THREE_SEGMENTS)) {
            assertEquals(12, reopened.nextSequence(),
                    "restart after clearing the transient deletion failure must preserve nextSequence");
            assertEquals(12, reopened.reclaimedThrough());
            assertTrue(reopened.segments().isEmpty());
            assertTrue(segmentLogs(directory).isEmpty(), "recovery must finish the authorized cleanup");
            assertTrue(indexFiles(directory).isEmpty());
            assertEquals(12, reopened.append(message(90)),
                    "the recovered log must accept the first post-reclamation append");
        }
    }

    @Test
    void recoveryToleratesAHoleAmongSegmentsBelowTheCommittedLowWatermark() throws Exception {
        Path directory = tempDir.resolve("obsolete-hole");
        try (QueueLog log = new QueueLog(directory, THREE_SEGMENTS)) {
            for (MessageContent message : messages(12)) {
                log.append(message);
            }
            log.forceData();
        }
        // This is the shape left by the old cleanup loop when deleting segment 0 failed
        // after the checkpoint had authorized removal of every segment below seq 12.
        AckCheckpointFile.write(directory, new AckCheckpoint(12, 12, List.of()), CheckpointObserver.NONE);
        for (String base : List.of("00000000000000000005", "00000000000000000010")) {
            Files.delete(directory.resolve(base + ".log"));
            Files.delete(directory.resolve(base + ".index"));
        }
        assertTrue(Files.exists(directory.resolve("00000000000000000000.log")));
        assertTrue(Files.exists(directory.resolve("00000000000000000000.index")));

        try (QueueLog reopened = new QueueLog(directory, THREE_SEGMENTS)) {
            assertEquals(12, reopened.nextSequence(),
                    "a residual obsolete segment below the checkpoint must not hide nextSequence");
            assertEquals(12, reopened.reclaimedThrough());
            assertTrue(reopened.segments().isEmpty());
            assertTrue(segmentLogs(directory).isEmpty(),
                    "recovery must clean residual obsolete segments even with a hole between them");
            assertTrue(indexFiles(directory).isEmpty());
        }
    }

    private static List<MessageContent> messages(int count) {
        List<MessageContent> result = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            result.add(message(i));
        }
        return result;
    }

    private static MessageContent message(int seed) {
        byte[] body = new byte[10];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) (seed * 31 + i);
        }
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

    private static List<Long> bases(QueueLog log) {
        return log.segments().stream().map(SegmentInfo::baseSequence).toList();
    }

    private static boolean hasUnforcedData(QueueLog log) throws ReflectiveOperationException {
        Field segmentsField = QueueLog.class.getDeclaredField("segments");
        segmentsField.setAccessible(true);
        for (Object segment : (List<?>) segmentsField.get(log)) {
            Field unforced = segment.getClass().getDeclaredField("unforced");
            unforced.setAccessible(true);
            if (unforced.getBoolean(segment)) {
                return true;
            }
        }
        return false;
    }

    private static List<Path> segmentLogs(Path directory) throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            return files.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".log"))
                    .sorted()
                    .toList();
        }
    }

    private static List<Path> indexFiles(Path directory) throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            return files.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".index"))
                    .sorted()
                    .toList();
        }
    }

    /**
     * The fault hook runs while the original instance still owns its writer lock. A copy of
     * the directory at that exact point is the state a process crash would leave behind.
     */
    private static void copyForCrash(Path source, Path target) throws IOException {
        Files.createDirectories(target);
        try (Stream<Path> paths = Files.walk(source)) {
            for (Path path : paths.filter(Files::isRegularFile).toList()) {
                if (path.getFileName().toString().equals(".lock")) {
                    continue;
                }
                Files.copy(path, target.resolve(source.relativize(path)), StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }
}
