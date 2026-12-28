package com.project.mq.storage;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.zip.CRC32C;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression coverage for P1-07 (durable deletion barrier) and P1-08 (v2 acknowledgement
 * checkpoint bad tail). Tests here use only storage APIs and package-private seams.
 */
class ReviewStorageP1Test {

    /** Mirrors AckCheckpointFile's private layout: 28-byte header + 16-byte range + 4-byte CRC. */
    private static final int HEADER_BYTES = 28;
    private static final int RANGE_BYTES = 16;
    private static final int TRAILER_BYTES = 4;
    private static final int RANGE_COUNT_OFFSET = 24;
    private static final int VERSION_OFFSET = 4;
    private static final int RECLAIMED_THROUGH_OFFSET = 16;
    private static final int FIRST_RANGE_OFFSET = HEADER_BYTES;

    @TempDir
    Path tempDir;

    // ---------------------------------------------------------------------------------
    // P1-08: v2 acknowledgement checkpoint recovery
    // ---------------------------------------------------------------------------------

    @Test
    void v2CompleteZeroTailStillOpensQueueAndNextAckRewritesFullSnapshot() throws Exception {
        Path directory = tempDir.resolve("v2-complete-bad-tail");
        Path file = writeV2Checkpoint(directory);
        Files.write(file, new byte[AckCheckpointFile.DELTA_BYTES], StandardOpenOption.APPEND);
        long damagedLength = Files.size(file);

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(160, reopened.nextSequence());
            assertAcknowledgedRange(reopened, 0, 100);
            assertEquals(damagedLength, Files.size(file),
                    "opening a recoverable bad tail must not require rewriting the checkpoint");

            reopened.acknowledge(100);
            assertStrictSnapshot(file, 101);
        }

        try (QueueLog again = new QueueLog(directory, LogConfig.defaults())) {
            assertAcknowledgedRange(again, 0, 101);
            assertEquals(160, again.nextSequence());
        }
    }

    @Test
    void v2ShortAppendedTailIsTrimmedAndNextAckRewritesFullSnapshot() throws Exception {
        Path directory = tempDir.resolve("v2-short-appended-tail");
        Path file = writeV2Checkpoint(directory);
        Files.write(file, new byte[]{9, 8, 7, 6, 5, 4, 3, 2, 1, 10, 11, 12, 13},
                StandardOpenOption.APPEND);
        long damagedLength = Files.size(file);

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertAcknowledgedRange(reopened, 0, 100);
            assertEquals(damagedLength, Files.size(file));
            reopened.acknowledge(100);
            assertStrictSnapshot(file, 101);
        }

        try (QueueLog again = new QueueLog(directory, LogConfig.defaults())) {
            assertAcknowledgedRange(again, 0, 101);
        }
    }

    @Test
    void v2FileCutInsideLastDeltaKeepsEarlierDeltasAndNextAckRewritesFullSnapshot() throws Exception {
        Path directory = tempDir.resolve("v2-cut-inside-delta");
        Path file = writeV2Checkpoint(directory);
        byte[] complete = Files.readAllBytes(file);
        // Keep 13 bytes of the last (20-byte) delta: the final ACK is torn, earlier ones survive.
        Files.write(file, java.util.Arrays.copyOf(complete, complete.length - 7),
                StandardOpenOption.TRUNCATE_EXISTING);
        long damagedLength = Files.size(file);

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertAcknowledgedRange(reopened, 0, 99);
            assertFalse(reopened.isAcknowledged(99), "a torn final delta must not be applied");
            assertEquals(damagedLength, Files.size(file));
            reopened.acknowledge(99);
            assertStrictSnapshot(file, 100);
        }

        try (QueueLog again = new QueueLog(directory, LogConfig.defaults())) {
            assertAcknowledgedRange(again, 0, 100);
            assertFalse(again.isAcknowledged(100));
        }
    }

    @Test
    void v2CrcBitFlippedTailDropsOnlyTheDamagedDeltaAndNextAckRewritesFullSnapshot() throws Exception {
        Path directory = tempDir.resolve("v2-crc-bit-flip");
        Path file = writeV2Checkpoint(directory);
        byte[] complete = Files.readAllBytes(file);
        complete[complete.length - 1] ^= 0x01;
        Files.write(file, complete, StandardOpenOption.TRUNCATE_EXISTING);
        long damagedLength = Files.size(file);

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertAcknowledgedRange(reopened, 0, 99);
            assertFalse(reopened.isAcknowledged(99), "a CRC-damaged delta must be discarded, not trusted");
            assertEquals(damagedLength, Files.size(file));
            reopened.acknowledge(99);
            assertStrictSnapshot(file, 100);
        }

        try (QueueLog again = new QueueLog(directory, LogConfig.defaults())) {
            assertAcknowledgedRange(again, 0, 100);
            assertFalse(again.isAcknowledged(100));
        }
    }

    @Test
    void v2CrcValidButInvalidFieldDeltaIsDiscardedAsTail() throws Exception {
        long[][] invalidFields = {
                {0L, 100L},    // end < previous nextSequence (goes backwards)
                {160L, 160L},  // sequence >= end
                {-1L, 160L},   // sequence below the reclaimed low watermark
        };
        for (long[] fields : invalidFields) {
            Path directory = tempDir.resolve("v2-invalid-field-" + fields[0] + "-" + fields[1]);
            Path file = writeV2Checkpoint(directory);
            Files.write(file, delta(fields[0], fields[1]), StandardOpenOption.APPEND);
            long damagedLength = Files.size(file);

            try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
                assertAcknowledgedRange(reopened, 0, 100);
                assertEquals(damagedLength, Files.size(file));
            }
        }
    }

    @Test
    void v2CrcValidDuplicateAcknowledgementDeltaIsDiscardedAsTail() throws Exception {
        Path directory = tempDir.resolve("v2-duplicate-ack-delta");
        Path file = writeV2Checkpoint(directory);
        // Sequence 50 is already acknowledged by the valid prefix. A writer never emits
        // a no-op delta, so a CRC-valid record claiming a later end is still a bad tail.
        Files.write(file, delta(1000L, 50L), StandardOpenOption.APPEND);
        long damagedLength = Files.size(file);

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(160, reopened.nextSequence(),
                    "a duplicate no-op delta must not advance the checkpoint beyond the log");
            assertAcknowledgedRange(reopened, 0, 100);
            assertEquals(damagedLength, Files.size(file));
        }
    }

    @Test
    void v2BadTailRewriteFailureLeavesRecoverableImageAndRetries() throws Exception {
        Path directory = tempDir.resolve("v2-rewrite-failure");
        Path file = writeV2Checkpoint(directory);
        Files.write(file, new byte[AckCheckpointFile.DELTA_BYTES], StandardOpenOption.APPEND);
        byte[] damaged = Files.readAllBytes(file);
        AckCheckpointFile.Decoded recovered = AckCheckpointFile.read(directory).orElseThrow();
        assertTrue(recovered.discardedTail());
        assertArrayEquals(damaged, Files.readAllBytes(file),
                "read-only recovery must leave the recoverable bad-tail image untouched");

        boolean[] failOnce = {true};
        CheckpointObserver failBeforeReplace = stage -> {
            if (stage == CheckpointStage.AFTER_TEMP_FORCE && failOnce[0]) {
                failOnce[0] = false;
                throw new IOException("injected rewrite force failure");
            }
        };
        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults(), failBeforeReplace)) {
            assertAcknowledgedRange(reopened, 0, 100);
            IOException failure = assertThrows(IOException.class, () -> reopened.acknowledge(100));
            assertTrue(failure.getMessage().contains("injected rewrite force failure"), failure.getMessage());
            assertArrayEquals(damaged, Files.readAllBytes(file),
                    "a rewrite that fails before atomic replace must leave the recoverable bad-tail image intact");
            reopened.retryPendingAcknowledgements();
            assertStrictSnapshot(file, 101);
        }
        assertFalse(Files.exists(AckCheckpointFile.temporaryPath(directory)),
                "the successful retry must not leave a checkpoint temporary file");
    }

    @Test
    void v2RecoveredQueueStillRetriesAFailedSnapshotRewrite() throws Exception {
        Path directory = tempDir.resolve("v2-recovered-snapshot-retry");
        Path file = writeV2Checkpoint(directory);
        Files.write(file, new byte[AckCheckpointFile.DELTA_BYTES], StandardOpenOption.APPEND);
        boolean[] failOnce = {true};
        CheckpointObserver observer = stage -> {
            if (stage == CheckpointStage.BEFORE_TEMP_OPEN && failOnce[0]) {
                failOnce[0] = false;
                throw new IOException("simulated snapshot rewrite failure");
            }
        };

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults(), observer)) {
            assertAcknowledgedRange(reopened, 0, 100);
            IOException failure = assertThrows(IOException.class, () -> reopened.acknowledge(100),
                    "the snapshot rewrite after recovery must propagate a write failure");
            assertTrue(failure.getMessage().contains("simulated snapshot rewrite failure"),
                    failure.getMessage());
            assertTrue(reopened.isAcknowledged(100),
                    "a failed checkpoint write keeps the acknowledgement pending for retry");

            reopened.retryPendingAcknowledgements();
            assertStrictSnapshot(file, 101);
        }

        try (QueueLog again = new QueueLog(directory, LogConfig.defaults())) {
            assertAcknowledgedRange(again, 0, 101);
        }
    }

    @Test
    void v2FailedTailRepairPropagatesAndCanBeRetriedAfterTheFileIsWritableAgain() throws Exception {
        Path directory = tempDir.resolve("v2-trim-retry");
        Path file = writeV2Checkpoint(directory);
        Files.write(file, new byte[AckCheckpointFile.DELTA_BYTES], StandardOpenOption.APPEND);
        byte[] damaged = Files.readAllBytes(file);

        final Object restriction = makeReadOnly(file);
        Assumptions.assumeTrue(restriction != null,
                "filesystem cannot make the checkpoint file read-only for this test");
        boolean restored = false;
        try {
            try (FileChannel ignored = FileChannel.open(file, StandardOpenOption.WRITE)) {
                Assumptions.assumeTrue(false, "write-open is still permitted; skipping permission-based fault");
            } catch (IOException expectedDenied) {
                // The write-open below must fail for the trim to be unperformable.
            }
            try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
                assertAcknowledgedRange(reopened, 0, 100);
                assertArrayEquals(damaged, Files.readAllBytes(file),
                        "opening with a read-only checkpoint must not attempt a repair write");
                restoreWritable(file, restriction);
                restored = true;
                reopened.acknowledge(100);
                assertStrictSnapshot(file, 101);
            }
        } finally {
            if (!restored) {
                restoreWritable(file, restriction);
            }
        }

        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertAcknowledgedRange(reopened, 0, 101);
        }
    }

    @Test
    void obsoleteSegmentsAreDeletedWithoutBlockingOpenOnDamagedPayload() throws Exception {
        Path directory = tempDir.resolve("obsolete-damaged-segment");
        LogConfig config = new LogConfig(400, 64);
        Path firstSegment;
        try (QueueLog log = new QueueLog(directory, config)) {
            for (MessageContent message : messages(20)) {
                log.append(message);
            }
            assertTrue(log.segments().size() > 1, "setup must roll over into a sealed segment");
            firstSegment = directory.resolve(String.format("%020d.log",
                    log.segments().get(0).baseSequence()));
            for (int sequence = 0; sequence < 20; sequence++) {
                log.acknowledge(sequence);
            }
            assertTrue(log.reclaimedThrough() > 0, "acknowledging everything must advance the checkpoint base");
        }
        // Simulate a crash after the checkpoint was published but before stale files were removed.
        try (var files = Files.list(directory)) {
            for (Path remaining : files.filter(path -> path.getFileName().toString().endsWith(".log")).toList()) {
                Files.delete(remaining);
            }
        }
        Path staleSegment = directory.resolve("00000000000000000000.log");
        Files.write(staleSegment, new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9});

        try (QueueLog reopened = new QueueLog(directory, config)) {
            assertEquals(20, reopened.nextSequence(), "all sequences were reclaimed by the checkpoint");
            assertTrue(reopened.isAcknowledged(19));
            assertFalse(Files.exists(staleSegment),
                    "an obsolete segment below the checkpoint base must be removed without decoding");
        }
    }

    @Test
    void durableQueueDefinitionEqualityComparesByteArrayArgumentsByContent() throws Exception {
        Map<String, Object> firstArguments = new java.util.LinkedHashMap<>();
        firstArguments.put("x-meta-blob", new byte[]{1, 2, 3});
        firstArguments.put("x-meta-list", List.of(new byte[]{4, 5}));
        QueueDefinition first = new QueueDefinition("byte-args", false, false, firstArguments);
        Map<String, Object> secondArguments = new java.util.LinkedHashMap<>();
        secondArguments.put("x-meta-blob", new byte[]{1, 2, 3});
        secondArguments.put("x-meta-list", List.of(new byte[]{4, 5}));
        QueueDefinition second = new QueueDefinition("byte-args", false, false, secondArguments);
        assertEquals(first, second);
        assertEquals(first.hashCode(), second.hashCode());

        QueueDefinition decoded = QueueMetadataFile.decode(
                QueueMetadataFile.encode(first), tempDir.resolve("queue.meta"));
        assertEquals(first, decoded,
                "a persisted declaration with a byte[] argument must equal a freshly decoded one");
    }

    @Test
    void symlinkedSegmentAndTemporaryCheckpointAreNotFollowed() throws Exception {
        Path directory = tempDir.resolve("symlink-segment");
        LogConfig config = LogConfig.defaults();
        try (QueueLog log = new QueueLog(directory, config)) {
            log.append(message(1));
        }
        Path segment;
        try (var files = Files.list(directory)) {
            segment = files.filter(path -> path.getFileName().toString().endsWith(".log"))
                    .findFirst().orElseThrow();
        }
        Path outside = tempDir.resolve("outside-segment-target");
        Files.move(segment, outside);
        long outsideSize = Files.size(outside);
        try {
            Files.createSymbolicLink(segment, outside);
        } catch (UnsupportedOperationException | IOException unavailable) {
            Assumptions.abort("filesystem cannot create a symlink: " + unavailable);
        }
        assertThrows(IOException.class, () -> new QueueLog(directory, config),
                "recovery must refuse to follow a symlinked segment");
        assertEquals(outsideSize, Files.size(outside),
                "a refused recovery must not truncate or modify the symlink target");

        Path checkpointDirectory = tempDir.resolve("symlink-checkpoint-temp");
        try (QueueLog log = new QueueLog(checkpointDirectory, config)) {
            log.append(message(2));
        }
        Path target = tempDir.resolve("outside-checkpoint-target");
        Files.writeString(target, "untouched");
        Path temporary = AckCheckpointFile.temporaryPath(checkpointDirectory);
        try (QueueLog log = new QueueLog(checkpointDirectory, config)) {
            // Recovery removes a leftover checkpoint temp before opening, so create the
            // link only after the log is open and immediately before the write path.
            try {
                Files.createSymbolicLink(temporary, target);
            } catch (UnsupportedOperationException | IOException unavailable) {
                Assumptions.abort("filesystem cannot create a symlink: " + unavailable);
            }
            assertThrows(IOException.class, () -> log.acknowledge(0),
                    "a symlinked checkpoint temporary must fail rather than write through it");
            // Remove the link so try-with-resources close can retry the still-dirty
            // checkpoint without hitting the same injected symlink failure.
            Files.deleteIfExists(temporary);
        }
        assertEquals("untouched", Files.readString(target),
                "checkpoint snapshots must never overwrite a symlink target");
    }

    @Test
    void staleCloseAfterLockReplacementDoesNotOverwriteTheNewCheckpoint() throws Exception {
        Path directory = tempDir.resolve("stale-close-checkpoint");
        boolean[] fail = {true};
        QueueLog stale = new QueueLog(directory, LogConfig.defaults(), stage -> {
            if (stage == CheckpointStage.BEFORE_TEMP_OPEN && fail[0]) {
                throw new IOException("injected checkpoint failure");
            }
        });
        try {
            stale.appendBatch(messages(3));
            assertThrows(IOException.class, () -> stale.acknowledge(1));
            Files.delete(directory.resolve(".lock"));
            try (QueueLog live = new QueueLog(directory, LogConfig.defaults())) {
                live.acknowledge(0);
                stale.close();
                assertEquals(3, live.nextSequence());
                assertTrue(live.isAcknowledged(0));
            }
        } finally {
            stale.close();
        }
        try (QueueLog reopened = new QueueLog(directory, LogConfig.defaults())) {
            assertTrue(reopened.isAcknowledged(0), "the live generation's checkpoint must survive a stale close");
            assertFalse(reopened.isAcknowledged(1), "the stale generation's dirty ack must not be inherited");
            assertEquals(3, reopened.nextSequence());
        }
    }

    @Test
    void directoryNamedAsSegmentIsRejectedWithoutModifyingOtherSegments() throws Exception {
        Path directory = tempDir.resolve("directory-segment");
        LogConfig config = LogConfig.defaults();
        try (QueueLog log = new QueueLog(directory, config)) {
            log.append(message(1));
        }
        Path segment;
        try (var files = Files.list(directory)) {
            segment = files.filter(path -> path.getFileName().toString().endsWith(".log"))
                    .findFirst().orElseThrow();
        }
        Path outside = tempDir.resolve("moved-segment-for-directory-test");
        Files.move(segment, outside);
        long outsideSize = Files.size(outside);
        Files.createDirectory(segment);

        assertThrows(IOException.class, () -> new QueueLog(directory, config),
                "recovery must reject a segment-named directory instead of silently skipping it");
        assertTrue(Files.isDirectory(segment), "the rejected entry must remain untouched");
        assertEquals(outsideSize, Files.size(outside), "other segment files must remain untouched");
    }

    @Test
    void corruptBaseSnapshotStillFailsClosedWithoutTruncatingTheFile() throws Exception {
        for (String kind : List.of("magic", "version", "range-count", "base-crc")) {
            Path directory = tempDir.resolve("v2-base-" + kind);
            Path file = writeV2Checkpoint(directory);
            byte[] encoded = Files.readAllBytes(file);
            int base = baseLength(encoded);
            switch (kind) {
                case "magic" -> encoded[0] ^= 0x5A;
                case "version" -> ByteBuffer.wrap(encoded).putInt(VERSION_OFFSET, 3);
                case "range-count" -> ByteBuffer.wrap(encoded).putInt(RANGE_COUNT_OFFSET, -1);
                case "base-crc" -> encoded[base - 1] ^= 0x01;
                default -> throw new AssertionError(kind);
            }
            byte[] corrupted = encoded.clone();
            Files.write(file, corrupted, StandardOpenOption.TRUNCATE_EXISTING);

            assertThrows(CorruptedLogException.class, () -> new QueueLog(directory, LogConfig.defaults()),
                    "corrupt base snapshot must fail closed for " + kind);
            assertArrayEquals(corrupted, Files.readAllBytes(file),
                    "fail-closed recovery must not trim or rewrite a corrupt base snapshot: " + kind);
        }
    }

    @Test
    void crcValidBaseSnapshotWithIllegalHeaderOrRangeStillFailsClosed() throws Exception {
        for (String kind : List.of("header-watermark", "range")) {
            Path directory = tempDir.resolve("v2-base-valid-crc-" + kind);
            Path file = writeV2Checkpoint(directory);
            byte[] encoded = Files.readAllBytes(file);
            int base = baseLength(encoded);
            ByteBuffer buffer = ByteBuffer.wrap(encoded);
            if (kind.equals("header-watermark")) {
                // reclaimedThrough (200) > nextSequence (160): structural header corruption.
                buffer.putLong(RECLAIMED_THROUGH_OFFSET, 200L);
            } else {
                // A retained acknowledgement range outside [reclaimedThrough, nextSequence).
                buffer.putLong(FIRST_RANGE_OFFSET, 200L);
                buffer.putLong(FIRST_RANGE_OFFSET + Long.BYTES, 201L);
            }
            rewriteBaseCrc(encoded, base);
            byte[] corrupted = encoded.clone();
            Files.write(file, corrupted, StandardOpenOption.TRUNCATE_EXISTING);

            assertThrows(CorruptedLogException.class, () -> new QueueLog(directory, LogConfig.defaults()),
                    "a CRC-valid but structurally invalid base snapshot must fail closed: " + kind);
            assertArrayEquals(corrupted, Files.readAllBytes(file),
                    "fail-closed recovery must not modify a structurally invalid base snapshot: " + kind);
        }
    }

    // ---------------------------------------------------------------------------------
    // P1-07: durable deletion marker and directory barriers
    // ---------------------------------------------------------------------------------

    @Test
    void deletionBarrierOrderIsMarkerForceDirectoryDeleteDataDirectoryDeleteMarkerDirectory() throws Exception {
        Path root = tempDir.resolve("delete-barrier-order");
        List<String> events = new ArrayList<>();
        LogStore store = new LogStore(root, LogConfig.defaults(),
                recordingDeleter(events, null), new RecordingSync(events, null));
        try {
            QueueLog log = store.openQueue("orders");
            assertEquals(0, log.append(message(1)));
            Path directory = store.queueDirectory("orders");
            events.clear();

            store.deleteQueue("orders");

            assertEquals(List.of(
                    "force-marker",
                    "sync-dir",
                    "force-marker",
                    "sync-dir",
                    "delete:00000000000000000000.log",
                    "delete:00000000000000000000.index",
                    "sync-dir",
                    "delete:.deleting",
                    "sync-dir"), events,
                    "prepareForDeletion and deleteFiles each force the marker file+directory before "
                            + "data deletion, and the marker directory entry must be durable before "
                            + "and after marker removal");
            assertFalse(Files.exists(directory.resolve(LogStore.DELETION_MARKER)));
            assertFalse(Files.exists(directory.resolve("00000000000000000000.log")));
            try (QueueLog fresh = store.openQueue("orders")) {
                assertEquals(0, fresh.nextSequence());
            }
        } finally {
            store.close();
        }
    }

    @Test
    void writeDeletionMarkerForcesAnExistingMarkerFileAndDirectoryAgain() throws Exception {
        Path directory = Files.createDirectory(tempDir.resolve("marker-idempotent"));
        List<String> events = new ArrayList<>();
        RecordingSync sync = new RecordingSync(events, null);

        LogStore.writeDeletionMarker(directory, sync);
        assertEquals(List.of("force-marker", "sync-dir"), events);
        assertTrue(Files.isRegularFile(directory.resolve(LogStore.DELETION_MARKER)));

        LogStore.writeDeletionMarker(directory, sync);
        assertEquals(List.of("force-marker", "sync-dir", "force-marker", "sync-dir"), events,
                "an already existing marker must be forced again together with its directory entry");
    }

    @Test
    void markerFileForceFailureStopsBeforeRemovingDataAndRetryCompletes() throws Exception {
        Path root = tempDir.resolve("marker-force-failure");
        List<String> events = new ArrayList<>();
        RecordingSync sync = new RecordingSync(events,
                (event, call) -> event.equals("force-marker") && call == 1);
        LogStore store = new LogStore(root, LogConfig.defaults(), recordingDeleter(events, null), sync);
        try {
            QueueLog log = store.openQueue("orders");
            log.append(message(1));
            log.forceData();
            Path directory = store.queueDirectory("orders");
            Path data = directory.resolve("00000000000000000000.log");
            Path index = directory.resolve("00000000000000000000.index");
            byte[] dataBefore = Files.readAllBytes(data);
            byte[] indexBefore = Files.readAllBytes(index);

            IOException failure = assertThrows(IOException.class, () -> store.deleteQueue("orders"));
            assertTrue(failure.getMessage().contains("force-marker"), failure.getMessage());
            assertEquals(List.of("force-marker"), events,
                    "no directory sync or destructive step may follow a failed marker force");
            assertArrayEquals(dataBefore, Files.readAllBytes(data),
                    "old log data must survive a failed marker force");
            assertArrayEquals(indexBefore, Files.readAllBytes(index));
            assertTrue(Files.isRegularFile(directory.resolve(LogStore.DELETION_MARKER)));

            store.deleteQueue("orders");
            assertFalse(Files.exists(directory.resolve(LogStore.DELETION_MARKER)));
            assertFalse(Files.exists(data));
            long retryMarkerForces = events.stream().filter("force-marker"::equals).count();
            assertTrue(retryMarkerForces >= 2,
                    "the retry must re-force the already present marker before deleting: " + events);
            try (QueueLog fresh = store.openQueue("orders")) {
                assertEquals(0, fresh.nextSequence(),
                        "a completed retried deletion must start a fresh empty generation");
            }
        } finally {
            store.close();
        }
    }

    @Test
    void markerDirectorySyncFailureStopsBeforeRemovingDataAndRetryCompletes() throws Exception {
        Path root = tempDir.resolve("marker-dir-sync-failure");
        List<String> events = new ArrayList<>();
        RecordingSync sync = new RecordingSync(events,
                (event, call) -> event.equals("sync-dir") && call == 1);
        LogStore store = new LogStore(root, LogConfig.defaults(), recordingDeleter(events, null), sync);
        try {
            QueueLog log = store.openQueue("orders");
            log.append(message(2));
            log.forceData();
            Path directory = store.queueDirectory("orders");
            Path data = directory.resolve("00000000000000000000.log");
            Path index = directory.resolve("00000000000000000000.index");
            byte[] dataBefore = Files.readAllBytes(data);
            byte[] indexBefore = Files.readAllBytes(index);

            IOException failure = assertThrows(IOException.class, () -> store.deleteQueue("orders"));
            assertTrue(failure.getMessage().contains("sync-dir"), failure.getMessage());
            assertEquals(List.of("force-marker", "sync-dir"), events,
                    "a failed marker directory sync must stop before any file deletion");
            assertArrayEquals(dataBefore, Files.readAllBytes(data),
                    "old log data must survive a failed marker directory sync");
            assertArrayEquals(indexBefore, Files.readAllBytes(index));
            assertTrue(Files.isRegularFile(directory.resolve(LogStore.DELETION_MARKER)));

            store.deleteQueue("orders");
            assertFalse(Files.exists(directory.resolve(LogStore.DELETION_MARKER)));
            assertFalse(Files.exists(data));
            try (QueueLog fresh = store.openQueue("orders")) {
                assertEquals(0, fresh.nextSequence());
            }
        } finally {
            store.close();
        }
    }

    @Test
    void directorySyncFailureAfterDataDeletionKeepsTheMarkerAndRetryFinishes() throws Exception {
        Path root = tempDir.resolve("post-delete-sync-failure");
        List<String> events = new ArrayList<>();
        RecordingSync sync = new RecordingSync(events,
                (event, call) -> event.equals("sync-dir") && call == 3);
        LogStore store = new LogStore(root, LogConfig.defaults(), recordingDeleter(events, null), sync);
        try {
            QueueLog log = store.openQueue("orders");
            log.append(message(3));
            log.forceData();
            Path directory = store.queueDirectory("orders");
            Path data = directory.resolve("00000000000000000000.log");
            Path index = directory.resolve("00000000000000000000.index");

            LogStore.DeletionTombstonedException failure = assertThrows(
                    LogStore.DeletionTombstonedException.class, () -> store.deleteQueue("orders"));
            assertTrue(failure.getMessage().contains("sync-dir"), failure.getMessage());
            assertEquals(List.of("force-marker", "sync-dir",
                            "force-marker", "sync-dir",
                            "delete:00000000000000000000.log",
                            "delete:00000000000000000000.index",
                            "sync-dir"), events,
                    "the marker must stay until the old files' removal is durably synced");
            assertTrue(Files.isRegularFile(directory.resolve(LogStore.DELETION_MARKER)),
                    "a failed post-delete directory sync must not remove the tombstone");
            assertFalse(Files.exists(data));
            assertFalse(Files.exists(index));
            assertThrows(QueueLog.PendingDeletionException.class,
                    () -> new QueueLog(directory, LogConfig.defaults()),
                    "the old generation must not reopen while its tombstone remains");

            store.deleteQueue("orders");
            assertFalse(Files.exists(directory.resolve(LogStore.DELETION_MARKER)));
            try (QueueLog fresh = store.openQueue("orders")) {
                assertEquals(0, fresh.nextSequence());
            }
        } finally {
            store.close();
        }
    }

    @Test
    void markerUnlinkFailureKeepsTheTombstoneAndRetryFinishes() throws Exception {
        Path root = tempDir.resolve("marker-unlink-failure");
        List<String> events = new ArrayList<>();
        AtomicBoolean failMarkerDelete = new AtomicBoolean(true);
        LogStore.FileDeleter deleter = recordingDeleter(events, path ->
                failMarkerDelete.get() && path.getFileName().toString().equals(LogStore.DELETION_MARKER));
        RecordingSync sync = new RecordingSync(events, null);
        LogStore store = new LogStore(root, LogConfig.defaults(), deleter, sync);
        try {
            QueueLog log = store.openQueue("orders");
            log.append(message(4));
            log.forceData();
            Path directory = store.queueDirectory("orders");

            LogStore.DeletionTombstonedException failure = assertThrows(
                    LogStore.DeletionTombstonedException.class, () -> store.deleteQueue("orders"));
            assertTrue(failure.getMessage().contains("injected delete failure"), failure.getMessage());
            assertTrue(Files.isRegularFile(directory.resolve(LogStore.DELETION_MARKER)),
                    "a failed marker unlink must leave the tombstone in place");
            assertEquals(3, events.stream().filter("sync-dir"::equals).count(),
                    "no directory sync may follow a failed marker unlink: " + events);

            failMarkerDelete.set(false);
            store.deleteQueue("orders");
            assertFalse(Files.exists(directory.resolve(LogStore.DELETION_MARKER)));
            assertEquals(List.of("sync-dir", "delete:.deleting", "sync-dir"),
                    events.subList(events.size() - 3, events.size()),
                    "the retried marker removal must be followed by a directory sync");
            try (QueueLog fresh = store.openQueue("orders")) {
                assertEquals(0, fresh.nextSequence());
            }
        } finally {
            store.close();
        }
    }

    @Test
    void finalMarkerDirectorySyncFailureRestoresTombstoneAndDeleteCanBeRetried() throws Exception {
        Path root = tempDir.resolve("final-sync-failure");
        List<String> events = new ArrayList<>();
        RecordingSync sync = new RecordingSync(events,
                (event, call) -> event.equals("sync-dir") && call == 4);
        LogStore store = new LogStore(root, LogConfig.defaults(), recordingDeleter(events, null), sync);
        try {
            QueueLog log = store.openQueue("orders");
            log.append(message(5));
            log.forceData();
            Path directory = store.queueDirectory("orders");

            LogStore.DeletionTombstonedException failure = assertThrows(
                    LogStore.DeletionTombstonedException.class, () -> store.deleteQueue("orders"));
            assertTrue(failure.getMessage().contains("sync-dir"), failure.getMessage());
            assertTrue(Files.isRegularFile(directory.resolve(LogStore.DELETION_MARKER)),
                    "a failed final directory force must restore the tombstone before releasing the lock");
            assertFalse(Files.exists(directory.resolve("00000000000000000000.log")));
            assertEquals(List.of("force-marker", "sync-dir",
                            "force-marker", "sync-dir",
                            "delete:00000000000000000000.log",
                            "delete:00000000000000000000.index",
                            "sync-dir",
                            "delete:.deleting",
                            "sync-dir",
                            "force-marker", "sync-dir"), events,
                    "a failed final directory force must not be swallowed and must restore the marker");

            store.deleteQueue("orders");
            assertFalse(Files.exists(directory.resolve(LogStore.DELETION_MARKER)));
            try (QueueLog fresh = store.openQueue("orders")) {
                assertEquals(0, fresh.nextSequence());
            }
        } finally {
            store.close();
        }
    }

    @Test
    void prepareForDeletionPropagatesMarkerForceFailureAndCanBeRetried() throws Exception {
        Path directory = tempDir.resolve("prepare-for-deletion-force-failure");
        List<String> events = new ArrayList<>();
        RecordingSync sync = new RecordingSync(events,
                (event, call) -> event.equals("force-marker") && call == 1);
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            log.append(message(6));
            log.forceData();
            Path data = directory.resolve("00000000000000000000.log");
            byte[] dataBefore = Files.readAllBytes(data);

            IOException failure = assertThrows(IOException.class, () -> log.prepareForDeletion(sync));
            assertTrue(failure.getMessage().contains("force-marker"), failure.getMessage());
            assertEquals(List.of("force-marker"), events);
            assertArrayEquals(dataBefore, Files.readAllBytes(data));
            assertTrue(Files.isRegularFile(directory.resolve(LogStore.DELETION_MARKER)));

            assertTrue(log.prepareForDeletion(sync));
            assertEquals(List.of("force-marker", "force-marker", "sync-dir"), events,
                    "a retry must force the existing marker file and its directory entry");
        }
    }

    // ---------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------

    /** Deterministic replacement for the real marker/directory fsync calls. */
    private static final class RecordingSync implements LogStore.DeletionSync {
        private final List<String> events;
        private final BiPredicate<String, Integer> failWhen;
        private final Map<String, Integer> calls = new HashMap<>();

        private RecordingSync(List<String> events, BiPredicate<String, Integer> failWhen) {
            this.events = events;
            this.failWhen = failWhen;
        }

        private void record(String event) throws IOException {
            int call = calls.merge(event, 1, Integer::sum);
            events.add(event);
            if (failWhen != null && failWhen.test(event, call)) {
                throw new IOException("injected " + event + " failure #" + call);
            }
        }

        @Override
        public void forceMarker(FileChannel marker) throws IOException {
            record("force-marker");
            marker.force(true);
        }

        @Override
        public void forceDirectory(Path directory) throws IOException {
            record("sync-dir");
            AckCheckpointFile.forceDirectory(directory);
        }
    }

    private static LogStore.FileDeleter recordingDeleter(List<String> events, Predicate<Path> failDelete) {
        return path -> {
            String name = path.getFileName().toString();
            events.add("delete:" + name);
            if (failDelete != null && failDelete.test(path)) {
                throw new IOException("injected delete failure: " + name);
            }
            return Files.deleteIfExists(path);
        };
    }

    /**
     * Builds a real v2 checkpoint with a base snapshot (ack 0) and 99 independently
     * appended deltas (acks 1..99) over a 160-message log.
     */
    private Path writeV2Checkpoint(Path directory) throws Exception {
        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            log.appendBatch(messages(160));
            for (int i = 0; i < 100; i++) {
                log.acknowledge(i);
            }
        }
        Path file = AckCheckpointFile.path(directory);
        byte[] encoded = Files.readAllBytes(file);
        assertEquals(2, ByteBuffer.wrap(encoded).getInt(VERSION_OFFSET),
                "test setup must produce a v2 journal checkpoint");
        assertTrue(encoded.length > baseLength(encoded) + 50L * AckCheckpointFile.DELTA_BYTES,
                "test setup must include a meaningful delta suffix");
        return file;
    }

    private static int baseLength(byte[] encoded) {
        int rangeCount = ByteBuffer.wrap(encoded).getInt(RANGE_COUNT_OFFSET);
        return HEADER_BYTES + rangeCount * RANGE_BYTES + TRAILER_BYTES;
    }

    private static void assertAcknowledgedRange(QueueLog log, long from, long toExclusive) {
        for (long sequence = 0; sequence < log.nextSequence(); sequence++) {
            assertEquals(sequence >= from && sequence < toExclusive, log.isAcknowledged(sequence),
                    "acknowledgement state of seq " + sequence);
        }
    }

    /**
     * Strictly decodes the checkpoint (no recovery tolerance) and proves the file is one
     * complete snapshot: no trailing delta records and no residual bad tail.
     */
    private static void assertStrictSnapshot(Path file, long expectedAckEndExclusive) throws IOException {
        byte[] encoded = Files.readAllBytes(file);
        AckCheckpoint decoded = AckCheckpointFile.decode(encoded, file);
        assertEquals(160, decoded.nextSequence());
        assertEquals(0, decoded.reclaimedThrough());
        assertEquals(List.of(new AckRange(0, expectedAckEndExclusive)), decoded.acknowledgedRanges());
        assertEquals(encoded.length, AckCheckpointFile.encode(decoded).length,
                "the file must be exactly one complete snapshot without delta records or a bad tail");
    }

    private static byte[] delta(long end, long sequence) {
        ByteBuffer record = ByteBuffer.allocate(AckCheckpointFile.DELTA_BYTES)
                .putLong(end)
                .putLong(sequence);
        CRC32C crc = new CRC32C();
        crc.update(record.array(), 0, AckCheckpointFile.DELTA_BYTES - Integer.BYTES);
        record.putInt((int) crc.getValue());
        return record.array();
    }

    private static void rewriteBaseCrc(byte[] encoded, int baseLength) {
        CRC32C crc = new CRC32C();
        crc.update(encoded, 0, baseLength - TRAILER_BYTES);
        ByteBuffer.wrap(encoded).putInt(baseLength - TRAILER_BYTES, (int) crc.getValue());
    }

    private static List<MessageContent> messages(int count) {
        java.util.ArrayList<MessageContent> result = new java.util.ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            result.add(message(i));
        }
        return result;
    }

    private static MessageContent message(int seed) {
        byte[] body = new byte[16];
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

    /**
     * Makes a file read-only using the platform's attribute view. Returns null when no
     * supported mechanism exists; the caller skips the permission-based fault injection.
     */
    private static Object makeReadOnly(Path file) throws IOException {
        try {
            Files.setAttribute(file, "dos:readonly", true);
            return "dos";
        } catch (UnsupportedOperationException | IOException notDos) {
            try {
                Set<PosixFilePermission> original = Files.getPosixFilePermissions(file);
                Set<PosixFilePermission> readOnly = EnumSet.copyOf(original);
                readOnly.remove(PosixFilePermission.OWNER_WRITE);
                readOnly.remove(PosixFilePermission.GROUP_WRITE);
                readOnly.remove(PosixFilePermission.OTHERS_WRITE);
                Files.setPosixFilePermissions(file, readOnly);
                return original;
            } catch (UnsupportedOperationException | IOException notPosix) {
                return null;
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void restoreWritable(Path file, Object restriction) throws IOException {
        if (restriction instanceof Set<?> original) {
            Files.setPosixFilePermissions(file, (Set<PosixFilePermission>) original);
        } else if ("dos".equals(restriction)) {
            Files.setAttribute(file, "dos:readonly", false);
        }
    }
}
