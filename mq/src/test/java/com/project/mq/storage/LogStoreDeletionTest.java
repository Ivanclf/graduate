package com.project.mq.storage;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LogStoreDeletionTest {

    @TempDir
    Path tempDir;

    @Test
    void anExistingDeletionMarkerForcesCleanupBeforeTheOldGenerationCanBeOpened() throws Exception {
        Path root = tempDir.resolve("marker-reopen");
        Path directory;
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            QueueLog old = store.openQueue("orders");
            old.append(message(1));
            old.forceData();
            directory = store.queueDirectory("orders");
            Files.writeString(directory.resolve(".deleting"), "interrupted delete");
        }

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            QueueLog fresh = reopened.openQueue("orders");
            assertEquals(0, fresh.nextSequence(),
                    "a generation with a pending-deletion marker must not be reopened as the old queue");
            assertTrue(fresh.read(0).isEmpty());
            assertFalse(Files.exists(directory.resolve(".deleting")),
                    "completed cleanup must clear the marker");
        }
    }

    @Test
    void failedDeletionLeavesAMarkerAndBlocksReopenUntilCleanupCanComplete() throws Exception {
        Path root = tempDir.resolve("failed-delete-marker");
        AtomicBoolean failDeletion = new AtomicBoolean(true);
        LogStore.FileDeleter flaky = path -> {
            if (failDeletion.get() && path.getFileName().toString().endsWith(".log")) {
                throw new IOException("injected deletion failure: " + path);
            }
            return Files.deleteIfExists(path);
        };

        try (LogStore store = new LogStore(root, LogConfig.defaults(), flaky)) {
            QueueLog old = store.openQueue("orders");
            old.append(message(2));
            Path directory = store.queueDirectory("orders");

            IOException failure = assertThrows(LogStore.DeletionTombstonedException.class,
                    () -> store.deleteQueue("orders"));
            assertTrue(failure.getMessage().contains("injected deletion failure"), failure.getMessage());
            assertTrue(Files.exists(directory.resolve(".deleting")),
                    "a failed deletion must record the pending cleanup durably");
            assertTrue(Files.exists(directory.resolve("00000000000000000000.log")),
                    "the data file whose deletion failed must remain for the retry");

            assertThrows(IOException.class, () -> store.openQueue("orders"),
                    "while cleanup is still failing, the old generation must not be reopened");

            failDeletion.set(false);
            QueueLog fresh = store.openQueue("orders");
            assertEquals(0, fresh.nextSequence(),
                    "completing the pending cleanup must create a fresh generation at sequence zero");
            assertTrue(fresh.read(0).isEmpty());
            assertFalse(Files.exists(directory.resolve(".deleting")));
        }
    }

    @Test
    void failedDeletionRetainsActualLogBytesInStorageAccountingUntilRetryUnlinksThem() throws Exception {
        Path root = tempDir.resolve("failed-delete-storage-accounting");
        AtomicBoolean failDeletion = new AtomicBoolean(true);
        LogStore.FileDeleter flaky = path -> {
            if (failDeletion.get() && path.getFileName().toString().endsWith(".log")) {
                throw new IOException("injected deletion failure: " + path);
            }
            return Files.deleteIfExists(path);
        };
        try (LogStore store = new LogStore(root, LogConfig.defaults(), flaky)) {
            QueueLog old = store.openQueue("orders");
            old.append(message(2));
            old.forceData();
            Path directory = store.queueDirectory("orders");
            long retainedBefore = store.retainedLogBytes();
            assertTrue(retainedBefore > 0);
            assertThrows(LogStore.DeletionTombstonedException.class, () -> store.deleteQueue("orders"));
            long actualFiles = 0;
            try (var files = Files.list(directory)) {
                for (Path file : files.toList()) {
                    String name = file.getFileName().toString();
                    if (name.endsWith(".log") || name.endsWith(".index")) {
                        actualFiles += Files.size(file);
                    }
                }
            }
            assertTrue(actualFiles > 0, "the failed delete leaves a real data file behind");
            assertEquals(actualFiles, store.retainedLogBytes(),
                    "tombstoned bytes must remain in the storage watermark until they are actually unlinked");
            assertThrows(IOException.class, () -> store.openQueue("orders"));
            failDeletion.set(false);
            QueueLog fresh = store.openQueue("orders");
            assertEquals(0, fresh.nextSequence());
            assertEquals(0, store.retainedLogBytes());
        }
    }

    @Test
    void aQueueLogRefusesToRecoverDirectoryWhileADeletionMarkerIsPresent() throws Exception {
        Path root = tempDir.resolve("constructor-marker");
        Path directory;
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            QueueLog old = store.openQueue("orders");
            old.append(message(3));
            old.forceData();
            directory = store.queueDirectory("orders");
        }
        Files.writeString(directory.resolve(".deleting"), "pending delete");

        assertThrows(QueueLog.PendingDeletionException.class,
                () -> new QueueLog(directory, LogConfig.defaults()),
                "the marker check must happen under the QueueLog writer lock, not only before it");
    }

    @Test
    void aFailedDeletionInOneStoreMustNotEraseAFreshGenerationCreatedByAnotherStore() throws Exception {
        Path root = tempDir.resolve("cross-store-tombstone");
        AtomicBoolean failDeletion = new AtomicBoolean(true);
        LogStore.FileDeleter flaky = path -> {
            if (failDeletion.get() && path.getFileName().toString().endsWith(".log")) {
                throw new IOException("injected deletion failure: " + path);
            }
            return Files.deleteIfExists(path);
        };

        try (LogStore storeA = new LogStore(root, LogConfig.defaults(), flaky)) {
            QueueLog old = storeA.openQueue("orders");
            old.append(message(4));
            assertThrows(IOException.class, () -> storeA.deleteQueue("orders"));
            failDeletion.set(false);

            try (LogStore storeB = new LogStore(root, LogConfig.defaults())) {
                QueueLog fresh = storeB.openQueue("orders");
                assertEquals(0, fresh.nextSequence());
                fresh.append(message(5));
                fresh.forceData();
                assertEquals(1, fresh.nextSequence());
            }

            QueueLog observedByA = storeA.openQueue("orders");
            assertEquals(1, observedByA.nextSequence(),
                    "store A's old failed-delete state must not delete store B's new generation");
            assertArrayEquals(message(5).body(),
                    observedByA.read(0).orElseThrow().content().body());
        }
    }

    @Test
    void anUncheckedCleanupFailureAfterTombstoneStillCarriesTheTypedOutcome() throws Exception {
        Path root = tempDir.resolve("unchecked-cleanup-failure");
        LogStore.FileDeleter flaky = path -> {
            if (path.getFileName().toString().endsWith(".log")) {
                throw new UncheckedIOException(new IOException("injected unchecked deletion failure"));
            }
            return Files.deleteIfExists(path);
        };

        try (LogStore store = new LogStore(root, LogConfig.defaults(), flaky)) {
            QueueLog old = store.openQueue("orders");
            old.append(message(6));
            Path directory = store.queueDirectory("orders");

            LogStore.DeletionTombstonedException failure = assertThrows(
                    LogStore.DeletionTombstonedException.class, () -> store.deleteQueue("orders"));
            assertTrue(failure.getMessage().contains("injected unchecked deletion failure"),
                    failure.getMessage());
            assertTrue(Files.exists(directory.resolve(".deleting")));
        }
    }

    @Test
    void deletingThroughAClosedCachedQueueLogMustNotTombstoneAnotherStoresLiveGeneration() throws Exception {
        Path root = tempDir.resolve("closed-cache-must-not-poison");
        try (LogStore first = new LogStore(root, LogConfig.defaults())) {
            QueueLog stale = first.openQueue("orders");
            stale.append(message(7));
            stale.forceData();
            stale.close();

            try (LogStore second = new LogStore(root, LogConfig.defaults())) {
                QueueLog live = second.openQueue("orders");
                assertNotSame(stale, live);
                assertEquals(1, live.nextSequence());
                live.append(message(8));
                live.forceData();

                assertThrows(IOException.class, () -> first.deleteQueue("orders"));
                assertFalse(Files.exists(second.queueDirectory("orders").resolve(".deleting")),
                        "a stale closed cached log must not write a marker for another store's live lock holder");
                assertEquals(2, live.nextSequence());
                assertArrayEquals(message(8).body(), live.read(1).orElseThrow().content().body());
            }

            try (QueueLog reopened = first.openQueue("orders")) {
                assertEquals(2, reopened.nextSequence(),
                        "after the real writer closes, the new generation's data must still be intact");
                assertArrayEquals(message(8).body(), reopened.read(1).orElseThrow().content().body());
            }
        }
    }

    @Test
    void aNonRegularDeletionMarkerNeverAuthorizesDeletingTheOldGeneration() throws Exception {
        for (boolean nonEmpty : new boolean[]{false, true}) {
            String suffix = nonEmpty ? "nonempty" : "empty";
            Path root = tempDir.resolve("nonregular-marker-" + suffix);
            Path directory;
            try (LogStore store = new LogStore(root, LogConfig.defaults())) {
                QueueLog old = store.openQueue("orders");
                old.append(message(9));
                old.forceData();
                directory = store.queueDirectory("orders");
            }

            Path data = directory.resolve("00000000000000000000.log");
            Path index = directory.resolve("00000000000000000000.index");
            byte[] dataBefore = Files.readAllBytes(data);
            byte[] indexBefore = Files.readAllBytes(index);
            Path marker = directory.resolve(".deleting");
            Files.createDirectory(marker);
            Path sentinel = marker.resolve("sentinel");
            if (nonEmpty) {
                Files.writeString(sentinel, "keep");
            }

            try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
                CorruptedLogException failure = assertThrows(CorruptedLogException.class,
                        () -> reopened.openQueue("orders"),
                        "a directory named .deleting is not a committed deletion marker");
                assertTrue(failure.getMessage().contains("deletion marker"), failure.getMessage());
            }

            assertArrayEquals(dataBefore, Files.readAllBytes(data),
                    "rejecting a non-regular marker must not delete the old data");
            assertArrayEquals(indexBefore, Files.readAllBytes(index));
            assertTrue(Files.isDirectory(marker), "the invalid marker itself must be preserved");
            assertEquals(nonEmpty, Files.exists(sentinel),
                    "nothing inside the invalid marker directory may be removed");
            if (nonEmpty) {
                assertEquals("keep", Files.readString(sentinel));
            }
        }
    }

    @Test
    void deletingAnUnopenedQueueRefusesANonRegularMarkerWithoutRemovingFiles() throws Exception {
        Path root = tempDir.resolve("delete-with-nonregular-marker");
        Path directory;
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            QueueLog old = store.openQueue("orders");
            old.append(message(10));
            old.forceData();
            directory = store.queueDirectory("orders");
        }
        Path data = directory.resolve("00000000000000000000.log");
        byte[] dataBefore = Files.readAllBytes(data);
        Path marker = directory.resolve(".deleting");
        Files.createDirectory(marker);
        Files.writeString(marker.resolve("sentinel"), "still here");

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            CorruptedLogException failure = assertThrows(CorruptedLogException.class,
                    () -> reopened.deleteQueue("orders"));
            assertTrue(failure.getMessage().contains("deletion marker"), failure.getMessage());
        }

        assertArrayEquals(dataBefore, Files.readAllBytes(data),
                "an unopened queue with a non-regular marker must not be cleaned through");
        assertTrue(Files.isDirectory(marker));
        assertEquals("still here", Files.readString(marker.resolve("sentinel")));
    }

    @Test
    void deletingThroughACachedQueueLogRejectsANonRegularMarkerBeforeWriting() throws Exception {
        Path root = tempDir.resolve("cached-delete-nonregular-marker");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            QueueLog live = store.openQueue("orders");
            live.append(message(11));
            live.forceData();
            Path directory = store.queueDirectory("orders");
            Path log = directory.resolve("00000000000000000000.log");
            byte[] logBefore = Files.readAllBytes(log);
            Path marker = directory.resolve(".deleting");
            Files.createDirectory(marker);
            Files.writeString(marker.resolve("sentinel"), "keep");

            CorruptedLogException failure = assertThrows(CorruptedLogException.class,
                    () -> store.deleteQueue("orders"),
                    "a cached QueueLog must validate the marker before attempting to write it");
            assertTrue(failure.getMessage().contains("deletion marker"), failure.getMessage());

            assertSame(live, store.openQueue("orders"),
                    "a rejected delete must leave the live cached log reachable");
            assertArrayEquals(logBefore, Files.readAllBytes(log));
            assertEquals(1, live.append(message(12)),
                    "the rejected delete must not close or otherwise damage the live queue");
            assertTrue(Files.isDirectory(marker));
            assertEquals("keep", Files.readString(marker.resolve("sentinel")));
        }
    }

    @Test
    void cachedDeletionAndMarkerWriteRefuseASymbolicLinkMarker() throws Exception {
        Path root = tempDir.resolve("cached-delete-symlink-marker");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            QueueLog live = store.openQueue("orders");
            live.append(message(13));
            live.forceData();
            Path directory = store.queueDirectory("orders");
            Path target = tempDir.resolve("symlink-target");
            byte[] targetBefore = "not a tombstone".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            Files.write(target, targetBefore);
            Path marker = directory.resolve(".deleting");
            try {
                Files.createSymbolicLink(marker, target);
            } catch (IOException | UnsupportedOperationException | SecurityException unavailable) {
                org.junit.jupiter.api.Assumptions.assumeTrue(false,
                        "symbolic links are unavailable in this environment: " + unavailable);
                return;
            }

            CorruptedLogException failure = assertThrows(CorruptedLogException.class,
                    () -> store.deleteQueue("orders"));
            assertTrue(failure.getMessage().contains("deletion marker"), failure.getMessage());
            assertSame(live, store.openQueue("orders"),
                    "a symlink marker must not remove the live cached queue from the store");
            assertTrue(Files.isSymbolicLink(marker));
            assertArrayEquals(targetBefore, Files.readAllBytes(target),
                    "validating a symlink marker must not write through it");

            assertThrows(IOException.class, () -> LogStore.writeDeletionMarker(directory),
                    "opening the marker must not follow a symbolic link");
            assertArrayEquals(targetBefore, Files.readAllBytes(target),
                    "a failed marker write must leave the link target untouched");
            assertEquals(1, live.append(message(14)));
        }
    }

    @Test
    void replacingTheLockFileDoesNotLetAStaleOpenStoreTombstoneTheNewGeneration() throws Exception {
        Path root = tempDir.resolve("lock-replaced-stale-open");
        try (LogStore first = new LogStore(root, LogConfig.defaults())) {
            QueueLog stale = first.openQueue("orders");
            stale.append(message(1));
            Path directory = first.queueDirectory("orders");
            Files.delete(directory.resolve(".lock"));
            try (LogStore second = new LogStore(root, LogConfig.defaults())) {
                QueueLog live = second.openQueue("orders");
                live.append(message(2));
                live.append(message(3));
                assertThrows(IOException.class, () -> first.deleteQueue("orders"),
                        "a stale cached writer must not delete a replacement generation");
                assertFalse(Files.exists(directory.resolve(".deleting")));
                assertSame(live, second.openQueue("orders"));
                assertEquals(3, live.nextSequence());
                live.forceData();
            }
        }
        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            assertEquals(3, reopened.openQueue("orders").nextSequence(),
                    "the replacement generation must retain all its messages");
        }
    }

    private static MessageContent message(int seed) {
        byte[] body = new byte[64];
        java.util.Arrays.fill(body, (byte) seed);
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
