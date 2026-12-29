package com.project.mq.storage;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameEncoder;
import com.project.mq.protocol.AmqpFrameType;
import io.netty.buffer.ByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import java.util.zip.CRC32C;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueueLogTest {
    @Test
    void verifiesAndRebuildsIndexesAcrossBufferBoundaries() throws Exception {
        var config = new LogConfig(1 << 20, 1);
        var item = message(1, header(0, null, 2), List.of());
        try (var log = new QueueLog(tempDir, config)) {
            for (int i = 0; i < 517; i++) log.append(item);
        }
        Path index;
        try (var files = Files.list(tempDir)) {
            index = files.filter(path -> path.toString().endsWith(".index")).findFirst().orElseThrow();
        }
        byte[] expected = Files.readAllBytes(index);
        byte[] wrong = expected.clone();
        wrong[wrong.length - 1] ^= 1;
        Files.write(index, wrong);
        try (var rebuilt = new QueueLog(tempDir, config)) {
            assertEquals(1, rebuilt.recoveryReport().indexesRebuilt());
            assertArrayEquals(expected, Files.readAllBytes(index));
        }
        try (var loaded = new QueueLog(tempDir, config)) {
            assertEquals(1, loaded.recoveryReport().indexesLoaded());
            assertEquals(item, loaded.read(516).orElseThrow().content());
        }
    }

    @Test
    void sealedSegmentWithValidChecksumButMissingBodyFailsBeforeRecoveryMutatesFiles() throws Exception {
        var config = new LogConfig(1, 1);
        var item = message(1, header(2, null, 2), List.of(bytes("ok")));
        Path sealed;
        try (var log = new QueueLog(tempDir, config)) {
            log.append(item);
            sealed = onlyLog(tempDir);
            log.append(item);
        }
        byte[] incomplete = batch(1, wire(item.headerFrame()));
        Files.write(sealed, incomplete);
        assertThrows(CorruptedLogException.class, () -> {
            try (var ignored = new QueueLog(tempDir, config)) { }
        });
        assertArrayEquals(incomplete, Files.readAllBytes(sealed));
    }


    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "mq.probe", matches = "true")
    void storageProbe() throws Exception {
        for (int round = 0; round < 3; round++) {
            Path root = Files.createDirectory(tempDir.resolve("round" + round));
            for (int i = 0; i < 512; i++) {
                Files.createFile(Files.createDirectory(root.resolve("q-%064d".formatted(i))).resolve(".lock"));
            }
            try (LogStore store = new LogStore(root, new LogConfig(8192, 4096))) {
                QueueLog log = store.openQueue("probe");
                MessageContent item = message(1, header(1024, null, 2), List.of(pattern(1024, 7)));
                for (int i = 0; i < 512; i++) log.append(item);
                log.forceData();
                long bytes = log.retainedLogBytes();
                long start = System.nanoTime();
                for (int i = 0; i < 64; i++) assertEquals(bytes, store.retainedLogBytes());
                long measured = System.nanoTime();
                for (int i = 0; i < 512; i++) assertArrayEquals(item.body(), log.read(i).orElseThrow().content().body());
                long read = System.nanoTime();
                for (int i = 0; i < 10000; i++) log.forceData();
                long forced = System.nanoTime();
                log.acknowledgeAll(java.util.stream.LongStream.range(0, 512).toArray());
                long acked = System.nanoTime();
                assertEquals(0, store.retainedLogBytes());
                System.out.printf("probe ns measure=%d read=%d cleanForce=%d reclaim=%d%n",
                        measured-start, read-measured, forced-read, acked-forced);
            }
        }
    }

    @Test
    void failedDeliveryBatchRollsBackOnlyNewPoints() throws Exception {
        try (QueueLog log = new QueueLog(tempDir, LogConfig.defaults())) {
            var item = message(1, header(64, null, 2), List.of(pattern(64, 2)));
            log.appendBatch(java.util.Collections.nCopies(6, item));
            log.recordDeliveryAttempts(1, 3, 5);
            assertEquals(1, log.checkpointWrites());
            Path blocker = Files.createDirectory(DeliveryCheckpointFile.temporaryPath(tempDir));
            assertThrows(IOException.class, () -> log.recordDeliveryAttempts(0, 2, 3, 4));
            for (int i = 0; i < 6; i++) assertEquals(i % 2 == 1, log.wasDeliveryAttempted(i));
            Files.delete(blocker);
            log.recordDeliveryAttempts(0, 2, 3, 4);
            assertEquals(2, log.checkpointWrites());
        }
        try (QueueLog log = new QueueLog(tempDir, LogConfig.defaults())) {
            for (int i = 0; i < 6; i++) assertTrue(log.wasDeliveryAttempted(i));
        }
    }

    @Test
    void queueCheckpointCostsAndRetention() throws Exception {
        for (String order : List.of("ordered", "reverse", "hole", "scattered")) {
            for (int batch : List.of(1, 16)) {
                Path dir = tempDir.resolve(order + batch);
                try (QueueLog log = new QueueLog(dir, new LogConfig(4096, 2048))) {
                    var item = message(1, header(1024, null, 2), List.of(pattern(1024, 3)));
                    for (int i = 0; i < 48; i++) log.append(item);
                    long[] seq = new long[48];
                    long start = System.nanoTime();
                    for (int i = 0; i < 48; i += batch) {
                        log.recordDeliveryAttempts(java.util.stream.LongStream.range(i, i + batch).toArray());
                    }
                    for (int i = 0; i < seq.length; i++) {
                        seq[i] = switch (order) {
                            case "ordered" -> i;
                            case "reverse" -> 47 - i;
                            case "hole" -> (i + 1) % 48;
                            default -> i % 24 * 2 + i / 24;
                        };
                    }
                    long retained = 0;
                    for (int i = 0; i < seq.length; i += batch) {
                        log.acknowledgeAll(Arrays.copyOfRange(seq, i, i + batch));
                        if (i + batch == 32) retained = log.retainedLogBytes();
                    }
                    assertEquals(0, log.retainedLogBytes());
                    assertEquals(96 / batch, log.checkpointWrites());
                    System.out.printf("settle order=%s batch=%d ns=%d dataForce=%d snapshots=%d metadata=%d retained32=%d%n",
                            order, batch, System.nanoTime() - start, log.forceInvocations(),
                            log.checkpointWrites(), log.checkpointBytes(), retained);
                }
            }
        }
    }

    @Test
    void inventoryAndAppendCannotDoubleCountOrLoseBytes() throws Exception {
        Path root = tempDir.resolve("inventory");
        try (LogStore store = new LogStore(root, new LogConfig(4096, 256))) {
            QueueLog log = store.openQueue("q");
            var item = message(1, header(1024, null, 2), List.of(pattern(1024, 4)));
            try (var tasks = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
                var scan = tasks.submit(() -> {
                    for (int i = 0; i < 10; i++) store.reconcile();
                    return null;
                });
                for (int i = 0; i < 100; i++) log.append(item);
                scan.get();
            }
            assertEquals(log.retainedLogBytes(), store.retainedLogBytes());
            log.acknowledgeAll(0, 1, 2);
            assertEquals(log.retainedLogBytes(), store.retainedLogBytes());
            store.reconcile();
            assertTrue(store.metadataBytes() > 0);
            assertEquals(log.retainedLogBytes(), store.retainedLogBytes());
        }
        try (LogStore store = new LogStore(root, new LogConfig(4096, 256))) {
            assertEquals(store.openQueue("q").retainedLogBytes(), store.retainedLogBytes());
        }
    }

    @Test
    void sequentialReadsReuseBatchAndSegmentAcrossSparseIndexes() throws Exception {
        for (int segment : List.of(4096, 65536)) {
            for (int batch : List.of(1, 8)) {
                for (int interval : List.of(256, 32768)) {
                    var config = new LogConfig(segment, interval);
                    Path dir = tempDir.resolve(segment + "-" + batch + "-" + interval);
                    var item = message(1, header(1024, null, 2), List.of(pattern(1024, 4)));
                    try (QueueLog log = new QueueLog(dir, config)) {
                        for (int i = 0; i < 128; i += batch) {
                            log.appendBatch(java.util.Collections.nCopies(batch, item));
                        }
                        log.acknowledgeAll(1, 4, 7, 15, 43, 57);
                    }
                    long start = System.nanoTime();
                    try (QueueLog log = new QueueLog(dir, config)) {
                        long opened = System.nanoTime();
                        for (int i = 0; i < 128; i++) {
                            if (!log.isAcknowledged(i)) assertArrayEquals(item.body(), log.read(i).orElseThrow().content().body());
                        }
                        assertEquals(log.segments().size(), log.readOpens());
                        assertTrue(log.readDecodes() <= 128 / batch);
                        System.out.printf("scan segment=%d batch=%d interval=%d openNs=%d validate=%d/%d read=%d/%d%n",
                                segment, batch, interval, opened-start, log.validationOpens(), log.validationDecodes(),
                                log.readOpens(), log.readDecodes());
                    }
                }
            }
        }
    }

    @Test
    void linkedRootAndFailedInventoryRecoverWithoutMissingDiskPressure() throws Exception {
        Path real = Files.createDirectory(tempDir.resolve("real"));
        Path link = tempDir.resolve("link");
        try {
            Files.createSymbolicLink(link, real);
        } catch (UnsupportedOperationException | java.nio.file.FileSystemException unsupported) {
            org.junit.jupiter.api.Assumptions.abort("filesystem cannot create a symlink: " + unsupported);
        }
        try (LogStore store = new LogStore(link, LogConfig.defaults())) {
            QueueLog log = store.openQueue("linked");
            log.append(message(1, header(64, null, 2), List.of(pattern(64, 3))));
            assertTrue(store.retainedLogBytes() > 0);
            assertEquals(log.retainedLogBytes(), store.retainedLogBytes());
            Path bad = Files.createSymbolicLink(store.queueDirectory("bad"), tempDir);
            assertThrows(IOException.class, store::reconcile);
            assertEquals(Long.MAX_VALUE, store.retainedLogBytes());
            Files.delete(bad);
            store.reconcile();
            assertEquals(log.retainedLogBytes(), store.retainedLogBytes());
        }
        try (LogStore store = new LogStore(real, LogConfig.defaults())) {
            assertTrue(store.retainedLogBytes() > 0);
            store.deleteQueue("linked");
            assertEquals(0, store.retainedLogBytes());
        }
    }

    @TempDir
    Path tempDir;

    @Test
    void retainedLogBytesCountDataAndIndexUntilAcknowledgementReclaimsSegments() throws Exception {
        Path directory = tempDir.resolve("retained-log-bytes");
        LogConfig config = new LogConfig(256, 128, 1_000_000);
        try (QueueLog log = new QueueLog(directory, config)) {
            assertEquals(0, log.retainedLogBytes());
            for (int i = 0; i < 5; i++) {
                log.append(message(i + 1, header(64, null, 2), List.of(pattern(64, i + 1))));
                long dataAndIndex = 0;
                for (SegmentInfo segment : log.segments()) {
                    Path data = directory.resolve(String.format("%020d.log", segment.baseSequence()));
                    Path index = directory.resolve(String.format("%020d.index", segment.baseSequence()));
                    dataAndIndex += Files.size(data) + Files.size(index);
                }
                assertEquals(dataAndIndex, log.retainedLogBytes(),
                        "reported storage must include live data and sparse-index bytes");
            }

            for (int i = 0; i < 4; i++) {
                log.acknowledge(i);
            }
            assertTrue(log.retainedLogBytes() > 0, "an unacknowledged tail keeps its log bytes counted");
            log.acknowledge(4);
            assertEquals(0, log.retainedLogBytes(), "acknowledging all messages removes every retained log segment");
        }
    }

    @Test
    void appendsRawAmqpContentFramesInsideVersionedCrc32cEnvelope() throws Exception {
        Path directory = tempDir.resolve("raw-format");
        byte[] body = pattern(300, 17);
        List<byte[]> chunks = List.of(
                Arrays.copyOfRange(body, 0, 99),
                Arrays.copyOfRange(body, 99, 200),
                Arrays.copyOfRange(body, 200, 300));
        MessageContent message = message(3, header(300, "application/octet-stream", 2), chunks);

        try (QueueLog log = new QueueLog(directory, LogConfig.defaults())) {
            assertEquals(0, log.append(message));
            assertEquals(1, log.nextSequence());
        }

        Path data = onlyLog(directory);
        byte[] file = Files.readAllBytes(data);
        byte[] expectedPayload = wire(message.frames().toArray(AmqpFrame[]::new));
        assertEquals(16 + expectedPayload.length, file.length, "no record transcoding or per-message headers");

        ByteBuffer envelope = ByteBuffer.wrap(file, 0, 16);
        assertEquals(1, envelope.getInt(), "format version");
        assertEquals(expectedPayload.length, envelope.getInt(), "batch payload length");
        assertEquals(1, envelope.getInt(), "message count");
        int storedCrc = envelope.getInt();
        CRC32C crc = new CRC32C();
        crc.update(file, 0, 12);
        crc.update(expectedPayload);
        assertEquals((int) crc.getValue(), storedCrc, "CRC-32C covers the first three envelope fields and payload");
        assertArrayEquals(expectedPayload, Arrays.copyOfRange(file, 16, file.length),
                "payload must be the original AMQP HEADER and BODY wire frames");
    }

    @Test
    void writesManyMessagesThenReopensAndReadsEveryFrameBackByteForByte() throws Exception {
        List<MessageContent> written = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            byte[] body = i % 11 == 0 ? new byte[0] : pattern(i * 37 + 3, i * 13 + 7);
            List<byte[]> chunks = split(body, i);
            written.add(message((i % 31) + 1,
                    header(body.length, i % 2 == 0 ? "application/octet-stream" : null, 2), chunks));
        }

        try (QueueLog log = new QueueLog(tempDir.resolve("restart"), LogConfig.defaults())) {
            assertEquals(0, log.appendBatch(written.subList(0, 17)));
            for (int i = 17; i < written.size(); i++) {
                assertEquals(i, log.append(written.get(i)));
            }
            assertEquals(written.size(), log.nextSequence());
            assertEquals(written.size(), log.messageCount());
        }

        try (QueueLog reopened = new QueueLog(tempDir.resolve("restart"), LogConfig.defaults())) {
            RecoveryReport recovery = reopened.recoveryReport();
            assertEquals(64, recovery.messages());
            assertEquals(0, recovery.indexesRebuilt(), "the index written before close is reusable");
            assertEquals(0, recovery.discardedTailBytes());
            for (int i = 0; i < written.size(); i++) {
                StoredMessage stored = reopened.read(i).orElseThrow();
                assertEquals(i, stored.sequence());
                assertEquals(written.get(i), stored.content());
                assertArrayEquals(written.get(i).headerPayload(), stored.content().headerPayload());
                assertArrayEquals(written.get(i).body(), stored.content().body());
                assertEquals(written.get(i).frames().size(), stored.content().frames().size(),
                        "BODY frame boundaries and channel ids survive restart");
            }
            assertTrue(reopened.read(-1).isEmpty());
            assertTrue(reopened.read(64).isEmpty());
            assertEquals(64, reopened.nextSequence());
        }
    }

    @Test
    void reopeningNewestSegmentWithSmallerWriteLimitKeepsPreviouslyValidBatchesAndAllowsAppend()
            throws Exception {
        Path directory = tempDir.resolve("smaller-write-limit-newest");
        LogConfig original = new LogConfig(4096, 1, 1_000_000);
        LogConfig smaller = new LogConfig(4096, 1, 64);
        MessageContent writtenWithLargerLimit = message(1, header(200, null, 2),
                List.of(pattern(200, 17)));
        MessageContent writtenWithSmallerLimit = message(2, header(0, null, 2), List.of());

        try (QueueLog log = new QueueLog(directory, original)) {
            assertEquals(0, log.append(writtenWithLargerLimit));
        }

        try (QueueLog reopened = new QueueLog(directory, smaller)) {
            assertEquals(1, reopened.nextSequence(),
                    "the read limit is not a validity bound for already persisted batches");
            assertEquals(0, reopened.recoveryReport().discardedTailBytes());
            assertEquals(writtenWithLargerLimit, reopened.read(0).orElseThrow().content());
            assertEquals(1, reopened.append(writtenWithSmallerLimit));
        }

        try (QueueLog finalRead = new QueueLog(directory, smaller)) {
            assertEquals(2, finalRead.nextSequence());
            assertEquals(writtenWithLargerLimit, finalRead.read(0).orElseThrow().content());
            assertEquals(writtenWithSmallerLimit, finalRead.read(1).orElseThrow().content());
        }
    }

    @Test
    void reopeningSealedSegmentsWithSmallerWriteLimitDoesNotReportThemAsCorrupt() throws Exception {
        Path directory = tempDir.resolve("smaller-write-limit-sealed");
        LogConfig original = new LogConfig(300, 1, 1_000_000);
        LogConfig smaller = new LogConfig(300, 1, 64);
        List<MessageContent> written = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            written.add(message(i + 1, header(200, null, 2), List.of(pattern(200, i))));
        }

        try (QueueLog log = new QueueLog(directory, original)) {
            for (int i = 0; i < written.size(); i++) {
                assertEquals(i, log.append(written.get(i)));
            }
            assertTrue(log.segments().size() > 1, "the setup must create sealed segments");
        }

        try (QueueLog reopened = new QueueLog(directory, smaller)) {
            assertEquals(written.size(), reopened.nextSequence());
            assertEquals(0, reopened.recoveryReport().discardedTailBytes());
            for (int i = 0; i < written.size(); i++) {
                assertEquals(written.get(i), reopened.read(i).orElseThrow().content());
            }
        }
    }

    @Test
    void rollsCompleteBatchesIntoPerQueueSegmentsAndUsesSparseBatchStartIndexes() throws Exception {
        LogConfig config = new LogConfig(300, 100, 1024 * 1024);
        List<MessageContent> written = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            written.add(message(1, header(10, null, 2), List.of(pattern(10, i + 1))));
        }

        try (QueueLog log = new QueueLog(tempDir.resolve("segments"), config)) {
            for (int i = 0; i < written.size(); i++) {
                assertEquals(i, log.append(written.get(i)));
            }
            List<SegmentInfo> segments = log.segments();
            assertTrue(segments.size() > 1, "small configured segment limit must roll the log");
            assertEquals(25, segments.stream().mapToLong(SegmentInfo::messageCount).sum());
            long expectedBase = 0;
            int indexes = 0;
            for (SegmentInfo segment : segments) {
                assertEquals(expectedBase, segment.baseSequence(), "each segment starts at the next contiguous seq");
                assertTrue(segment.bytes() <= 300, "a batch is never split to satisfy the threshold");
                expectedBase += segment.messageCount();
                assertTrue(segment.indexEntries() >= 1);
                indexes += segment.indexEntries();
            }
            assertEquals(25, expectedBase);
            assertTrue(indexes < written.size(), "index is sparse, not one record per message");

            List<MessageContent> grouped = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                grouped.add(message(i + 1, header(12, null, 2), List.of(pattern(12, i))));
            }

            assertEquals(25, log.nextSequence());
            for (int i = 0; i < written.size(); i++) {
                assertEquals(written.get(i), log.read(i).orElseThrow().content());
            }
            assertEquals(25, log.appendBatch(grouped), "a multi-message batch starts at the next seq");
            assertEquals(30, log.nextSequence(), "seq advances by the batch message count");
            for (int i = 0; i < grouped.size(); i++) {
                assertEquals(grouped.get(i), log.read(25 + i).orElseThrow().content(),
                        "a target in the middle of one batch is found by scanning from the indexed batch start");
            }
        }

        try (QueueLog reopened = new QueueLog(tempDir.resolve("segments"), config)) {
            assertTrue(reopened.segments().size() > 1);
            for (int i = 0; i < written.size(); i++) {
                assertEquals(written.get(i), reopened.read(i).orElseThrow().content());
            }
            assertEquals(30, reopened.nextSequence());
            for (int i = 0; i < 5; i++) {
                MessageContent expected = message(i + 1, header(12, null, 2), List.of(pattern(12, i)));
                assertEquals(expected, reopened.read(25 + i).orElseThrow().content());
            }
            assertTrue(reopened.read(30).isEmpty());
        }
    }

    @Test
    void rebuildsMissingIndexesFromTheLogAndReadsBySequenceAgain() throws Exception {
        LogConfig config = new LogConfig(300, 100, 1024 * 1024);
        List<MessageContent> written = new ArrayList<>();
        for (int i = 0; i < 19; i++) {
            written.add(message((i % 4) + 1, header(20, null, 2), List.of(pattern(20, 90 + i))));
        }
        Path directory = tempDir.resolve("index-rebuild");
        try (QueueLog log = new QueueLog(directory, config)) {
            assertEquals(0, log.appendBatch(written.subList(0, 3)));
            for (int i = 3; i < written.size(); i++) {
                log.append(written.get(i));
            }
        }

        List<Path> indexes;
        try (Stream<Path> files = Files.list(directory)) {
            indexes = files.filter(path -> path.getFileName().toString().endsWith(".index")).toList();
        }
        assertFalse(indexes.isEmpty());
        for (Path index : indexes) {
            Files.delete(index);
        }

        try (QueueLog rebuilt = new QueueLog(directory, config)) {
            RecoveryReport recovery = rebuilt.recoveryReport();
            assertEquals(0, recovery.indexesLoaded());
            assertEquals(rebuilt.segments().size(), recovery.indexesRebuilt());
            assertEquals(written.size(), recovery.messages());
            for (int i = 0; i < written.size(); i++) {
                assertEquals(written.get(i), rebuilt.read(i).orElseThrow().content());
            }
            assertTrue(rebuilt.segments().stream().allMatch(segment -> segment.indexEntries() > 0));
        }

        for (Path index : indexes) {
            Files.write(index, new byte[]{1, 2, 3, 4, 5}, StandardOpenOption.TRUNCATE_EXISTING);
        }
        try (QueueLog rebuiltAgain = new QueueLog(directory, config)) {
            assertEquals(rebuiltAgain.segments().size(), rebuiltAgain.recoveryReport().indexesRebuilt(),
                    "an invalid index is advisory and must not hide valid log data");
            for (int i = 0; i < written.size(); i++) {
                assertEquals(written.get(i), rebuiltAgain.read(i).orElseThrow().content());
            }
        }
    }

    @Test
    void everyPossibleTruncationInsideTheLastBatchKeepsTheCompletePrefixAndRecoversAppend() throws Exception {
        LogConfig config = new LogConfig(4096, 1, 1024 * 1024);
        List<MessageContent> prefix = List.of(
                message(1, header(5, null, 2), List.of(bytes("hello"))),
                message(2, header(0, null, 2), List.of()),
                message(3, header(9, null, 2), List.of(bytes("persist-t"))));
        MessageContent last = message(4, header(8, null, 2), List.of(bytes("recovery")));

        Path probe = tempDir.resolve("probe");
        long prefixSize;
        long lastBatchSize;
        try (QueueLog log = new QueueLog(probe, config)) {
            for (MessageContent content : prefix) {
                log.append(content);
            }
            prefixSize = Files.size(onlyLog(probe));
            log.append(last);
            lastBatchSize = Files.size(onlyLog(probe)) - prefixSize;
        }
        assertTrue(lastBatchSize > 2);

        for (int cut = 1; cut < lastBatchSize; cut++) {
            Path directory = tempDir.resolve("cut-" + cut);
            try (QueueLog log = new QueueLog(directory, config)) {
                for (MessageContent content : prefix) {
                    log.append(content);
                }
                log.append(last);
            }
            Path data = onlyLog(directory);
            long fullSize = Files.size(data);
            long shortenedSize = fullSize - cut;
            try (FileChannel channel = FileChannel.open(data, StandardOpenOption.WRITE)) {
                channel.truncate(shortenedSize);
            }

            try (QueueLog recovered = new QueueLog(directory, config)) {
                assertEquals(3, recovered.nextSequence(), "cut=" + cut);
                assertEquals(shortenedSize - prefixSize, recovered.recoveryReport().discardedTailBytes(),
                        "the whole partially present final batch is removed; cut=" + cut);
                assertEquals(prefixSize, Files.size(data), "cut=" + cut);
                for (int i = 0; i < prefix.size(); i++) {
                    assertEquals(prefix.get(i), recovered.read(i).orElseThrow().content(), "cut=" + cut);
                }
                assertTrue(recovered.read(3).isEmpty(), "a partial message must not be exposed; cut=" + cut);
                assertEquals(3, recovered.append(last), "append resumes the first unused seq after truncation");
            }
            try (QueueLog finalRead = new QueueLog(directory, config)) {
                for (int i = 0; i < prefix.size(); i++) {
                    assertEquals(prefix.get(i), finalRead.read(i).orElseThrow().content());
                }
                assertEquals(last, finalRead.read(3).orElseThrow().content());
            }
        }
    }

    @Test
    void checksumCorruptionAtTheTailDropsThatBatchAndAllowsCleanAppend() throws Exception {
        Path directory = tempDir.resolve("crc-corrupt");
        LogConfig config = new LogConfig(4096, 1, 1024 * 1024);
        List<MessageContent> prefix = List.of(
                message(1, header(3, null, 2), List.of(bytes("one"))),
                message(1, header(3, null, 2), List.of(bytes("two"))));
        MessageContent last = message(1, header(5, null, 2), List.of(bytes("three")));
        long prefixSize;
        try (QueueLog log = new QueueLog(directory, config)) {
            for (MessageContent content : prefix) {
                log.append(content);
            }
            prefixSize = Files.size(onlyLog(directory));
            log.append(last);
        }
        Path data = onlyLog(directory);
        long originalSize = Files.size(data);
        try (FileChannel channel = FileChannel.open(data, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer one = ByteBuffer.allocate(1);
            channel.read(one, originalSize - 3);
            one.flip();
            byte changed = (byte) (one.get() ^ 0x40);
            channel.write(ByteBuffer.wrap(new byte[]{changed}), originalSize - 3);
        }

        try (QueueLog recovered = new QueueLog(directory, config)) {
            assertEquals(originalSize - prefixSize, recovered.recoveryReport().discardedTailBytes());
            assertEquals(2, recovered.nextSequence());
            for (int i = 0; i < prefix.size(); i++) {
                assertEquals(prefix.get(i), recovered.read(i).orElseThrow().content());
            }
            assertTrue(recovered.read(2).isEmpty());
        }
    }

    @Test
    void crcValidButStructurallyInvalidTailNeverExposesAPartialMessage() throws Exception {
        Path directory = tempDir.resolve("invalid-structure");
        LogConfig config = new LogConfig(4096, 1, 1024 * 1024);
        MessageContent good = message(1, header(2, null, 2), List.of(bytes("ok")));
        try (QueueLog log = new QueueLog(directory, config)) {
            log.append(good);
        }
        long goodSize = Files.size(onlyLog(directory));

        // Header says body-size=5, but the one counted "message" has only its HEADER frame.
        byte[] orphanHeader = wire(new AmqpFrame(AmqpFrameType.HEADER, 1, header(5, null, 2)));
        byte[] badBatch = batch(1, orphanHeader);
        Files.write(onlyLog(directory), badBatch, StandardOpenOption.APPEND);

        try (QueueLog recovered = new QueueLog(directory, config)) {
            assertEquals(badBatch.length, recovered.recoveryReport().discardedTailBytes());
            assertEquals(goodSize, Files.size(onlyLog(directory)));
            assertEquals(1, recovered.nextSequence());
            assertEquals(good, recovered.read(0).orElseThrow().content());
            assertTrue(recovered.read(1).isEmpty());
        }
    }

    @Test
    void corruptionInAnAlreadySealedSegmentIsReportedWithoutDestroyingIt() throws Exception {
        Path directory = tempDir.resolve("sealed-corrupt");
        LogConfig config = new LogConfig(250, 50, 1024 * 1024);
        for (int i = 0; i < 12; i++) {
            try (QueueLog log = new QueueLog(directory, config)) {
                log.append(message(1, header(10, null, 2), List.of(pattern(10, i))));
            }
        }
        List<Path> logs;
        try (Stream<Path> files = Files.list(directory)) {
            logs = files.filter(path -> path.getFileName().toString().endsWith(".log")).sorted().toList();
        }
        assertTrue(logs.size() > 1, "the setup must have produced a sealed segment plus a newer segment");
        Path sealed = logs.get(0);
        long originalSize = Files.size(sealed);
        try (FileChannel channel = FileChannel.open(sealed, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer one = ByteBuffer.allocate(1);
            channel.read(one, originalSize - 1);
            one.flip();
            byte flipped = (byte) (one.get() ^ 0x01);
            channel.write(ByteBuffer.wrap(new byte[]{flipped}), originalSize - 1);
        }

        assertThrows(CorruptedLogException.class, () -> new QueueLog(directory, config));
        assertEquals(originalSize, Files.size(sealed), "a non-tail segment must not be silently truncated");
    }

    @Test
    void truncatingTheOnlyBatchToNothingRemovesTheSegmentAndReusesSequenceZero() throws Exception {
        Path directory = tempDir.resolve("only-batch");
        LogConfig config = LogConfig.defaults();
        MessageContent original = message(1, header(4, null, 2), List.of(bytes("data")));
        try (QueueLog log = new QueueLog(directory, config)) {
            log.append(original);
        }
        Path data = onlyLog(directory);
        try (FileChannel channel = FileChannel.open(data, StandardOpenOption.WRITE)) {
            channel.truncate(9);
        }
        try (QueueLog recovered = new QueueLog(directory, config)) {
            assertEquals(0, recovered.segments().size());
            assertEquals(0, recovered.nextSequence());
            assertEquals(0, recovered.recoveryReport().messages());
            assertEquals(9, recovered.recoveryReport().discardedTailBytes());
            assertFalse(Files.exists(data));
            assertEquals(0, recovered.append(original));
        }
        try (QueueLog finalRead = new QueueLog(directory, config)) {
            assertEquals(original, finalRead.read(0).orElseThrow().content());
        }
    }

    @Test
    void messageContentRejectsIncompleteOrMismatchedAmqpContent() {
        AmqpFrame header = new AmqpFrame(AmqpFrameType.HEADER, 2, header(3, null, 2));
        AmqpFrame otherChannel = new AmqpFrame(AmqpFrameType.BODY, 3, bytes("abc"));
        AmqpFrame tooMuch = new AmqpFrame(AmqpFrameType.BODY, 2, bytes("abcd"));
        AmqpFrame method = new AmqpFrame(AmqpFrameType.METHOD, 2, new byte[]{0, 0});
        AmqpFrame emptyHeader = new AmqpFrame(AmqpFrameType.HEADER, 2, header(0, null, 2));
        AmqpFrame trailingEmptyBody = new AmqpFrame(AmqpFrameType.BODY, 2, new byte[0]);
        assertThrows(IllegalArgumentException.class, () -> new MessageContent(List.of()));
        assertThrows(IllegalArgumentException.class, () -> new MessageContent(List.of(method)));
        assertThrows(IllegalArgumentException.class, () -> new MessageContent(List.of(header)));
        assertThrows(IllegalArgumentException.class, () -> new MessageContent(List.of(header, otherChannel)));
        assertThrows(IllegalArgumentException.class, () -> new MessageContent(List.of(header, tooMuch)));
        assertThrows(IllegalArgumentException.class,
                () -> new MessageContent(List.of(emptyHeader, trailingEmptyBody)),
                "a BODY frame after the declared content is already complete must be rejected");
    }

    @Test
    void logConfigRejectsValuesThatCannotBoundOrIndexStorage() {
        assertThrows(IllegalArgumentException.class, () -> new LogConfig(0, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> new LogConfig(1, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new LogConfig(1, 1, 0));
        assertThrows(IllegalArgumentException.class, () -> new LogConfig(1, 1, Integer.MAX_VALUE));
    }

    private static MessageContent message(int channel, byte[] headerPayload, List<byte[]> bodyChunks) {
        List<AmqpFrame> frames = new ArrayList<>();
        frames.add(new AmqpFrame(AmqpFrameType.HEADER, channel, headerPayload));
        for (byte[] chunk : bodyChunks) {
            frames.add(new AmqpFrame(AmqpFrameType.BODY, channel, chunk));
        }
        return new MessageContent(frames);
    }

    private static byte[] header(long bodySize, String contentType, Integer deliveryMode) {
        int flags = (contentType == null ? 0 : 0x8000) | (deliveryMode == null ? 0 : 0x1000);
        ByteBuffer fixed = ByteBuffer.allocate(14);
        fixed.putShort((short) 60);
        fixed.putShort((short) 0);
        fixed.putLong(bodySize);
        fixed.putShort((short) flags);
        ByteArrayOutputStream result = new ByteArrayOutputStream();
        result.writeBytes(fixed.array());
        if (contentType != null) {
            byte[] encoded = contentType.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            result.write(encoded.length);
            result.writeBytes(encoded);
        }
        if (deliveryMode != null) {
            result.write(deliveryMode);
        }
        return result.toByteArray();
    }

    private static byte[] wire(AmqpFrame... frames) {
        EmbeddedChannel encoder = new EmbeddedChannel(new AmqpFrameEncoder());
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            for (AmqpFrame frame : frames) {
                assertTrue(encoder.writeOutbound(frame));
                ByteBuf encoded = encoder.readOutbound();
                try {
                    byte[] part = new byte[encoded.readableBytes()];
                    encoded.readBytes(part);
                    out.writeBytes(part);
                } finally {
                    encoded.release();
                }
            }
            return out.toByteArray();
        } finally {
            encoder.finishAndReleaseAll();
        }
    }

    private static byte[] batch(int messageCount, byte[] payload) {
        ByteBuffer bytes = ByteBuffer.allocate(16 + payload.length);
        bytes.putInt(1);
        bytes.putInt(payload.length);
        bytes.putInt(messageCount);
        CRC32C crc = new CRC32C();
        crc.update(bytes.array(), 0, 12);
        crc.update(payload);
        bytes.putInt((int) crc.getValue());
        bytes.put(payload);
        return bytes.array();
    }

    private static List<byte[]> split(byte[] source, int seed) {
        List<byte[]> chunks = new ArrayList<>();
        if (source.length == 0) {
            return chunks;
        }
        int width = seed % 5 == 0 ? 1 : (seed % 5) * 7 + 2;
        for (int offset = 0; offset < source.length; offset += width) {
            chunks.add(Arrays.copyOfRange(source, offset, Math.min(source.length, offset + width)));
        }
        return chunks;
    }

    private static byte[] pattern(int length, int seed) {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) ((i * 131 + seed * 17) & 0xFF);
        }
        return bytes;
    }

    private static byte[] bytes(String text) {
        return text.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    private static Path onlyLog(Path directory) throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            List<Path> logs = files.filter(path -> path.getFileName().toString().endsWith(".log")).toList();
            assertEquals(1, logs.size(), () -> "expected one log in " + directory + ": " + logs);
            return logs.get(0);
        }
    }
}
