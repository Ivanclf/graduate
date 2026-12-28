package com.project.mq.benchmark;

import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.MessageContent;
import com.project.mq.storage.QueueLog;
import com.project.mq.storage.RecoveryReport;

import java.io.IOException;
import java.io.BufferedWriter;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

/**
 * T06 storage write-path and flush-strategy benchmark.
 *
 * <p>All variants append the same complete AMQP content message through {@link QueueLog}.
 * The three requested durable policies are per-record, fixed batch, and group commit.
 * Concurrent-per-record controls use the same C producers, workset, and closed-loop timing
 * as group commit but call {@code appendBatch([message]) + forceData()} directly without
 * a coordinator. The page-cache-only variant is a non-durable reference that skips the
 * force; it is not one of the durable policies.</p>
 *
 * <p>Run with {@code java -cp target/classes com.project.mq.benchmark.WritePathBenchmark
 * --output DIR --data DIR --label LABEL [--rounds N --appends-per-producer N]}. For
 * sequential variants the single producer makes N append calls per round; for group commit
 * each of the C producers makes N appends.</p>
 */
public final class WritePathBenchmark {

    static final int DEFAULT_ROUNDS = 7;
    static final int DEFAULT_APPENDS_PER_PRODUCER = 1024;
    static final int BODY_BYTES = 256;
    static final int MESSAGE_WIRE_BYTES = 287;
    static final int BATCH_ENVELOPE_BYTES = QueueLog.BATCH_HEADER_BYTES;
    static final long MAX_SEGMENT_BYTES = 128L * 1024 * 1024;
    static final int INDEX_INTERVAL_BYTES = 4096;

    private static final List<Variant> VARIANTS = List.of(
            new Variant(Kind.PER_RECORD, 1),
            new Variant(Kind.BATCH, 8),
            new Variant(Kind.BATCH, 32),
            new Variant(Kind.BATCH, 128),
            new Variant(Kind.CONCURRENT_PER_RECORD, 8),
            new Variant(Kind.CONCURRENT_PER_RECORD, 32),
            new Variant(Kind.CONCURRENT_PER_RECORD, 128),
            new Variant(Kind.GROUP_COMMIT, 8),
            new Variant(Kind.GROUP_COMMIT, 32),
            new Variant(Kind.GROUP_COMMIT, 128),
            new Variant(Kind.PAGE_CACHE, 1));

    private static final String RAW_HEADER = "strategy,parameter,durable,round,messages,write_batches,"
            + "fsync_calls,avg_batch_messages,elapsed_ns,elapsed_ms,throughput_msg_s,mean_ms,p50_ms,p95_ms,"
            + "p99_ms,max_ms";
    private static final String SUMMARY_HEADER = "strategy,parameter,durable,rounds,messages_total,"
            + "write_batches_total,fsync_calls_total,fsync_per_message,avg_batch_messages,"
            + "throughput_msg_s_median,throughput_msg_s_min,throughput_msg_s_max,mean_ms_pooled,"
            + "p50_ms_pooled,p95_ms_pooled,p99_ms_pooled,round_p99_ms_min,round_p99_ms_max,max_ms_pooled";

    private WritePathBenchmark() {
    }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        if (options.help) {
            System.out.println("Usage: WritePathBenchmark --output DIR --data DIR --label LABEL "
                    + "[--rounds N] [--appends-per-producer N]");
            return;
        }
        run(options.outputDirectory, options.dataDirectory, options.label, options.rounds,
                options.appendsPerProducer);
    }

    static void run(Path outputDirectory, Path dataDirectory, String label, int rounds,
                    int appendsPerProducer) throws Exception {
        Objects.requireNonNull(outputDirectory, "outputDirectory");
        Objects.requireNonNull(dataDirectory, "dataDirectory");
        if (label == null || label.isBlank()) {
            throw new IllegalArgumentException("label must not be blank");
        }
        if (rounds < 1) {
            throw new IllegalArgumentException("rounds must be positive: " + rounds);
        }
        if (appendsPerProducer < 1) {
            throw new IllegalArgumentException("appendsPerProducer must be positive: " + appendsPerProducer);
        }
        Files.createDirectories(outputDirectory);
        boolean rootExisted = Files.exists(dataDirectory);
        Files.createDirectories(dataDirectory);
        String prefix = "t06-" + label.replaceAll("[^A-Za-z0-9_-]", "_") + "-";
        Path session = Files.createTempDirectory(dataDirectory, prefix);
        MessageContent message = benchmarkMessage();
        if (message.frames().stream().mapToLong(AmqpFrame::wireSize).sum() != MESSAGE_WIRE_BYTES) {
            throw new IllegalStateException("benchmark fixture wire size changed");
        }

        StringBuilder rawCsv = new StringBuilder(RAW_HEADER).append('\n');
        StringBuilder summaryCsv = new StringBuilder(SUMMARY_HEADER).append('\n');
        System.out.printf(Locale.ROOT, "T06 benchmark label=%s rounds=%d appendsPerProducer=%d bodyBytes=%d%n",
                label, rounds, appendsPerProducer, BODY_BYTES);
        Path samplesTemp = Files.createTempFile(outputDirectory, "latency-samples.", ".tmp");
        Path rawTemp = null;
        Path summaryTemp = null;
        Path metadataTemp = null;
        try {
            try (BufferedWriter latencySamples = Files.newBufferedWriter(samplesTemp, StandardCharsets.UTF_8)) {
                latencySamples.write("strategy,parameter,round,latency_index,latency_ns");
                latencySamples.newLine();
                for (Variant variant : VARIANTS) {
                    Path warmupDirectory = session.resolve("warmup-" + variant.id());
                    RunResult warmup = execute(warmupDirectory, variant, appendsPerProducer, message);
                    verifyRecovered(warmupDirectory, warmup, message);
                    deleteRecursively(warmupDirectory);
                    LatencyStatistics warmStats = LatencyStatistics.of(warmup.latenciesNs);
                    System.out.printf(Locale.ROOT,
                            "WARMUP strategy=%s parameter=%d messages=%d fsync=%d throughput_msg_s=%.1f p99_ms=%.4f%n",
                            variant.strategy(), variant.parameter, warmup.messages, warmup.fsyncCalls,
                            throughput(warmup), warmStats.p99Ms());

                    List<RoundRow> rows = new ArrayList<>();
                    for (int round = 1; round <= rounds; round++) {
                        Path roundDirectory = session.resolve(variant.id() + "-round-" + round);
                        RunResult result = execute(roundDirectory, variant, appendsPerProducer, message);
                        verifyRecovered(roundDirectory, result, message);
                        deleteRecursively(roundDirectory);
                        LatencyStatistics statistics = LatencyStatistics.of(result.latenciesNs);
                        RoundRow row = new RoundRow(round, result, statistics, throughput(result));
                        rows.add(row);
                        rawCsv.append(rawRow(row)).append('\n');
                        writeLatencySamples(latencySamples, variant, round, result.latenciesNs);
                        System.out.printf(Locale.ROOT,
                                "ROUND strategy=%s parameter=%d round=%d messages=%d fsync=%d "
                                        + "throughput_msg_s=%.1f p50_ms=%.4f p99_ms=%.4f max_ms=%.4f%n",
                                variant.strategy(), variant.parameter, round, result.messages, result.fsyncCalls,
                                row.throughput, statistics.p50Ms(), statistics.p99Ms(), statistics.maxMs());
                    }
                    summaryCsv.append(summaryRow(variant, rows)).append('\n');
                }
            }

            // Publish the whole generation only after every variant and round succeeded;
            // a failed rerun must leave the previous complete set intact instead of mixing
            // a truncated samples file with stale raw/summary/metadata files.
            rawTemp = Files.createTempFile(outputDirectory, "raw-rounds.", ".tmp");
            Files.writeString(rawTemp, rawCsv);
            summaryTemp = Files.createTempFile(outputDirectory, "summary.", ".tmp");
            Files.writeString(summaryTemp, summaryCsv);
            metadataTemp = Files.createTempFile(outputDirectory, "metadata.", ".tmp");
            Files.writeString(metadataTemp, metadata(label, rounds, appendsPerProducer));
            publishReplacing(samplesTemp, outputDirectory.resolve("latency-samples.csv"));
            samplesTemp = null;
            publishReplacing(rawTemp, outputDirectory.resolve("raw-rounds.csv"));
            rawTemp = null;
            publishReplacing(summaryTemp, outputDirectory.resolve("summary.csv"));
            summaryTemp = null;
            publishReplacing(metadataTemp, outputDirectory.resolve("metadata.txt"));
            metadataTemp = null;
            System.out.println("SUMMARY_BEGIN");
            System.out.print(summaryCsv);
            System.out.println("SUMMARY_END");
        } finally {
            deleteQuietly(samplesTemp);
            deleteQuietly(rawTemp);
            deleteQuietly(summaryTemp);
            deleteQuietly(metadataTemp);
            deleteRecursively(session);
            if (!rootExisted) {
                Files.deleteIfExists(dataDirectory);
            }
        }
    }

    private static void publishReplacing(Path temporary, Path target) throws IOException {
        try {
            Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException unsupported) {
            Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static void deleteQuietly(Path path) {
        if (path == null) return;
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
            // Best-effort temp cleanup; the primary failure is already propagating.
        }
    }

    private static RunResult execute(Path directory, Variant variant, int appendsPerProducer,
                                     MessageContent message) throws Exception {
        if (variant.kind == Kind.GROUP_COMMIT) {
            return runGroupCommit(directory, variant, appendsPerProducer, message);
        }
        if (variant.kind == Kind.CONCURRENT_PER_RECORD) {
            return runConcurrentPerRecord(directory, variant, appendsPerProducer, message);
        }
        return runSequential(directory, variant, appendsPerProducer, message);
    }

    private static RunResult runSequential(Path directory, Variant variant, int appendsPerProducer,
                                           MessageContent message) throws Exception {
        int batchSize = variant.parameter;
        long totalLong = (long) appendsPerProducer * batchSize;
        if (totalLong > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("too many messages in one round: " + totalLong);
        }
        int totalMessages = (int) totalLong;
        List<MessageContent> batch = new ArrayList<>(batchSize);
        long[] latencies = new long[totalMessages];
        long elapsed;
        long forceCalls;
        try (QueueLog log = new QueueLog(directory, benchmarkConfig())) {
            long start = System.nanoTime();
            long done = start;
            for (int group = 0; group < appendsPerProducer; group++) {
                int base = group * batchSize;
                batch.clear();
                for (int i = 0; i < batchSize; i++) {
                    // The handoff time is when this message enters the producer's batch buffer.
                    latencies[base + i] = System.nanoTime();
                    batch.add(message);
                }
                log.appendBatch(batch);
                if (variant.kind != Kind.PAGE_CACHE) {
                    log.forceData();
                }
                done = System.nanoTime();
                for (int i = 0; i < batchSize; i++) {
                    latencies[base + i] = done - latencies[base + i];
                }
            }
            if (log.nextSequence() != totalMessages) {
                throw new IllegalStateException("log sequence " + log.nextSequence()
                        + " does not match durable messages " + totalMessages);
            }
            elapsed = done - start;
            forceCalls = log.forceInvocations();
        }
        return new RunResult(variant, totalMessages, appendsPerProducer, forceCalls, elapsed, latencies);
    }

    private static RunResult runGroupCommit(Path directory, Variant variant, int appendsPerProducer,
                                            MessageContent message) throws Exception {
        int producers = variant.parameter;
        long totalLong = (long) producers * appendsPerProducer;
        if (totalLong > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("too many messages in one round: " + totalLong);
        }
        int totalMessages = (int) totalLong;
        long[][] producerLatencies = new long[producers][appendsPerProducer];
        long[] finishedAt = new long[producers];
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch ready = new CountDownLatch(producers);
        CountDownLatch start = new CountDownLatch(1);
        Thread[] threads = new Thread[producers];
        long elapsed;
        long groups;
        long committed;
        long forceCalls;
        try (QueueLog log = new QueueLog(directory, benchmarkConfig());
             GroupCommitWriter writer = new GroupCommitWriter(log)) {
            for (int producer = 0; producer < producers; producer++) {
                int index = producer;
                threads[producer] = new Thread(() -> {
                    try {
                        ready.countDown();
                        start.await();
                        long[] ownLatencies = producerLatencies[index];
                        for (int iteration = 0; iteration < appendsPerProducer; iteration++) {
                            long submitted = System.nanoTime();
                            writer.append(message);
                            ownLatencies[iteration] = System.nanoTime() - submitted;
                        }
                        finishedAt[index] = System.nanoTime();
                    } catch (Throwable producerFailure) {
                        failure.compareAndSet(null, producerFailure);
                    }
                }, "t06-producer-" + producer);
                threads[producer].setDaemon(true);
                threads[producer].start();
            }
            if (!ready.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("producer threads did not become ready");
            }
            long startNanos = System.nanoTime();
            start.countDown();
            for (Thread thread : threads) {
                thread.join(120_000);
                if (thread.isAlive()) {
                    throw new IllegalStateException("producer did not finish: " + thread.getName());
                }
            }
            Throwable failed = failure.get();
            if (failed != null) {
                if (failed instanceof Exception exception) {
                    throw exception;
                }
                throw new IllegalStateException("producer failed", failed);
            }
            long endNanos = Arrays.stream(finishedAt).max().orElseThrow();
            elapsed = endNanos - startNanos;
            groups = writer.committedGroups();
            committed = writer.committedMessages();
            forceCalls = log.forceInvocations();
        }
        if (committed != totalMessages) {
            throw new IllegalStateException("group commit acknowledged " + committed
                    + " messages, expected " + totalMessages);
        }
        if (groups < 1 || groups > totalMessages) {
            throw new IllegalStateException("invalid group count " + groups);
        }
        long[] latencies = new long[totalMessages];
        for (int producer = 0; producer < producers; producer++) {
            System.arraycopy(producerLatencies[producer], 0, latencies,
                    producer * appendsPerProducer, appendsPerProducer);
        }
        return new RunResult(variant, totalMessages, groups, forceCalls, elapsed, latencies);
    }

    /**
     * Concurrency control: C producers use the same workset and start gate as group commit,
     * but a fair lock serializes one single-message append plus its own force at a time.
     * No group coordinator or shared wake-up exists in this variant. Fair admission avoids
     * turning the control into a monitor-barging tail-latency stress test.
     */
    private static RunResult runConcurrentPerRecord(Path directory, Variant variant,
                                                    int appendsPerProducer, MessageContent message)
            throws Exception {
        int producers = variant.parameter;
        long totalLong = (long) producers * appendsPerProducer;
        if (totalLong > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("too many messages in one round: " + totalLong);
        }
        int totalMessages = (int) totalLong;
        long[][] producerLatencies = new long[producers][appendsPerProducer];
        long[] finishedAt = new long[producers];
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch ready = new CountDownLatch(producers);
        CountDownLatch start = new CountDownLatch(1);
        Thread[] threads = new Thread[producers];
        List<MessageContent> single = List.of(message);
        ReentrantLock admission = new ReentrantLock(true);
        long elapsed;
        long forceCalls;
        try (QueueLog log = new QueueLog(directory, benchmarkConfig())) {
            for (int producer = 0; producer < producers; producer++) {
                int index = producer;
                threads[producer] = new Thread(() -> {
                    try {
                        ready.countDown();
                        start.await();
                        long[] ownLatencies = producerLatencies[index];
                        for (int iteration = 0; iteration < appendsPerProducer; iteration++) {
                            long submitted = System.nanoTime();
                            admission.lockInterruptibly();
                            try {
                                log.appendBatch(single);
                                log.forceData();
                            } finally {
                                admission.unlock();
                            }
                            ownLatencies[iteration] = System.nanoTime() - submitted;
                        }
                        finishedAt[index] = System.nanoTime();
                    } catch (Throwable producerFailure) {
                        failure.compareAndSet(null, producerFailure);
                    }
                }, "t06-concurrent-producer-" + producer);
                threads[producer].setDaemon(true);
                threads[producer].start();
            }
            if (!ready.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("concurrent producer threads did not become ready");
            }
            long startNanos = System.nanoTime();
            start.countDown();
            for (Thread thread : threads) {
                thread.join(120_000);
                if (thread.isAlive()) {
                    throw new IllegalStateException("concurrent producer did not finish: " + thread.getName());
                }
            }
            Throwable failed = failure.get();
            if (failed != null) {
                if (failed instanceof Exception exception) {
                    throw exception;
                }
                throw new IllegalStateException("concurrent producer failed", failed);
            }
            if (log.nextSequence() != totalMessages) {
                throw new IllegalStateException("concurrent per-record sequence " + log.nextSequence()
                        + " does not match messages " + totalMessages);
            }
            long endNanos = Arrays.stream(finishedAt).max().orElseThrow();
            elapsed = endNanos - startNanos;
            forceCalls = log.forceInvocations();
        }
        long[] latencies = new long[totalMessages];
        for (int producer = 0; producer < producers; producer++) {
            System.arraycopy(producerLatencies[producer], 0, latencies,
                    producer * appendsPerProducer, appendsPerProducer);
        }
        return new RunResult(variant, totalMessages, totalMessages, forceCalls, elapsed, latencies);
    }

    private static void verifyRecovered(Path directory, RunResult result, MessageContent expected)
            throws IOException {
        try (QueueLog reopened = new QueueLog(directory, benchmarkConfig())) {
            RecoveryReport report = reopened.recoveryReport();
            if (report.messages() != result.messages || report.discardedTailBytes() != 0) {
                throw new IllegalStateException("reopen recovered " + report.messages() + " messages and discarded "
                        + report.discardedTailBytes() + " bytes, expected " + result.messages + " and 0");
            }
            if (reopened.segments().size() != 1) {
                throw new IllegalStateException("one benchmark round must stay within one segment");
            }
            long expectedBytes = (long) result.messages * MESSAGE_WIRE_BYTES
                    + (long) result.writeBatches * BATCH_ENVELOPE_BYTES;
            long actualBytes = reopened.segments().get(0).bytes();
            if (actualBytes != expectedBytes) {
                throw new IllegalStateException("log has " + actualBytes + " bytes, expected " + expectedBytes);
            }
            if (!reopened.read(0).orElseThrow().content().equals(expected)
                    || !reopened.read(result.messages - 1).orElseThrow().content().equals(expected)) {
                throw new IllegalStateException("recovered boundary messages differ from the appended content");
            }
        }
    }

    private static LogConfig benchmarkConfig() {
        return new LogConfig(MAX_SEGMENT_BYTES, INDEX_INTERVAL_BYTES, LogConfig.DEFAULT_MAX_BATCH_BYTES);
    }

    private static MessageContent benchmarkMessage() {
        byte[] body = new byte[BODY_BYTES];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) (i * 131 + 17);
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

    private static double throughput(RunResult result) {
        return result.messages * 1_000_000_000.0 / result.elapsedNanos;
    }

    private static String rawRow(RoundRow row) {
        RunResult result = row.result;
        LatencyStatistics statistics = row.statistics;
        return String.join(",",
                result.variant.strategy(), Integer.toString(result.variant.parameter),
                Boolean.toString(result.variant.durable()), Integer.toString(row.round),
                Long.toString(result.messages), Long.toString(result.writeBatches),
                Long.toString(result.fsyncCalls),
                decimal((double) result.messages / result.writeBatches, 6),
                Long.toString(result.elapsedNanos), decimal(result.elapsedNanos / 1_000_000.0, 4),
                decimal(row.throughput, 1), decimal(statistics.meanMs(), 4),
                decimal(statistics.p50Ms(), 4), decimal(statistics.p95Ms(), 4),
                decimal(statistics.p99Ms(), 4), decimal(statistics.maxMs(), 4));
    }

    private static void writeLatencySamples(BufferedWriter out, Variant variant, int round,
                                             long[] latenciesNs) throws IOException {
        for (int index = 0; index < latenciesNs.length; index++) {
            out.write(variant.strategy());
            out.write(',');
            out.write(Integer.toString(variant.parameter));
            out.write(',');
            out.write(Integer.toString(round));
            out.write(',');
            out.write(Integer.toString(index));
            out.write(',');
            out.write(Long.toString(latenciesNs[index]));
            out.newLine();
        }
    }

    private static String summaryRow(Variant variant, List<RoundRow> rows) {
        long messages = 0;
        long writeBatches = 0;
        long fsyncCalls = 0;
        double[] throughputValues = new double[rows.size()];
        double[] p99Values = new double[rows.size()];
        long sampleCount = 0;
        for (int i = 0; i < rows.size(); i++) {
            RoundRow row = rows.get(i);
            messages += row.result.messages;
            writeBatches += row.result.writeBatches;
            fsyncCalls += row.result.fsyncCalls;
            throughputValues[i] = row.throughput;
            p99Values[i] = row.statistics.p99Ms();
            sampleCount += row.result.latenciesNs.length;
        }
        if (sampleCount > Integer.MAX_VALUE) {
            throw new IllegalStateException("too many pooled latency samples: " + sampleCount);
        }
        long[] pooled = new long[(int) sampleCount];
        int offset = 0;
        for (RoundRow row : rows) {
            System.arraycopy(row.result.latenciesNs, 0, pooled, offset, row.result.latenciesNs.length);
            offset += row.result.latenciesNs.length;
        }
        LatencyStatistics statistics = LatencyStatistics.of(pooled);
        Arrays.sort(throughputValues);
        Arrays.sort(p99Values);
        double medianThroughput = median(throughputValues);
        double fsyncPerMessage = fsyncCalls == 0 ? 0.0 : (double) fsyncCalls / messages;
        return String.join(",",
                variant.strategy(), Integer.toString(variant.parameter), Boolean.toString(variant.durable()),
                Integer.toString(rows.size()), Long.toString(messages), Long.toString(writeBatches),
                Long.toString(fsyncCalls), decimal(fsyncPerMessage, 8),
                decimal((double) messages / writeBatches, 6),
                decimal(medianThroughput, 1), decimal(throughputValues[0], 1),
                decimal(throughputValues[throughputValues.length - 1], 1),
                decimal(statistics.meanMs(), 4), decimal(statistics.p50Ms(), 4),
                decimal(statistics.p95Ms(), 4), decimal(statistics.p99Ms(), 4),
                decimal(p99Values[0], 4), decimal(p99Values[p99Values.length - 1], 4),
                decimal(statistics.maxMs(), 4));
    }

    private static double median(double[] sorted) {
        int middle = sorted.length / 2;
        return sorted.length % 2 == 0 ? (sorted[middle - 1] + sorted[middle]) / 2.0 : sorted[middle];
    }

    private static String decimal(double value, int digits) {
        return String.format(Locale.ROOT, "%." + digits + "f", value);
    }

    private static String metadata(String label, int rounds, int appendsPerProducer) {
        String gitCommit = gitOutput("rev-parse", "HEAD");
        String gitStatus = gitOutput("status", "--porcelain", "--untracked-files=no");
        return String.join(System.lineSeparator(),
                "label=" + label,
                "timestamp=" + Instant.now(),
                "os.name=" + System.getProperty("os.name"),
                "os.version=" + System.getProperty("os.version"),
                "os.arch=" + System.getProperty("os.arch"),
                "java.version=" + System.getProperty("java.version"),
                "java.vendor=" + System.getProperty("java.vendor"),
                "availableProcessors=" + Runtime.getRuntime().availableProcessors(),
                "rounds=" + rounds,
                "warmupRoundsPerVariant=1",
                "appendsPerProducer=" + appendsPerProducer,
                "appendsPerProducerMeaning=per round: appendBatch calls for sequential variants; "
                        + "append calls by each of the C producers for concurrent-per-record and group commit",
                "bodyBytes=" + BODY_BYTES,
                "messageWireBytes=" + MESSAGE_WIRE_BYTES,
                "batchEnvelopeBytes=" + BATCH_ENVELOPE_BYTES,
                "maxSegmentBytes=" + MAX_SEGMENT_BYTES,
                "indexIntervalBytes=" + INDEX_INTERVAL_BYTES,
                "variants=" + VARIANTS.stream().map(Variant::id).toList(),
                "gitCommit=" + (gitCommit == null ? "unavailable" : gitCommit),
                "gitTrackedDirty=" + (gitStatus == null ? "unavailable" : !gitStatus.isEmpty()),
                "benchmarkClassSha256=" + classSha256(),
                "benchmarkClassSha256Scope=WritePathBenchmark.class only; tracked source revision is gitCommit plus gitTrackedDirty",
                "latencySamples=latency-samples.csv; one latency_ns row per message per round",
                "fsyncCalls=instrumented QueueLog.forceData FileChannel.force(true) invocation count; not an OS syscall trace",
                "forceCall=FileChannel.force(true) on dirty data segments",
                "durableField=true means completion after forceData; indexes and directory entries are not forced",
                "latency=producer hand-off to forceData completion; fixed batches timestamp each message "
                        + "when it enters the batch; nearest-rank percentiles",
                "concurrentPerRecordControl=C producers share a fair ReentrantLock for one append plus "
                        + "its own forceData, with no group coordinator",
                "throughput=successfully appended and acknowledged messages divided by round wall time");
    }

    private static String gitOutput(String... arguments) {
        try {
            String[] command = new String[arguments.length + 1];
            command[0] = "git";
            System.arraycopy(arguments, 0, command, 1, arguments.length);
            Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
            // Reading only after waitFor deadlocks when git output fills the OS pipe.
            java.util.concurrent.FutureTask<byte[]> reader = new java.util.concurrent.FutureTask<>(
                    () -> process.getInputStream().readAllBytes());
            Thread readerThread = new Thread(reader, "t06-git-output-reader");
            readerThread.setDaemon(true);
            readerThread.start();
            if (!process.waitFor(5, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                process.waitFor(1, TimeUnit.SECONDS);
                return null;
            }
            byte[] output;
            try {
                output = reader.get(1, TimeUnit.SECONDS);
            } catch (java.util.concurrent.TimeoutException | java.util.concurrent.ExecutionException unreadable) {
                process.destroyForcibly();
                return null;
            }
            if (process.exitValue() != 0) {
                return null;
            }
            return new String(output, StandardCharsets.UTF_8).trim();
        } catch (InterruptedException unavailable) {
            Thread.currentThread().interrupt();
            return null;
        } catch (IOException unavailable) {
            return null;
        }
    }

    private static String classSha256() {
        try (InputStream input = WritePathBenchmark.class.getResourceAsStream("WritePathBenchmark.class")) {
            if (input == null) {
                return "unavailable";
            }
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(input.readAllBytes()));
        } catch (Exception unavailable) {
            return "unavailable";
        }
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(path);
            }
        }
    }

    private enum Kind {
        PER_RECORD, BATCH, CONCURRENT_PER_RECORD, GROUP_COMMIT, PAGE_CACHE
    }

    private record Variant(Kind kind, int parameter) {
        private String strategy() {
            return switch (kind) {
                case PER_RECORD -> "per-record";
                case BATCH -> "batch";
                case CONCURRENT_PER_RECORD -> "concurrent-per-record";
                case GROUP_COMMIT -> "group-commit";
                case PAGE_CACHE -> "page-cache-only";
            };
        }

        private boolean durable() {
            return kind != Kind.PAGE_CACHE;
        }

        private String id() {
            return strategy() + "-" + parameter;
        }
    }

    private record RunResult(Variant variant, int messages, long writeBatches, long fsyncCalls,
                             long elapsedNanos, long[] latenciesNs) {
    }

    private record RoundRow(int round, RunResult result, LatencyStatistics statistics, double throughput) {
    }

    private static final class Options {
        private Path outputDirectory = Path.of("t06-benchmark-output");
        private Path dataDirectory = Path.of(System.getProperty("java.io.tmpdir"), "t06-write-benchmark");
        private String label = System.getProperty("os.name", "unknown");
        private int rounds = DEFAULT_ROUNDS;
        private int appendsPerProducer = DEFAULT_APPENDS_PER_PRODUCER;
        private boolean help;

        private static Options parse(String[] args) {
            Options options = new Options();
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                switch (arg) {
                    case "--output" -> options.outputDirectory = Path.of(value(args, ++i, arg));
                    case "--data" -> options.dataDirectory = Path.of(value(args, ++i, arg));
                    case "--label" -> options.label = value(args, ++i, arg);
                    case "--rounds" -> options.rounds = Integer.parseInt(value(args, ++i, arg));
                    case "--appends-per-producer" ->
                            options.appendsPerProducer = Integer.parseInt(value(args, ++i, arg));
                    case "--help", "-h" -> options.help = true;
                    default -> throw new IllegalArgumentException("unknown option: " + arg);
                }
            }
            return options;
        }

        private static String value(String[] args, int index, String option) {
            if (index >= args.length) {
                throw new IllegalArgumentException("missing value for " + option);
            }
            return args[index];
        }
    }
}
