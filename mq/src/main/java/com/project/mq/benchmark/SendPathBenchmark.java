package com.project.mq.benchmark;

import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameDecoder;
import com.project.mq.protocol.AmqpFrameEncoder;
import com.project.mq.protocol.AmqpFrameType;
import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.IoHandlerFactory;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.ServerChannel;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollIoHandler;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.epoll.EpollSocketChannel;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.concurrent.DefaultThreadFactory;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Stream;
import java.util.jar.JarFile;

/**
 * T10 outbound copy-overhead ablation over real loopback TCP.
 *
 * <p>Every message is a valid AMQP content sequence: one content HEADER frame followed by
 * BODY frames of at most {@code frame-max - 8} payload bytes. The copy path is the existing
 * broker style: {@code AmqpFrame} payloads are defensively copied and passed through
 * {@link AmqpFrameEncoder}. The candidate FileRegion path still sends the HEADER through
 * the encoder, but rewrites each BODY frame header and frame-end in small ByteBufs and
 * transfers only BODY payload slices from a file with {@link SharedFileRegion}.</p>
 *
 * <p>The spool contains source frames, so this is a re-fragmentation experiment rather than
 * a "copy one contiguous memory block" microbenchmark: one source BODY frame may be split
 * across target frames, and one target frame may concatenate payload ranges separated by
 * source wire headers. Embedded source framing is skipped, never sent as payload.</p>
 *
 * <p>Run with {@code java -cp <classes-and-dependencies> com.project.mq.benchmark.SendPathBenchmark
 * --output DIR --data DIR --label LABEL --run-id ID [--rounds N]}.</p>
 */
public final class SendPathBenchmark {

    static final int DEFAULT_ROUNDS = 7;
    static final int WARMUP_RUNS_PER_CONFIGURATION_PATH = 1;
    static final int SOURCE_FRAME_MAX = 65_536;
    static final int FRAME_CHANNEL = 1;
    static final int WINDOW_TARGET_BYTES = 32 * 1024 * 1024;
    static final int WINDOW_MAX_MESSAGES = 256;
    static final long TRIAL_TIMEOUT_SECONDS = 120;

    static final List<PayloadCase> DEFAULT_PAYLOAD_CASES = List.of(
            new PayloadCase(1_024, 16_384, SOURCE_FRAME_MAX),
            new PayloadCase(65_536, 2_048, SOURCE_FRAME_MAX),
            new PayloadCase(1_048_576, 128, SOURCE_FRAME_MAX),
            new PayloadCase(4_194_304, 32, SOURCE_FRAME_MAX));
    static final List<Integer> DEFAULT_FRAME_MAXES = List.of(8_192, 65_536, 131_072);

    private static final String RAW_HEADER = "path,body_bytes,source_frame_max,frame_max,round,"
            + "messages,window_messages,body_frames_per_message,elapsed_ns,throughput_mib_s,"
            + "throughput_msg_s,mean_ms,p50_ms,"
            + "p95_ms,p99_ms,max_ms,process_cpu_ns,process_cpu_ms_per_mib,server_thread_cpu_ns,"
            + "server_thread_cpu_ms_per_mib,cpu_cores_used,copy_body_bytes,file_region_count,"
            + "file_region_bytes,file_region_transferred_bytes,validated_messages";
    private static final String SUMMARY_HEADER = "path,body_bytes,source_frame_max,frame_max,rounds,"
            + "messages_total,window_messages,"
            + "throughput_mib_s_median,throughput_mib_s_min,throughput_mib_s_max,"
            + "process_cpu_ms_per_mib_median,process_cpu_ms_per_mib_min,process_cpu_ms_per_mib_max,"
            + "server_thread_cpu_ms_per_mib_median,server_thread_cpu_ms_per_mib_min,"
            + "server_thread_cpu_ms_per_mib_max,mean_ms_pooled,p50_ms_pooled,p95_ms_pooled,"
            + "p99_ms_pooled,round_p99_ms_min,round_p99_ms_max,body_frames_per_message,"
            + "copy_body_bytes_total,file_region_count_total,file_region_bytes_total,"
            + "file_region_transferred_bytes_total,validated_messages_total";
    private static final String SAMPLE_HEADER = "path,body_bytes,source_frame_max,frame_max,round,"
            + "message_index,latency_ns";

    private SendPathBenchmark() {
    }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        if (options.help) {
            System.out.println("Usage: SendPathBenchmark --output DIR --data DIR --label LABEL "
                    + "--run-id ID [--rounds N] [--allow-dirty]");
            System.out.println("Default payload cases (bodyBytes x messages, sourceFrameMax="
                    + SOURCE_FRAME_MAX + "): " + DEFAULT_PAYLOAD_CASES);
            System.out.println("Default frame-max values: " + DEFAULT_FRAME_MAXES);
            return;
        }
        String status = gitOutput("status", "--porcelain", "--untracked-files=all");
        if (status == null) {
            throw new IllegalStateException("cannot verify the Git working tree before benchmarking");
        }
        if (!status.isEmpty() && !options.allowDirty) {
            throw new IllegalStateException("refusing non-clean benchmark provenance; commit the "
                    + "tracked inputs or pass --allow-dirty for an exploratory run");
        }
        String runId = options.runId == null ? UUID.randomUUID().toString() : options.runId;
        runMatrix(options.outputDirectory, options.dataDirectory, options.label, options.rounds,
                runId, DEFAULT_PAYLOAD_CASES, DEFAULT_FRAME_MAXES);
    }

    /**
     * Runs the complete matrix. One warmup run is performed for every (payload, frame-max,
     * path) before its measured rounds. Rounds alternate which path runs first.
     */
    static void runMatrix(Path outputDirectory, Path dataDirectory, String label, int rounds,
                          String runId, List<PayloadCase> payloadCases, List<Integer> frameMaxes)
            throws Exception {
        Objects.requireNonNull(outputDirectory, "outputDirectory");
        Objects.requireNonNull(dataDirectory, "dataDirectory");
        Objects.requireNonNull(payloadCases, "payloadCases");
        Objects.requireNonNull(frameMaxes, "frameMaxes");
        if (label == null || label.isBlank()) {
            throw new IllegalArgumentException("label must not be blank");
        }
        if (runId == null || runId.isBlank()) {
            throw new IllegalArgumentException("runId must not be blank");
        }
        if (rounds < 1) {
            throw new IllegalArgumentException("rounds must be positive: " + rounds);
        }
        if (payloadCases.isEmpty() || frameMaxes.isEmpty()) {
            throw new IllegalArgumentException("payloadCases and frameMaxes must not be empty");
        }
        for (int frameMax : frameMaxes) {
            if (frameMax < AmqpConstants.FRAME_MIN_SIZE) {
                throw new IllegalArgumentException("frameMax must be at least "
                        + AmqpConstants.FRAME_MIN_SIZE + ", got " + frameMax);
            }
        }
        Files.createDirectories(outputDirectory);
        int expectedRoundRows = Math.multiplyExact(
                Math.multiplyExact(payloadCases.size(), frameMaxes.size()),
                Math.multiplyExact(SendPath.values().length, rounds));
        int expectedSummaryRows = Math.multiplyExact(
                Math.multiplyExact(payloadCases.size(), frameMaxes.size()), SendPath.values().length);
        long expectedValidatedMessages = 0;
        for (PayloadCase payload : payloadCases) {
            expectedValidatedMessages = Math.addExact(expectedValidatedMessages,
                    (long) payload.messages() * frameMaxes.size() * SendPath.values().length * rounds);
        }
        boolean rootExisted = Files.exists(dataDirectory);
        Files.createDirectories(dataDirectory);
        String prefix = "t10-" + label.replaceAll("[^A-Za-z0-9_-]", "_") + "-";
        Path session = Files.createTempDirectory(dataDirectory, prefix);
        List<RoundRecord> records = new ArrayList<>();
        Path samplesTemp = null;
        Path rawTemp = null;
        Path summaryTemp = null;
        Path metadataTemp = null;
        Path summaryTextTemp = null;
        try (Harness harness = new Harness()) {
            samplesTemp = Files.createTempFile(outputDirectory, "latency-samples.", ".tmp");
            try (BufferedWriter samples = Files.newBufferedWriter(
                    samplesTemp, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE)) {
                samples.write(SAMPLE_HEADER);
                samples.newLine();
                int configurationOrdinal = 0;
                for (PayloadCase payload : payloadCases) {
                    Path spool = session.resolve("body-" + payload.bodyBytes()
                            + "-source-" + payload.sourceFrameMax() + ".spool");
                    FileBackedMessage message = FileBackedMessage.write(spool, payload.bodyBytes(),
                            payload.sourceFrameMax());
                    for (int frameMax : frameMaxes) {
                        for (SendPath path : SendPath.values()) {
                            harness.runTrial(path, message, frameMax, payload.messages(), 0);
                        }
                        for (int round = 1; round <= rounds; round++) {
                            boolean copyFirst = ((configurationOrdinal + round) & 1) == 0;
                            List<SendPath> order = copyFirst
                                    ? List.of(SendPath.COPY, SendPath.FILE_REGION)
                                    : List.of(SendPath.FILE_REGION, SendPath.COPY);
                            for (SendPath path : order) {
                                RoundRecord record = harness.runTrial(
                                        path, message, frameMax, payload.messages(), round);
                                records.add(record);
                                writeSamples(samples, record);
                                System.out.printf(Locale.ROOT,
                                        "ROUND path=%s bodyBytes=%d sourceFrameMax=%d frameMax=%d "
                                                + "round=%d messages=%d windowMessages=%d "
                                                + "throughputMiB/s=%.2f p99Ms=%.4f cpuMs/MiB=%.3f%n",
                                        record.path.wireName, record.bodyBytes, record.sourceFrameMax,
                                        record.frameMax, record.round, record.messages,
                                        record.windowMessages, record.throughputMibS,
                                        record.statistics.p99Ms(), record.processCpuMsPerMib);
                            }
                        }
                        configurationOrdinal++;
                    }
                }
            }

            if (records.size() != expectedRoundRows) {
                throw new IllegalStateException("completed " + records.size()
                        + " measured rows, expected " + expectedRoundRows);
            }
            List<String> summaryLines = summaryRows(records, rounds);
            if (summaryLines.size() - 1 != expectedSummaryRows) {
                throw new IllegalStateException("wrote " + (summaryLines.size() - 1)
                        + " summary rows, expected " + expectedSummaryRows);
            }
            long observedValidatedMessages = 0;
            for (RoundRecord record : records) {
                observedValidatedMessages = Math.addExact(observedValidatedMessages,
                        record.validatedMessages);
            }
            if (observedValidatedMessages != expectedValidatedMessages) {
                throw new IllegalStateException("validated " + observedValidatedMessages
                        + " messages, expected " + expectedValidatedMessages);
            }
            List<String> rawLines = new ArrayList<>();
            rawLines.add(RAW_HEADER);
            for (RoundRecord record : records) {
                rawLines.add(record.rawRow());
            }
            rawTemp = Files.createTempFile(outputDirectory, "raw-rounds.", ".tmp");
            Files.write(rawTemp, rawLines, StandardCharsets.UTF_8);
            summaryTemp = Files.createTempFile(outputDirectory, "summary.", ".tmp");
            Files.write(summaryTemp, summaryLines, StandardCharsets.UTF_8);
            metadataTemp = Files.createTempFile(outputDirectory, "metadata.", ".tmp");
            Files.writeString(metadataTemp,
                    metadata(label, runId, rounds, payloadCases, frameMaxes, harness), StandardCharsets.UTF_8);
            String summary = "run_id=" + runId + System.lineSeparator()
                    + "label=" + label + System.lineSeparator()
                    + "rounds=" + rounds + System.lineSeparator()
                    + "all_configurations_completed=true" + System.lineSeparator()
                    + "expected_round_rows=" + expectedRoundRows + System.lineSeparator()
                    + "observed_round_rows=" + records.size() + System.lineSeparator()
                    + "expected_summary_rows=" + expectedSummaryRows + System.lineSeparator()
                    + "observed_summary_rows=" + (summaryLines.size() - 1) + System.lineSeparator()
                    + "expected_validated_messages=" + expectedValidatedMessages + System.lineSeparator()
                    + "observed_validated_messages=" + observedValidatedMessages
                    + System.lineSeparator();
            summaryTextTemp = Files.createTempFile(outputDirectory, "summary.", ".txt.tmp");
            Files.writeString(summaryTextTemp, summary, StandardCharsets.UTF_8);
            // Publish only after the complete matrix, row-count checks and all temp files
            // are ready. A failed rerun leaves the previous evidence generation intact.
            publishReplacing(samplesTemp, outputDirectory.resolve("latency-samples.csv"));
            samplesTemp = null;
            publishReplacing(rawTemp, outputDirectory.resolve("raw-rounds.csv"));
            rawTemp = null;
            publishReplacing(summaryTemp, outputDirectory.resolve("summary.csv"));
            summaryTemp = null;
            publishReplacing(metadataTemp, outputDirectory.resolve("metadata.txt"));
            metadataTemp = null;
            publishReplacing(summaryTextTemp, outputDirectory.resolve("summary.txt"));
            summaryTextTemp = null;
            System.out.println("T10_COMPLETE " + summary.replace(System.lineSeparator(), " "));
            System.out.print(Files.readString(outputDirectory.resolve("summary.csv"), StandardCharsets.UTF_8));
        } finally {
            deleteQuietly(samplesTemp);
            deleteQuietly(rawTemp);
            deleteQuietly(summaryTemp);
            deleteQuietly(metadataTemp);
            deleteQuietly(summaryTextTemp);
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

    private static void writeSamples(BufferedWriter writer, RoundRecord record) throws IOException {
        StringBuilder batch = new StringBuilder(64 * 1024);
        for (int i = 0; i < record.latenciesNs.length; i++) {
            batch.append(record.path.wireName).append(',')
                    .append(record.bodyBytes).append(',')
                    .append(record.sourceFrameMax).append(',')
                    .append(record.frameMax).append(',')
                    .append(record.round).append(',')
                    .append(i).append(',')
                    .append(record.latenciesNs[i]).append('\n');
            if (batch.length() >= 60 * 1024) {
                writer.write(batch.toString());
                batch.setLength(0);
            }
        }
        writer.write(batch.toString());
    }

    private static List<String> summaryRows(List<RoundRecord> records, int expectedRounds) {
        Map<GroupKey, List<RoundRecord>> groups = new LinkedHashMap<>();
        for (RoundRecord record : records) {
            groups.computeIfAbsent(new GroupKey(record.path, record.bodyBytes,
                            record.sourceFrameMax, record.frameMax),
                    ignored -> new ArrayList<>()).add(record);
        }
        List<String> lines = new ArrayList<>();
        lines.add(SUMMARY_HEADER);
        for (Map.Entry<GroupKey, List<RoundRecord>> entry : groups.entrySet()) {
            List<RoundRecord> group = entry.getValue();
            if (group.size() != expectedRounds) {
                throw new IllegalStateException("configuration " + entry.getKey() + " has "
                        + group.size() + " measured rounds, expected " + expectedRounds);
            }
            double[] throughput = new double[group.size()];
            double[] cpu = new double[group.size()];
            double[] serverCpu = new double[group.size()];
            double[] roundP99 = new double[group.size()];
            long messagesTotal = 0;
            long copyBytesTotal = 0;
            long regionCountTotal = 0;
            long regionBytesTotal = 0;
            long regionTransferredTotal = 0;
            long validatedTotal = 0;
            for (int i = 0; i < group.size(); i++) {
                RoundRecord record = group.get(i);
                throughput[i] = record.throughputMibS;
                cpu[i] = record.processCpuMsPerMib;
                serverCpu[i] = record.serverThreadCpuMsPerMib;
                roundP99[i] = record.statistics.p99Ms();
                messagesTotal += record.messages;
                copyBytesTotal += record.copyBodyBytes;
                regionCountTotal += record.fileRegionCount;
                regionBytesTotal += record.fileRegionBytes;
                regionTransferredTotal += record.fileRegionTransferredBytes;
                validatedTotal += record.validatedMessages;
            }
            Arrays.sort(throughput);
            Arrays.sort(cpu);
            Arrays.sort(serverCpu);
            Arrays.sort(roundP99);
            long[] pooled = new long[Math.toIntExact(messagesTotal)];
            int at = 0;
            for (RoundRecord record : group) {
                System.arraycopy(record.latenciesNs, 0, pooled, at, record.latenciesNs.length);
                at += record.latenciesNs.length;
            }
            LatencyStatistics statistics = LatencyStatistics.of(pooled);
            RoundRecord first = group.get(0);
            String[] fields = {
                    first.path.wireName,
                    Integer.toString(first.bodyBytes),
                    Integer.toString(first.sourceFrameMax),
                    Integer.toString(first.frameMax),
                    Integer.toString(group.size()),
                    Long.toString(messagesTotal),
                    Integer.toString(first.windowMessages),
                    decimal(median(throughput), 3),
                    decimal(throughput[0], 3),
                    decimal(throughput[throughput.length - 1], 3),
                    decimal(median(cpu), 4),
                    decimal(cpu[0], 4),
                    decimal(cpu[cpu.length - 1], 4),
                    decimal(median(serverCpu), 4),
                    decimal(serverCpu[0], 4),
                    decimal(serverCpu[serverCpu.length - 1], 4),
                    decimal(statistics.meanMs(), 4),
                    decimal(statistics.p50Ms(), 4),
                    decimal(statistics.p95Ms(), 4),
                    decimal(statistics.p99Ms(), 4),
                    decimal(roundP99[0], 4),
                    decimal(roundP99[roundP99.length - 1], 4),
                    Integer.toString(first.bodyFramesPerMessage),
                    Long.toString(copyBytesTotal),
                    Long.toString(regionCountTotal),
                    Long.toString(regionBytesTotal),
                    Long.toString(regionTransferredTotal),
                    Long.toString(validatedTotal)
            };
            lines.add(String.join(",", fields));
        }
        return lines;
    }

    private static double median(double[] sorted) {
        int middle = sorted.length / 2;
        return sorted.length % 2 == 0 ? (sorted[middle - 1] + sorted[middle]) / 2.0 : sorted[middle];
    }

    private static String decimal(double value, int digits) {
        return String.format(Locale.ROOT, "%." + digits + "f", value);
    }

    static int windowMessages(int bodyBytes, int totalMessages) {
        if (bodyBytes < 1 || totalMessages < 1) {
            throw new IllegalArgumentException("bodyBytes and totalMessages must be positive");
        }
        long byBytes = WINDOW_TARGET_BYTES / bodyBytes;
        long wanted = Math.min(WINDOW_MAX_MESSAGES, Math.max(1L, byBytes));
        return (int) Math.min(totalMessages, wanted);
    }

    private static String metadata(String label, String runId, int rounds,
                                   List<PayloadCase> payloadCases, List<Integer> frameMaxes,
                                   Harness harness) {
        String gitCommit = gitOutput("rev-parse", "HEAD");
        String gitTrackedStatus = gitOutput("status", "--porcelain", "--untracked-files=no");
        String gitWorkingTreeStatus = gitOutput("status", "--porcelain", "--untracked-files=all");
        return String.join(System.lineSeparator(),
                "run_id=" + runId,
                "label=" + label,
                "timestamp=" + Instant.now(),
                "os.name=" + System.getProperty("os.name"),
                "os.version=" + System.getProperty("os.version"),
                "os.arch=" + System.getProperty("os.arch"),
                "java.version=" + System.getProperty("java.version"),
                "java.vendor=" + System.getProperty("java.vendor"),
                "availableProcessors=" + Runtime.getRuntime().availableProcessors(),
                "maxHeapBytes=" + Runtime.getRuntime().maxMemory(),
                "heap_quiescence=System.gc requested plus 25 ms pause before each warmup or measured trial, outside the timed window",
                "transport=" + harness.transportName,
                "rounds=" + rounds,
                "warmup_runs_per_path_and_configuration=" + WARMUP_RUNS_PER_CONFIGURATION_PATH,
                "payload_cases=" + payloadCases,
                "body_sizes=" + payloadCases.stream().map(PayloadCase::bodyBytes).toList(),
                "messages_per_configuration=" + payloadCases.stream().map(PayloadCase::messages).toList(),
                "frame_maxes=" + frameMaxes,
                "frame_overhead_bytes=" + AmqpConstants.FRAME_OVERHEAD,
                "source_frame_maxes=" + payloadCases.stream().map(PayloadCase::sourceFrameMax)
                        .distinct().toList(),
                "spool_layout=16-byte arbitrary prefix, then source HEADER and BODY wire frames at source_frame_max; body slices skip all embedded source wire headers and frame-end octets",
                "body_frames_per_message=ceil(body_bytes/(frame_max-8)); one content HEADER frame precedes BODY frames in both paths",
                "copy_path=real AmqpFrame plus AmqpFrameEncoder; per-frame fragment copy, AmqpFrame defensive payload copy and encoder output copy",
                "file_region_path=HEADER frame through AmqpFrameEncoder; rewritten 8-byte BODY frame headers and frame-end in small ByteBufs; BODY payload only via SharedFileRegion over one read-only FileChannel; supports split and cross-source-frame coalescing",
                "flush_policy=one flush after all frames of one message in both paths; production broker currently flushes each frame, so this deliberately isolates framing copy overhead",
                "flow_control=fixed in-flight message window; server sends one window then waits for a one-byte client permit after each validated window; window_messages=min(total_messages,max(1,min(256,floor(33554432/body_bytes))))",
                "latency=server before first write of a message to client complete byte validation of that message; streaming with the fixed in-flight window; nearest-rank pooled percentiles",
                "throughput=validated BODY bytes divided by elapsed_ns from first send start to final client completion; MiB=1048576 bytes",
                "process_cpu_scope=whole benchmark JVM: server and client event loops, allocation and GC/JIT; CPU delta ends after final client completion plus server write completion and FileRegion release/drain",
                "server_thread_cpu_scope=server event-loop thread CPU time delta over the same start-to-post-drain interval; excludes client and GC threads",
                "cpu_window_note=latency/throughput end at final client receipt while CPU includes trailing server write completion and reference release; cpu_cores_used uses the throughput elapsed as denominator",
                "cpu_clock_note=OS process and thread CPU clocks are tick-quantized (observed 15.625 ms on the Windows host); raw ns deltas are retained, every measured trial must have positive process and server-thread CPU deltas, and summary medians use multiple rounds",
                "claim_scope=net cost of complete benchmark paths, including path-specific framing work and the common client decode/validation; not an isolated memcpy coefficient and not a production-broker result",
                "process_cpu_available=" + (harness.processCpuAvailable ? "true" : "false"),
                "gitCommit=" + (gitCommit == null ? "unavailable" : gitCommit),
                "gitTrackedDirty=" + (gitTrackedStatus == null ? "unavailable" : !gitTrackedStatus.isEmpty()),
                "gitWorkingTreeDirty=" + (gitWorkingTreeStatus == null ? "unavailable"
                        : !gitWorkingTreeStatus.isEmpty()),
                "runtimeArtifactKind=" + runtimeArtifactKind(),
                "runtimeArtifactLocation=" + runtimeArtifactPath(),
                "runtimeArtifactSha256=" + runtimeArtifactSha256(),
                "benchmarkClassSha256=" + classSha256(SendPathBenchmark.class),
                "benchmarkClassSha256Scope=SendPathBenchmark.class only; full binding is gitCommit plus gitWorkingTreeDirty",
                "fileBackedMessageClassSha256=" + classSha256(FileBackedMessage.class),
                "sharedFileRegionClassSha256=" + classSha256(SharedFileRegion.class),
                "latencySamples=latency-samples.csv; one latency_ns row per validated message per measured round");
    }

    private static String gitOutput(String... arguments) {
        try {
            String[] command = new String[arguments.length + 1];
            command[0] = "git";
            System.arraycopy(arguments, 0, command, 1, arguments.length);
            Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
            // Drain stdout concurrently. Waiting for exit before reading deadlocks once
            // git status emits more than the OS pipe buffer (a dirty tree can easily do so).
            java.util.concurrent.FutureTask<byte[]> reader = new java.util.concurrent.FutureTask<>(
                    () -> process.getInputStream().readAllBytes());
            Thread readerThread = new Thread(reader, "t10-git-output-reader");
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

    private static String runtimeArtifactKind() {
        Path artifact = runtimeArtifactPath();
        if (artifact != null && Files.isRegularFile(artifact)) {
            return "jar";
        }
        if (artifact != null && Files.isDirectory(artifact)) {
            return "classes-directory";
        }
        return "unknown";
    }

    /**
     * The official runner launches the Spring Boot jar explicitly, so prefer that single
     * classpath entry when it contains the benchmark. Surefire/IDE directories use the
     * actual class CodeSource location instead.
     */
    private static Path runtimeArtifactPath() {
        String classpath = System.getProperty("java.class.path", "");
        String[] entries = classpath.isEmpty() ? new String[0]
                : classpath.split(java.util.regex.Pattern.quote(System.getProperty("path.separator")));
        if (entries.length == 1) {
            Path candidate = Path.of(entries[0]).toAbsolutePath().normalize();
            if (Files.isRegularFile(candidate) && candidate.getFileName().toString().endsWith(".jar")) {
                try (JarFile jar = new JarFile(candidate.toFile())) {
                    if (jar.getEntry("BOOT-INF/classes/com/project/mq/benchmark/SendPathBenchmark.class") != null) {
                        return candidate;
                    }
                } catch (IOException ignored) {
                    // Fall back to the CodeSource location of the loaded class.
                }
            }
        }
        try {
            return Path.of(SendPathBenchmark.class.getProtectionDomain()
                    .getCodeSource().getLocation().toURI());
        } catch (Exception unavailable) {
            return null;
        }
    }

    /**
     * Hashes the jar actually launched from, or the complete compiled class tree when
     * tests call the benchmark directly. This closes the nested-class gap of hashing only
     * the outer class resource.
     */
    private static String runtimeArtifactSha256() {
        try {
            Path artifact = runtimeArtifactPath();
            if (artifact == null) {
                return "unavailable";
            }
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            if (Files.isRegularFile(artifact)) {
                try (InputStream input = Files.newInputStream(artifact)) {
                    byte[] buffer = new byte[64 * 1024];
                    for (int read; (read = input.read(buffer)) >= 0; ) {
                        digest.update(buffer, 0, read);
                    }
                }
                return HexFormat.of().formatHex(digest.digest());
            }
            if (Files.isDirectory(artifact)) {
                try (Stream<Path> paths = Files.walk(artifact)) {
                    for (Path file : paths.filter(Files::isRegularFile)
                            .filter(path -> path.toString().endsWith(".class"))
                            .sorted().toList()) {
                        digest.update(artifact.relativize(file).toString()
                                .replace('\\', '/').getBytes(StandardCharsets.UTF_8));
                        digest.update((byte) 0);
                        digest.update(Files.readAllBytes(file));
                    }
                }
                return HexFormat.of().formatHex(digest.digest());
            }
        } catch (Exception unavailable) {
            // Reported explicitly below rather than using a valid-looking stale hash.
        }
        return "unavailable";
    }

    private static String classSha256(Class<?> type) {
        try (InputStream input = type.getResourceAsStream(type.getSimpleName() + ".class")) {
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

    enum SendPath {
        COPY("copy"),
        FILE_REGION("file-region");

        private final String wireName;

        SendPath(String wireName) {
            this.wireName = wireName;
        }
    }

    record PayloadCase(int bodyBytes, int messages, int sourceFrameMax) {
        PayloadCase {
            if (bodyBytes < 1) {
                throw new IllegalArgumentException("bodyBytes must be positive: " + bodyBytes);
            }
            if (messages < 1) {
                throw new IllegalArgumentException("messages must be positive: " + messages);
            }
            if (sourceFrameMax < AmqpConstants.FRAME_MIN_SIZE) {
                throw new IllegalArgumentException("sourceFrameMax must be at least "
                        + AmqpConstants.FRAME_MIN_SIZE + ", got " + sourceFrameMax);
            }
        }
    }

    private record GroupKey(SendPath path, int bodyBytes, int sourceFrameMax, int frameMax) {
    }

    private static final class RoundRecord {
        private final SendPath path;
        private final int bodyBytes;
        private final int sourceFrameMax;
        private final int frameMax;
        private final int round;
        private final int messages;
        private final int windowMessages;
        private final int bodyFramesPerMessage;
        private final long elapsedNs;
        private final double throughputMibS;
        private final double throughputMsgS;
        private final LatencyStatistics statistics;
        private final long processCpuNs;
        private final double processCpuMsPerMib;
        private final long serverThreadCpuNs;
        private final double serverThreadCpuMsPerMib;
        private final double cpuCoresUsed;
        private final long copyBodyBytes;
        private final long fileRegionCount;
        private final long fileRegionBytes;
        private final long fileRegionTransferredBytes;
        private final int validatedMessages;
        private final long[] latenciesNs;

        private RoundRecord(SendPath path, FileBackedMessage message, int frameMax, int round,
                            int messages, int bodyFramesPerMessage, TrialOutcome outcome) {
            this.path = path;
            this.bodyBytes = message.bodyBytes();
            this.sourceFrameMax = message.sourceFrameMax();
            this.frameMax = frameMax;
            this.round = round;
            this.messages = messages;
            this.windowMessages = windowMessages(bodyBytes, messages);
            this.bodyFramesPerMessage = bodyFramesPerMessage;
            this.elapsedNs = outcome.elapsedNs;
            long totalBodyBytes = (long) bodyBytes * messages;
            this.throughputMibS = totalBodyBytes * 1_000_000_000.0 / elapsedNs / (1024.0 * 1024.0);
            this.throughputMsgS = messages * 1_000_000_000.0 / elapsedNs;
            this.latenciesNs = outcome.latenciesNs;
            this.statistics = LatencyStatistics.of(outcome.latenciesNs);
            this.processCpuNs = outcome.processCpuNs;
            this.serverThreadCpuNs = outcome.serverThreadCpuNs;
            double bodyMiB = totalBodyBytes / (1024.0 * 1024.0);
            this.processCpuMsPerMib = processCpuNs / 1_000_000.0 / bodyMiB;
            this.serverThreadCpuMsPerMib = serverThreadCpuNs / 1_000_000.0 / bodyMiB;
            this.cpuCoresUsed = processCpuNs / (double) elapsedNs;
            this.copyBodyBytes = path == SendPath.COPY ? totalBodyBytes : 0L;
            this.fileRegionCount = outcome.fileRegionCount;
            this.fileRegionBytes = outcome.fileRegionBytes;
            this.fileRegionTransferredBytes = outcome.fileRegionTransferredBytes;
            this.validatedMessages = outcome.validatedMessages;
        }

        private String rawRow() {
            String[] fields = {
                    path.wireName,
                    Integer.toString(bodyBytes),
                    Integer.toString(sourceFrameMax),
                    Integer.toString(frameMax),
                    Integer.toString(round),
                    Integer.toString(messages),
                    Integer.toString(windowMessages),
                    Integer.toString(bodyFramesPerMessage),
                    Long.toString(elapsedNs),
                    decimal(throughputMibS, 3),
                    decimal(throughputMsgS, 1),
                    decimal(statistics.meanMs(), 4),
                    decimal(statistics.p50Ms(), 4),
                    decimal(statistics.p95Ms(), 4),
                    decimal(statistics.p99Ms(), 4),
                    decimal(statistics.maxMs(), 4),
                    Long.toString(processCpuNs),
                    decimal(processCpuMsPerMib, 4),
                    Long.toString(serverThreadCpuNs),
                    decimal(serverThreadCpuMsPerMib, 4),
                    decimal(cpuCoresUsed, 4),
                    Long.toString(copyBodyBytes),
                    Long.toString(fileRegionCount),
                    Long.toString(fileRegionBytes),
                    Long.toString(fileRegionTransferredBytes),
                    Integer.toString(validatedMessages)
            };
            return String.join(",", fields);
        }
    }

    private record TrialOutcome(long elapsedNs, long processCpuNs, long serverThreadCpuNs,
                                long[] latenciesNs, int validatedMessages, long fileRegionCount,
                                long fileRegionBytes, long fileRegionTransferredBytes) {
    }

    private static final class Harness implements AutoCloseable {
        private static final ThreadMXBean THREADS = ManagementFactory.getThreadMXBean();

        private final boolean epoll;
        private final String transportName;
        private final EventLoopGroup serverGroup;
        private final EventLoopGroup clientGroup;
        private final Class<? extends ServerChannel> serverChannelClass;
        private final Class<? extends SocketChannel> clientChannelClass;
        private final boolean processCpuAvailable;

        private Harness() {
            // Netty's epoll channel only uses sendfile for DefaultFileRegion; a custom
            // FileRegion goes through transferToArbitraryChannel (user-space copy), which
            // would make the T10 file-region comparison platform-dependent. Default to NIO
            // where transferTo can use the socket's direct path; epoll remains opt-in.
            epoll = Epoll.isAvailable() && Boolean.getBoolean("mq.benchmark.epoll");
            transportName = epoll ? "epoll" : "nio";
            IoHandlerFactory ioHandler = epoll ? EpollIoHandler.newFactory() : NioIoHandler.newFactory();
            serverGroup = new MultiThreadIoEventLoopGroup(1,
                    new DefaultThreadFactory("t10-server"), ioHandler);
            clientGroup = new MultiThreadIoEventLoopGroup(1,
                    new DefaultThreadFactory("t10-client"), ioHandler);
            serverChannelClass = epoll ? EpollServerSocketChannel.class : NioServerSocketChannel.class;
            clientChannelClass = epoll ? EpollSocketChannel.class : NioSocketChannel.class;
            processCpuAvailable = processCpuNanos() >= 0;
            if (!processCpuAvailable) {
                throw new IllegalStateException("process CPU time is unavailable on this JVM");
            }
            if (!THREADS.isThreadCpuTimeSupported() || !THREADS.isThreadCpuTimeEnabled()) {
                throw new IllegalStateException("per-thread CPU time is unavailable on this JVM");
            }
        }

        private RoundRecord runTrial(SendPath path, FileBackedMessage message, int frameMax,
                                     int messages, int round) throws Exception {
            // Garbage from the previous path/trial must not be charged to this timed window.
            // This is deliberately outside all measurements and is not a GC guarantee.
            System.gc();
            Thread.sleep(25);
            List<FileBackedMessage.BodyFramePlan> plans = message.planBodyFrames(frameMax);
            int bodyFrames = plans.size();
            int windowMessages = windowMessages(message.bodyBytes(), messages);
            RegionStats regionStats = new RegionStats();
            AtomicLongArray sendStartedNanos = new AtomicLongArray(messages);
            Receiver receiver = new Receiver(message.headerPayload(), message.body(), messages,
                    windowMessages, sendStartedNanos);
            Sender sender = new Sender(path, message, frameMax, messages, plans, regionStats,
                    windowMessages, sendStartedNanos);
            receiver.attachSender(sender);

            Channel listening = null;
            Channel serverChild = null;
            Channel client = null;
            java.nio.channels.FileChannel source = null;
            try {
                source = path == SendPath.FILE_REGION
                        ? java.nio.channels.FileChannel.open(message.file(), StandardOpenOption.READ)
                        : null;
                Sender configuredSender = sender.withSource(source);
                ServerBootstrap serverBootstrap = new ServerBootstrap()
                        .group(serverGroup)
                        .channel(serverChannelClass)
                        .childOption(ChannelOption.TCP_NODELAY, true)
                        .childHandler(new ChannelInitializer<SocketChannel>() {
                            @Override
                            protected void initChannel(SocketChannel channel) {
                                channel.pipeline()
                                        .addLast("frameEncoder", new AmqpFrameEncoder(frameMax))
                                        .addLast("sender", configuredSender);
                            }
                        });
                listening = serverBootstrap.bind(new InetSocketAddress("127.0.0.1", 0))
                        .sync().channel();
                int port = ((InetSocketAddress) listening.localAddress()).getPort();
                Bootstrap clientBootstrap = new Bootstrap()
                        .group(clientGroup)
                        .channel(clientChannelClass)
                        .option(ChannelOption.TCP_NODELAY, true)
                        .handler(new ChannelInitializer<SocketChannel>() {
                            @Override
                            protected void initChannel(SocketChannel channel) {
                                channel.pipeline()
                                        .addLast("frameDecoder", new AmqpFrameDecoder(frameMax))
                                        .addLast("receiver", receiver);
                            }
                        });
                client = clientBootstrap.connect(new InetSocketAddress("127.0.0.1", port))
                        .sync().channel();
                if (!configuredSender.ready.await(10, TimeUnit.SECONDS)) {
                    throw new AssertionError("server child channel did not become active");
                }
                serverChild = configuredSender.context.channel();
                configuredSender.begin();

                if (!receiver.done.await(TRIAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    throw new AssertionError("trial timed out path=" + path + " body="
                            + message.bodyBytes() + " frameMax=" + frameMax
                            + " senderFailure=" + configuredSender.failure.get()
                            + " receiverFailure=" + receiver.failure);
                }
                if (receiver.failure != null) {
                    throw new AssertionError("client validation failed path=" + path + " body="
                            + message.bodyBytes() + " frameMax=" + frameMax, receiver.failure);
                }
                if (!configuredSender.writesDone.await(30, TimeUnit.SECONDS)) {
                    throw new AssertionError("server writes did not complete path=" + path);
                }
                if (configuredSender.failure.get() != null) {
                    throw new AssertionError("server write failed path=" + path
                            + " body=" + message.bodyBytes() + " frameMax=" + frameMax,
                            configuredSender.failure.get());
                }
                if (receiver.validatedMessages != messages) {
                    throw new AssertionError("validated " + receiver.validatedMessages
                            + " messages, expected " + messages);
                }
                awaitRegionRelease(regionStats, 2_000);
                if (regionStats.live.get() != 0) {
                    throw new AssertionError(path + " left " + regionStats.live.get()
                            + " FileRegion references unreleased");
                }
                long elapsed = receiver.endNanos - configuredSender.startNanos;
                if (elapsed <= 0) {
                    throw new AssertionError("nonpositive elapsed time: " + elapsed);
                }
                // Capture CPU after the final writes and region releases have drained so
                // both paths pay for their own trailing work (the file-region path also
                // releases reference-counted regions). Latency still ends at client receipt.
                long processCpu = processCpuNanos() - configuredSender.processCpuStartNs;
                long serverCpu = configuredSender.threadCpuTimeNanos()
                        - configuredSender.serverThreadCpuStartNs;
                if (processCpu < 0 || serverCpu < 0) {
                    throw new AssertionError("negative CPU clock delta: process=" + processCpu
                            + " server=" + serverCpu);
                }
                if (round > 0 && (processCpu == 0 || serverCpu == 0)) {
                    throw new AssertionError("measured trial has a zero CPU delta (clock-resolution "
                            + "or instrumentation failure): process=" + processCpu
                            + " server=" + serverCpu + "; path=" + path + " body="
                            + message.bodyBytes() + " frameMax=" + frameMax);
                }
                long expectedBody = (long) message.bodyBytes() * messages;
                if (path == SendPath.COPY && (regionStats.created.get() != 0
                        || regionStats.bytesCreated.get() != 0)) {
                    throw new AssertionError("copy path created file regions");
                }
                if (path == SendPath.FILE_REGION && (regionStats.bytesCreated.get() != expectedBody
                        || regionStats.transferred.sum() != expectedBody)) {
                    throw new AssertionError("file-region paths covered " + regionStats.bytesCreated.get()
                            + "/" + regionStats.transferred.sum() + " bytes, expected " + expectedBody);
                }
                return new RoundRecord(path, message, frameMax, round, messages, bodyFrames,
                        new TrialOutcome(elapsed, processCpu, serverCpu, receiver.latenciesNs.clone(),
                                receiver.validatedMessages, regionStats.created.get(),
                                regionStats.bytesCreated.get(), regionStats.transferred.sum()));
            } finally {
                if (client != null) {
                    client.close().syncUninterruptibly();
                }
                if (serverChild != null) {
                    serverChild.close().syncUninterruptibly();
                }
                if (listening != null) {
                    listening.close().syncUninterruptibly();
                }
                if (source != null) {
                    source.close();
                }
            }
        }

        private static void awaitRegionRelease(RegionStats stats, long timeoutMillis)
                throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
            while (stats.live.get() != 0 && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
        }

        @Override
        public void close() {
            serverGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
            clientGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
        }

        static {
            if (THREADS.isThreadCpuTimeSupported() && !THREADS.isThreadCpuTimeEnabled()) {
                THREADS.setThreadCpuTimeEnabled(true);
            }
        }
    }

    private static long processCpuNanos() {
        java.lang.management.OperatingSystemMXBean bean = ManagementFactory.getOperatingSystemMXBean();
        if (bean instanceof com.sun.management.OperatingSystemMXBean extended) {
            return extended.getProcessCpuTime();
        }
        return -1L;
    }

    private static final class RegionStats {
        private final AtomicInteger created = new AtomicInteger();
        private final AtomicLong bytesCreated = new AtomicLong();
        private final AtomicInteger live = new AtomicInteger();
        private final LongAdder transferred = new LongAdder();

        private SharedFileRegion create(java.nio.channels.FileChannel file, long position, long length) {
            created.incrementAndGet();
            bytesCreated.addAndGet(length);
            live.incrementAndGet();
            return new SharedFileRegion(file, position, length,
                    transferred::add, live::decrementAndGet);
        }
    }

    private static final class Sender extends ChannelInboundHandlerAdapter {
        private final SendPath path;
        private final FileBackedMessage message;
        private final int frameMax;
        private final int totalMessages;
        private final int windowMessages;
        private final List<FileBackedMessage.BodyFramePlan> plans;
        private final RegionStats regionStats;
        private final AtomicLongArray sendStartedNanos;
        private final CountDownLatch ready = new CountDownLatch(1);
        private final CountDownLatch writesDone = new CountDownLatch(1);
        private final AtomicReference<Throwable> failure = new AtomicReference<>();

        private volatile ChannelHandlerContext context;
        private java.nio.channels.FileChannel source;
        private boolean started;
        private boolean pumping;
        private boolean completionAttached;
        private int sent;
        private long allowedThrough;
        private volatile long startNanos;
        private volatile long processCpuStartNs;
        private volatile long serverThreadCpuStartNs;
        private volatile long serverThreadId;
        private volatile Thread serverThread;

        private Sender(SendPath path, FileBackedMessage message, int frameMax, int totalMessages,
                       List<FileBackedMessage.BodyFramePlan> plans, RegionStats regionStats,
                       int windowMessages, AtomicLongArray sendStartedNanos) {
            this.path = path;
            this.message = message;
            this.frameMax = frameMax;
            this.totalMessages = totalMessages;
            this.windowMessages = windowMessages;
            this.plans = plans;
            this.regionStats = regionStats;
            this.sendStartedNanos = sendStartedNanos;
            this.allowedThrough = Math.min(totalMessages, windowMessages);
        }

        private Sender withSource(java.nio.channels.FileChannel source) {
            this.source = source;
            return this;
        }

        @Override
        public void channelActive(ChannelHandlerContext context) {
            this.context = context;
            ready.countDown();
            context.fireChannelActive();
        }

        @Override
        public void channelRead(ChannelHandlerContext context, Object message) {
            if (message instanceof ByteBuf permits) {
                try {
                    int count = permits.readableBytes();
                    if (count > 0) {
                        allowedThrough = Math.min(totalMessages,
                                allowedThrough + (long) count * windowMessages);
                        pump();
                    }
                } finally {
                    permits.release();
                }
            } else {
                context.fireChannelRead(message);
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) {
            if (!completionAttached && failure.get() == null) {
                failure.compareAndSet(null, new IllegalStateException(
                        "server channel became inactive before all writes completed"));
                writesDone.countDown();
            }
            context.fireChannelInactive();
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            fail(context, cause);
        }

        private void begin() {
            ChannelHandlerContext current = context;
            if (current == null) {
                throw new IllegalStateException("server channel is not active");
            }
            current.executor().execute(this::start);
        }

        private void start() {
            if (started) {
                return;
            }
            started = true;
            serverThread = Thread.currentThread();
            serverThreadId = serverThread.threadId();
            startNanos = System.nanoTime();
            processCpuStartNs = processCpuNanos();
            serverThreadCpuStartNs = Harness.THREADS.getCurrentThreadCpuTime();
            pump();
        }

        private void pump() {
            if (!started || pumping || failure.get() != null) {
                return;
            }
            pumping = true;
            try {
                Channel channel = context.channel();
                ChannelFuture lastFuture = null;
                while (sent < allowedThrough) {
                    int index = sent;
                    sendStartedNanos.set(index, System.nanoTime());
                    lastFuture = sendMessage();
                    channel.flush();
                    sent = index + 1;
                }
                if (sent == totalMessages && !completionAttached) {
                    completionAttached = true;
                    if (lastFuture == null) {
                        throw new IllegalStateException("no message write was performed");
                    }
                    lastFuture.addListener(future -> {
                        if (!future.isSuccess()) {
                            failure.compareAndSet(null, future.cause());
                        }
                        writesDone.countDown();
                    });
                }
            } catch (Throwable failed) {
                failure.compareAndSet(null, failed);
                writesDone.countDown();
                ChannelHandlerContext current = context;
                if (current != null) {
                    current.close();
                }
            } finally {
                pumping = false;
            }
        }

        private ChannelFuture sendMessage() {
            if (path == SendPath.COPY) {
                return writeCopy();
            }
            return writeFileRegion();
        }

        private ChannelFuture writeCopy() {
            ChannelFuture last = context.write(
                    new AmqpFrame(AmqpFrameType.HEADER, FRAME_CHANNEL, message.headerPayload()));
            int maxPayload = frameMax - AmqpConstants.FRAME_OVERHEAD;
            byte[] body = message.body();
            int offset = 0;
            while (offset < body.length) {
                int length = Math.min(maxPayload, body.length - offset);
                byte[] fragment = Arrays.copyOfRange(body, offset, offset + length);
                last = context.write(new AmqpFrame(AmqpFrameType.BODY, FRAME_CHANNEL, fragment));
                offset += length;
            }
            return last;
        }

        private ChannelFuture writeFileRegion() {
            ChannelFuture last = context.write(
                    new AmqpFrame(AmqpFrameType.HEADER, FRAME_CHANNEL, message.headerPayload()));
            for (int i = 0; i < plans.size(); i++) {
                FileBackedMessage.BodyFramePlan plan = plans.get(i);
                ByteBuf prefix = context.alloc().buffer(i == 0 ? 8 : 9);
                if (i > 0) {
                    prefix.writeByte(AmqpConstants.FRAME_END);
                }
                prefix.writeByte(AmqpConstants.FRAME_BODY);
                prefix.writeShort(FRAME_CHANNEL);
                prefix.writeInt(plan.payloadLength());
                last = context.write(prefix);
                for (FileBackedMessage.PayloadSlice slice : plan.slices()) {
                    last = context.write(regionStats.create(source, slice.position(), slice.length()));
                }
                if (i == plans.size() - 1) {
                    ByteBuf end = context.alloc().buffer(1);
                    end.writeByte(AmqpConstants.FRAME_END);
                    last = context.write(end);
                }
            }
            return last;
        }

        private void fail(ChannelHandlerContext context, Throwable cause) {
            failure.compareAndSet(null, cause);
            writesDone.countDown();
            context.close();
        }

        private long threadCpuTimeNanos() {
            return Harness.THREADS.getThreadCpuTime(serverThreadId);
        }
    }

    private static final class Receiver extends SimpleChannelInboundHandler<AmqpFrame> {
        private final byte[] expectedHeader;
        private final byte[] expectedBody;
        private final int totalMessages;
        private final int windowMessages;
        private final AtomicLongArray sendStartedNanos;
        private final CountDownLatch done = new CountDownLatch(1);
        private final long[] latenciesNs;
        private volatile Throwable failure;
        private volatile long endNanos;
        private volatile long processCpuEndNs;
        private volatile long serverThreadCpuEndNs;
        private volatile int validatedMessages;
        private volatile Sender sender;
        private int messageIndex;
        private int bodyReceived;
        private boolean inMessage;

        private Receiver(byte[] expectedHeader, byte[] expectedBody, int totalMessages,
                         int windowMessages, AtomicLongArray sendStartedNanos) {
            this.expectedHeader = expectedHeader;
            this.expectedBody = expectedBody;
            this.totalMessages = totalMessages;
            this.windowMessages = windowMessages;
            this.sendStartedNanos = sendStartedNanos;
            this.latenciesNs = new long[totalMessages];
        }

        private void attachSender(Sender sender) {
            this.sender = sender;
        }

        @Override
        protected void channelRead0(ChannelHandlerContext context, AmqpFrame frame) {
            if (failure != null) {
                return;
            }
            try {
                if (frame.channel() != FRAME_CHANNEL) {
                    throw new AssertionError("unexpected channel " + frame.channel());
                }
                if (frame.type() == AmqpFrameType.HEADER) {
                    if (inMessage) {
                        throw new AssertionError("HEADER arrived before the previous message completed");
                    }
                    if (!Arrays.equals(expectedHeader, frame.payload())) {
                        throw new AssertionError("content HEADER payload differs");
                    }
                    AmqpContentHeader header = AmqpContentHeader.decode(frame);
                    if (header.bodySize() != expectedBody.length) {
                        throw new AssertionError("HEADER body-size " + header.bodySize()
                                + " differs from expected " + expectedBody.length);
                    }
                    inMessage = true;
                    bodyReceived = 0;
                    if (expectedBody.length == 0) {
                        completedMessage(context);
                    }
                } else if (frame.type() == AmqpFrameType.BODY) {
                    if (!inMessage) {
                        throw new AssertionError("BODY arrived without its HEADER");
                    }
                    byte[] payload = frame.payload();
                    if (payload.length == 0) {
                        throw new AssertionError("benchmark sender emitted an empty BODY frame");
                    }
                    if (payload.length > expectedBody.length - bodyReceived) {
                        throw new AssertionError("BODY exceeded content body-size");
                    }
                    if (!Arrays.equals(payload, 0, payload.length, expectedBody,
                            bodyReceived, bodyReceived + payload.length)) {
                        throw new AssertionError("BODY bytes differ at logical offset " + bodyReceived);
                    }
                    bodyReceived += payload.length;
                    if (bodyReceived == expectedBody.length) {
                        completedMessage(context);
                    }
                } else {
                    throw new AssertionError("unexpected frame type " + frame.type());
                }
            } catch (Throwable failed) {
                fail(context, failed);
            }
        }

        private void completedMessage(ChannelHandlerContext context) {
            long now = System.nanoTime();
            long sentAt = sendStartedNanos.get(messageIndex);
            if (sentAt == 0L) {
                throw new AssertionError("client completed a message before its send timestamp was published");
            }
            latenciesNs[messageIndex] = now - sentAt;
            validatedMessages = messageIndex + 1;
            messageIndex++;
            bodyReceived = 0;
            inMessage = false;
            if (messageIndex < totalMessages && messageIndex % windowMessages == 0) {
                ByteBuf permit = context.alloc().buffer(1);
                permit.writeByte(1);
                context.writeAndFlush(permit);
            }
            if (messageIndex == totalMessages) {
                endNanos = now;
                processCpuEndNs = processCpuNanos();
                serverThreadCpuEndNs = sender.threadCpuTimeNanos();
                done.countDown();
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            fail(context, cause);
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) {
            if (messageIndex < totalMessages && failure == null) {
                fail(context, new IOException("client channel closed before all messages completed"));
            }
            context.fireChannelInactive();
        }

        private void fail(ChannelHandlerContext context, Throwable cause) {
            failure = failure == null ? cause : failure;
            done.countDown();
            context.close();
        }
    }

    private static final class Options {
        private Path outputDirectory = Path.of("t10-send-path-output");
        private Path dataDirectory = Path.of(System.getProperty("java.io.tmpdir"), "t10-send-path-data");
        private String label = System.getProperty("os.name", "unknown");
        private String runId;
        private int rounds = DEFAULT_ROUNDS;
        private boolean help;
        private boolean allowDirty;

        private static Options parse(String[] args) {
            Options options = new Options();
            for (int i = 0; i < args.length; i++) {
                String argument = args[i];
                switch (argument) {
                    case "--output" -> options.outputDirectory = Path.of(value(args, ++i, argument));
                    case "--data" -> options.dataDirectory = Path.of(value(args, ++i, argument));
                    case "--label" -> options.label = value(args, ++i, argument);
                    case "--run-id" -> options.runId = value(args, ++i, argument);
                    case "--rounds" -> options.rounds = Integer.parseInt(value(args, ++i, argument));
                    case "--allow-dirty" -> options.allowDirty = true;
                    case "--help", "-h" -> options.help = true;
                    default -> throw new IllegalArgumentException("unknown option: " + argument);
                }
            }
            return options;
        }

        private static String value(String[] args, int index, String argument) {
            if (index >= args.length) {
                throw new IllegalArgumentException("missing value for " + argument);
            }
            return args[index];
        }
    }
}
