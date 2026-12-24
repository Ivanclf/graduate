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
import io.netty.channel.WriteBufferWaterMark;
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
import java.nio.file.Files;
import java.nio.file.Path;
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

    static final int DEFAULT_ROUNDS = 5;
    static final int WARMUP_RUNS_PER_CONFIGURATION_PATH = 1;
    static final int SOURCE_FRAME_MAX = 65_536;
    static final int FRAME_CHANNEL = 1;
    static final int WRITE_BUFFER_LOW = 4 * 1024 * 1024;
    static final int WRITE_BUFFER_HIGH = 8 * 1024 * 1024;
    static final long TRIAL_TIMEOUT_SECONDS = 120;

    static final List<PayloadCase> DEFAULT_PAYLOAD_CASES = List.of(
            new PayloadCase(1_024, 16_384, SOURCE_FRAME_MAX),
            new PayloadCase(65_536, 2_048, SOURCE_FRAME_MAX),
            new PayloadCase(1_048_576, 128, SOURCE_FRAME_MAX),
            new PayloadCase(4_194_304, 32, SOURCE_FRAME_MAX));
    static final List<Integer> DEFAULT_FRAME_MAXES = List.of(8_192, 65_536, 131_072);

    private static final String RAW_HEADER = "path,body_bytes,frame_max,round,messages,"
            + "body_frames_per_message,elapsed_ns,throughput_mib_s,throughput_msg_s,mean_ms,p50_ms,"
            + "p95_ms,p99_ms,max_ms,process_cpu_ns,process_cpu_ms_per_mib,server_thread_cpu_ns,"
            + "server_thread_cpu_ms_per_mib,cpu_cores_used,copy_body_bytes,file_region_count,"
            + "file_region_bytes,file_region_transferred_bytes,validated_messages";
    private static final String SUMMARY_HEADER = "path,body_bytes,frame_max,rounds,messages_total,"
            + "throughput_mib_s_median,throughput_mib_s_min,throughput_mib_s_max,"
            + "process_cpu_ms_per_mib_median,process_cpu_ms_per_mib_min,process_cpu_ms_per_mib_max,"
            + "server_thread_cpu_ms_per_mib_median,server_thread_cpu_ms_per_mib_min,"
            + "server_thread_cpu_ms_per_mib_max,mean_ms_pooled,p50_ms_pooled,p95_ms_pooled,"
            + "p99_ms_pooled,round_p99_ms_min,round_p99_ms_max,body_frames_per_message,"
            + "copy_body_bytes_total,file_region_count_total,file_region_bytes_total,"
            + "file_region_transferred_bytes_total,validated_messages_total";
    private static final String SAMPLE_HEADER = "path,body_bytes,frame_max,round,message_index,latency_ns";

    private SendPathBenchmark() {
    }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        if (options.help) {
            System.out.println("Usage: SendPathBenchmark --output DIR --data DIR --label LABEL "
                    + "--run-id ID [--rounds N]");
            System.out.println("Default payload cases (bodyBytes x messages, sourceFrameMax="
                    + SOURCE_FRAME_MAX + "): " + DEFAULT_PAYLOAD_CASES);
            System.out.println("Default frame-max values: " + DEFAULT_FRAME_MAXES);
            return;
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
        boolean rootExisted = Files.exists(dataDirectory);
        Files.createDirectories(dataDirectory);
        String prefix = "t10-" + label.replaceAll("[^A-Za-z0-9_-]", "_") + "-";
        Path session = Files.createTempDirectory(dataDirectory, prefix);
        List<RoundRecord> records = new ArrayList<>();
        try (Harness harness = new Harness()) {
            try (BufferedWriter samples = Files.newBufferedWriter(
                    outputDirectory.resolve("latency-samples.csv"), StandardCharsets.UTF_8,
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
                                        "ROUND path=%s bodyBytes=%d frameMax=%d round=%d messages=%d "
                                                + "throughputMiB/s=%.2f p99Ms=%.4f cpuMs/MiB=%.3f%n",
                                        record.path.wireName, record.bodyBytes, record.frameMax,
                                        record.round, record.messages, record.throughputMibS,
                                        record.statistics.p99Ms(), record.processCpuMsPerMib);
                            }
                        }
                        configurationOrdinal++;
                    }
                }
            }

            List<String> rawLines = new ArrayList<>();
            rawLines.add(RAW_HEADER);
            for (RoundRecord record : records) {
                rawLines.add(record.rawRow());
            }
            Files.write(outputDirectory.resolve("raw-rounds.csv"), rawLines, StandardCharsets.UTF_8);
            Files.write(outputDirectory.resolve("summary.csv"), summaryRows(records), StandardCharsets.UTF_8);
            Files.writeString(outputDirectory.resolve("metadata.txt"),
                    metadata(label, runId, rounds, payloadCases, frameMaxes, harness), StandardCharsets.UTF_8);
            String summary = "run_id=" + runId + System.lineSeparator()
                    + "label=" + label + System.lineSeparator()
                    + "rounds=" + rounds + System.lineSeparator()
                    + "all_configurations_completed=true" + System.lineSeparator()
                    + "measured_round_rows=" + records.size() + System.lineSeparator();
            Files.writeString(outputDirectory.resolve("summary.txt"), summary, StandardCharsets.UTF_8);
            System.out.println("T10_COMPLETE " + summary.replace(System.lineSeparator(), " "));
            System.out.print(Files.readString(outputDirectory.resolve("summary.csv"), StandardCharsets.UTF_8));
        } finally {
            deleteRecursively(session);
            if (!rootExisted) {
                Files.deleteIfExists(dataDirectory);
            }
        }
    }

    private static void writeSamples(BufferedWriter writer, RoundRecord record) throws IOException {
        StringBuilder batch = new StringBuilder(64 * 1024);
        for (int i = 0; i < record.latenciesNs.length; i++) {
            batch.append(record.path.wireName).append(',')
                    .append(record.bodyBytes).append(',')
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

    private static List<String> summaryRows(List<RoundRecord> records) {
        Map<GroupKey, List<RoundRecord>> groups = new LinkedHashMap<>();
        for (RoundRecord record : records) {
            groups.computeIfAbsent(new GroupKey(record.path, record.bodyBytes, record.frameMax),
                    ignored -> new ArrayList<>()).add(record);
        }
        List<String> lines = new ArrayList<>();
        lines.add(SUMMARY_HEADER);
        for (Map.Entry<GroupKey, List<RoundRecord>> entry : groups.entrySet()) {
            List<RoundRecord> group = entry.getValue();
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
                    Integer.toString(first.frameMax),
                    Integer.toString(group.size()),
                    Long.toString(messagesTotal),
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
                "transport=" + harness.transportName,
                "rounds=" + rounds,
                "warmup_runs_per_path_and_configuration=" + WARMUP_RUNS_PER_CONFIGURATION_PATH,
                "payload_cases=" + payloadCases,
                "body_sizes=" + payloadCases.stream().map(PayloadCase::bodyBytes).toList(),
                "messages_per_configuration=" + payloadCases.stream().map(PayloadCase::messages).toList(),
                "frame_maxes=" + frameMaxes,
                "frame_overhead_bytes=" + AmqpConstants.FRAME_OVERHEAD,
                "source_frame_max=" + SOURCE_FRAME_MAX,
                "write_buffer_watermark_low_bytes=" + WRITE_BUFFER_LOW,
                "write_buffer_watermark_high_bytes=" + WRITE_BUFFER_HIGH,
                "spool_layout=16-byte arbitrary prefix, then source HEADER and BODY wire frames at source_frame_max; body slices skip all embedded source wire headers and frame-end octets",
                "body_frames_per_message=ceil(body_bytes/(frame_max-8)); one content HEADER frame precedes BODY frames in both paths",
                "copy_path=real AmqpFrame plus AmqpFrameEncoder; per-frame fragment copy, AmqpFrame defensive payload copy and encoder output copy",
                "file_region_path=HEADER frame through AmqpFrameEncoder; rewritten 8-byte BODY frame headers and frame-end in small ByteBufs; BODY payload only via SharedFileRegion over one read-only FileChannel; supports split and cross-source-frame coalescing",
                "flush_policy=one flush after all frames of one message in both paths; production broker currently flushes each frame, so this deliberately isolates framing copy overhead",
                "backpressure=server sends while Netty channel.isWritable(); one message may cross high watermark; resumes on channelWritabilityChanged",
                "latency=server before first write of a message to client complete byte validation of that message; streaming, bounded Netty outbound buffer, nearest-rank pooled percentiles",
                "throughput=validated BODY bytes divided by elapsed_ns from first send start to final client completion; MiB=1048576 bytes",
                "process_cpu_scope=whole benchmark JVM: server and client event loops, allocation and GC/JIT during the timed window; process CPU time delta",
                "server_thread_cpu_scope=server event-loop thread CPU time delta over the timed window; excludes client and GC threads",
                "process_cpu_available=" + (harness.processCpuAvailable ? "true" : "false"),
                "gitCommit=" + (gitCommit == null ? "unavailable" : gitCommit),
                "gitTrackedDirty=" + (gitTrackedStatus == null ? "unavailable" : !gitTrackedStatus.isEmpty()),
                "gitWorkingTreeDirty=" + (gitWorkingTreeStatus == null ? "unavailable"
                        : !gitWorkingTreeStatus.isEmpty()),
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
            if (!process.waitFor(5, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                process.waitFor(1, TimeUnit.SECONDS);
                return null;
            }
            byte[] output = process.getInputStream().readAllBytes();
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

    private record GroupKey(SendPath path, int bodyBytes, int frameMax) {
    }

    private static final class RoundRecord {
        private final SendPath path;
        private final int bodyBytes;
        private final int frameMax;
        private final int round;
        private final int messages;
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
            this.frameMax = frameMax;
            this.round = round;
            this.messages = messages;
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
                    Integer.toString(frameMax),
                    Integer.toString(round),
                    Integer.toString(messages),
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
            epoll = Epoll.isAvailable();
            transportName = epoll ? "epoll" : "nio";
            IoHandlerFactory ioHandler = epoll ? EpollIoHandler.newFactory() : NioIoHandler.newFactory();
            serverGroup = new MultiThreadIoEventLoopGroup(1,
                    new DefaultThreadFactory("t10-server"), ioHandler);
            clientGroup = new MultiThreadIoEventLoopGroup(1,
                    new DefaultThreadFactory("t10-client"), ioHandler);
            serverChannelClass = epoll ? EpollServerSocketChannel.class : NioServerSocketChannel.class;
            clientChannelClass = epoll ? EpollSocketChannel.class : NioSocketChannel.class;
            processCpuAvailable = processCpuNanos() >= 0;
        }

        private RoundRecord runTrial(SendPath path, FileBackedMessage message, int frameMax,
                                     int messages, int round) throws Exception {
            List<FileBackedMessage.BodyFramePlan> plans = message.planBodyFrames(frameMax);
            int bodyFrames = plans.size();
            RegionStats regionStats = new RegionStats();
            AtomicLongArray sendStartedNanos = new AtomicLongArray(messages);
            Receiver receiver = new Receiver(message.headerPayload(), message.body(), messages,
                    sendStartedNanos);
            Sender sender = new Sender(path, message, frameMax, messages, plans, regionStats,
                    sendStartedNanos);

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
                        .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK,
                                new WriteBufferWaterMark(WRITE_BUFFER_LOW, WRITE_BUFFER_HIGH))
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
                long processCpu = configuredSender.processCpuStartNs >= 0 && receiver.processCpuEndNs >= 0
                        ? receiver.processCpuEndNs - configuredSender.processCpuStartNs : 0L;
                long serverCpu = configuredSender.serverThreadCpuStartNs >= 0
                        ? THREADS.getThreadCpuTime(configuredSender.serverThreadId)
                        - configuredSender.serverThreadCpuStartNs : 0L;
                if (processCpu < 0 || serverCpu < 0) {
                    throw new AssertionError("negative CPU clock delta: process=" + processCpu
                            + " server=" + serverCpu);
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
        private volatile long startNanos;
        private volatile long processCpuStartNs;
        private volatile long serverThreadCpuStartNs;
        private volatile long serverThreadId;
        private volatile Thread serverThread;

        private Sender(SendPath path, FileBackedMessage message, int frameMax, int totalMessages,
                       List<FileBackedMessage.BodyFramePlan> plans, RegionStats regionStats,
                       AtomicLongArray sendStartedNanos) {
            this.path = path;
            this.message = message;
            this.frameMax = frameMax;
            this.totalMessages = totalMessages;
            this.plans = plans;
            this.regionStats = regionStats;
            this.sendStartedNanos = sendStartedNanos;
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
        public void channelWritabilityChanged(ChannelHandlerContext context) {
            if (context.channel().isWritable()) {
                pump();
            }
            context.fireChannelWritabilityChanged();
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
                while (sent < totalMessages && channel.isWritable()) {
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
    }

    private static final class Receiver extends SimpleChannelInboundHandler<AmqpFrame> {
        private final byte[] expectedHeader;
        private final byte[] expectedBody;
        private final int totalMessages;
        private final AtomicLongArray sendStartedNanos;
        private final CountDownLatch done = new CountDownLatch(1);
        private final long[] latenciesNs;
        private volatile Throwable failure;
        private volatile long endNanos;
        private volatile long processCpuEndNs;
        private volatile int validatedMessages;
        private int messageIndex;
        private int bodyReceived;
        private boolean inMessage;

        private Receiver(byte[] expectedHeader, byte[] expectedBody, int totalMessages,
                         AtomicLongArray sendStartedNanos) {
            this.expectedHeader = expectedHeader;
            this.expectedBody = expectedBody;
            this.totalMessages = totalMessages;
            this.sendStartedNanos = sendStartedNanos;
            this.latenciesNs = new long[totalMessages];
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
                        completedMessage();
                    }
                } else {
                    throw new AssertionError("unexpected frame type " + frame.type());
                }
            } catch (Throwable failed) {
                fail(context, failed);
            }
        }

        private void completedMessage() {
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
            if (messageIndex == totalMessages) {
                endNanos = now;
                processCpuEndNs = processCpuNanos();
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
