package com.project.client;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConfirmListener;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.MessageProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedWriter;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.CRC32C;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T09 acceptance with the real RabbitMQ Java client and a separately packaged broker
 * JVM. A manual-ack consumer holds prefetch=1 while a publisher waits for each publisher
 * confirm. Once the high watermark stops reads, the publisher thread stays blocked and
 * its confirms stop. Acking the slow consumer below the low watermark must let the same
 * producer connection resume without reconnecting or losing order.
 *
 * <p>Disabled in ordinary builds. The PowerShell runner packages mq, passes explicit
 * watermarks and parses the broker's own periodic memory samples into evidence.</p>
 */
@EnabledIfSystemProperty(named = "mq.t09.acceptance", matches = "true")
class T09BackpressureAcceptanceTest {

    private static final long MEMORY_HIGH = 8L * 1024 * 1024;
    private static final long MEMORY_LOW = 4L * 1024 * 1024;
    private static final int MEMORY_BODY = 256 * 1024;
    private static final int MEMORY_MESSAGES = 320;
    private static final long STORAGE_HIGH = 2L * 1024 * 1024;
    private static final long STORAGE_LOW = 1L * 1024 * 1024;
    private static final int STORAGE_BODY = 64 * 1024;
    private static final int STORAGE_MESSAGES = 96;
    private static final List<String> RUNNER_OWNED_FILES = List.of(
            "package.log", "package.exit.txt", "invocation.txt", "driver.log",
            "driver.exit.txt", "executed-mq-t09.jar");

    @TempDir
    Path tempDir;

    @Test
    @Timeout(value = 6, unit = TimeUnit.MINUTES)
    void standardSlowConsumerAppliesBackpressureBoundsMemoryAndResumesTheSameProducer() throws Exception {
        String runId = System.getProperty("mq.t09.run.id", "direct-" + System.nanoTime());
        Path resultDir = prepareResultDirectory(runId);
        Path jar = locateBrokerJar();
        String jarDigest = sha256(jar);

        Map<String, String> memory = runScenario("memory", jar, resultDir, runId, false);
        Map<String, String> storage = runScenario("storage", jar, resultDir, runId, true);
        boolean passed = "true".equals(memory.get("scenario_passed"))
                && "true".equals(storage.get("scenario_passed"));
        Map<String, String> summary = new LinkedHashMap<>();
        summary.put("run_id", runId);
        summary.put("jar_sha256", jarDigest);
        summary.put("all_scenarios_passed", Boolean.toString(passed));
        summary.put("memory", String.join(";", memory.entrySet().stream()
                .map(entry -> entry.getKey() + "=" + entry.getValue()).toList()));
        summary.put("storage", String.join(";", storage.entrySet().stream()
                .map(entry -> entry.getKey() + "=" + entry.getValue()).toList()));
        Files.writeString(resultDir.resolve("summary.txt"), formatSummary(summary) + System.lineSeparator(),
                StandardCharsets.UTF_8);
        assertTrue(passed, "one or both T09 acceptance scenarios did not satisfy their assertions; see " + resultDir);
    }

    /**
     * The PowerShell runner passes a fresh unique run directory. Direct invocation allocates a
     * fresh unique child under {@code target/t09-backpressure}. A runner-supplied directory is
     * accepted only while it contains at most the runner's own log/metadata files, so existing
     * driver evidence is never deleted or overwritten.
     */
    private static Path prepareResultDirectory(String runId) throws IOException {
        String configured = System.getProperty("mq.t09.result.dir");
        if (configured != null && !configured.isBlank()) {
            Path resultDir = Path.of(configured).toAbsolutePath().normalize();
            if (Files.exists(resultDir) && !Files.isDirectory(resultDir)) {
                throw new IllegalStateException("mq.t09.result.dir is not a directory: " + resultDir);
            }
            if (Files.isDirectory(resultDir)) {
                try (var entries = Files.list(resultDir)) {
                    List<String> unexpected = entries
                            .filter(path -> !(Files.isRegularFile(path)
                                    && RUNNER_OWNED_FILES.contains(path.getFileName().toString())))
                            .map(path -> path.getFileName().toString())
                            .sorted()
                            .toList();
                    if (!unexpected.isEmpty()) {
                        throw new IllegalStateException("refusing to reuse non-fresh T09 result directory "
                                + resultDir + "; unexpected entries: " + unexpected
                                + " (existing evidence is never deleted or overwritten)");
                    }
                }
                try (var entries = Files.list(resultDir)) {
                    if (entries.findAny().isPresent()) {
                        Path invocation = resultDir.resolve("invocation.txt");
                        if (!Files.isRegularFile(invocation)
                                || Files.readAllLines(invocation, StandardCharsets.UTF_8)
                                .stream().noneMatch(line -> line.equals("run_id=" + runId))) {
                            throw new IllegalStateException("refusing non-empty T09 result directory "
                                    + resultDir + ": invocation.txt does not bind the current run " + runId);
                        }
                    }
                }
            }
            Files.createDirectories(resultDir);
            return resultDir;
        }
        Path base = Path.of("target", "t09-backpressure").toAbsolutePath().normalize();
        Files.createDirectories(base);
        String name = "run-" + DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmssSSS'Z'")
                .withZone(ZoneOffset.UTC).format(Instant.now()) + "-"
                + UUID.randomUUID().toString().substring(0, 8);
        Path resultDir = base.resolve(name);
        Files.createDirectory(resultDir);
        return resultDir;
    }

    private Map<String, String> runScenario(String name, Path jar, Path resultDir, String runId,
                                            boolean storage) throws Exception {
        Path brokerLog = resultDir.resolve("broker-" + name + ".log");
        Path progressLog = resultDir.resolve("progress-" + name + ".csv");
        long memoryHigh = storage ? 64L * 1024 * 1024 : MEMORY_HIGH;
        long memoryLow = storage ? 32L * 1024 * 1024 : MEMORY_LOW;
        long storageHigh = storage ? STORAGE_HIGH : 1_000_000_000L;
        long storageLow = storage ? STORAGE_LOW : 900_000_000L;
        if (storage && storageHigh >= memoryHigh) {
            // The storage scenario must reach its disk mark before the much larger heap
            // allowance; this assertion documents why its two limits differ.
            assertTrue(storageHigh < memoryHigh);
        }
        int total = storage ? STORAGE_MESSAGES : MEMORY_MESSAGES;
        int bodyBytes = storage ? STORAGE_BODY : MEMORY_BODY;
        int ackDelayMillis = storage ? 1 : 5;
        List<String> brokerArgs = new ArrayList<>(List.of(
                "--mq.amqp.port=" + 0,
                "--mq.amqp.heartbeat=0",
                "--spring.main.banner-mode=off",
                "--logging.level.root=WARN",
                "--logging.level.com.project.mq.server.AmqpServer=INFO",
                "--logging.level.com.project.mq.server.AmqpBroker=INFO"));
        // The runner may replace the port; BrokerProcess supplies the actual port below.
        brokerArgs.removeIf(arg -> arg.startsWith("--mq.amqp.port="));
        brokerArgs.add("--mq.amqp.memory-high-watermark-bytes=" + memoryHigh);
        brokerArgs.add("--mq.amqp.memory-low-watermark-bytes=" + memoryLow);
        brokerArgs.add("--mq.amqp.storage-high-watermark-bytes=" + storageHigh);
        brokerArgs.add("--mq.amqp.storage-low-watermark-bytes=" + storageLow);
        brokerArgs.add("--mq.amqp.memory-monitor-interval=100ms");
        if (storage) {
            brokerArgs.add("--mq.amqp.storage-directory=" + tempDir.resolve("durable-storage"));
            brokerArgs.add("--mq.amqp.storage-segment-bytes=524288");
            brokerArgs.add("--mq.amqp.storage-index-interval-bytes=4096");
        }

        BrokerProcess broker = BrokerProcess.start(jar, brokerLog, brokerArgs);
        Map<String, String> result = new LinkedHashMap<>();
        try {
            result.put("run_id", runId);
            result.put("scenario", name);
            result.put("total_messages", Integer.toString(total));
            result.put("body_bytes", Integer.toString(bodyBytes));
            result.put("memory_high_watermark_bytes", Long.toString(memoryHigh));
            result.put("memory_low_watermark_bytes", Long.toString(memoryLow));
            result.put("storage_high_watermark_bytes", Long.toString(storageHigh));
            result.put("storage_low_watermark_bytes", Long.toString(storageLow));
            result.put("persistent", Boolean.toString(storage));
            try (BufferedWriter events = Files.newBufferedWriter(progressLog, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                 Connection producerConnection = connect(broker.port());
                 Connection consumerConnection = connect(broker.port())) {
                events.write("event,elapsed_ms,acked,confirmed,published_returned,producer_state,note");
                events.newLine();
                Channel producer = producerConnection.createChannel();
                Channel consumer = consumerConnection.createChannel();
                String queue = "t09.acceptance." + name;
                producer.queueDeclare(queue, storage, false, false, Map.of());
                producer.confirmSelect();
                ConfirmTracker confirms = new ConfirmTracker();
                producer.addConfirmListener(confirms);

                BlockingQueue<ObservedDelivery> deliveries = new LinkedBlockingQueue<>();
                consumer.basicQos(1);
                String consumerTag = consumer.basicConsume(queue, false, new DefaultConsumer(consumer) {
                    @Override
                    public void handleDelivery(String ignored, Envelope envelope, AMQP.BasicProperties properties,
                                               byte[] body) {
                        CRC32C checksum = new CRC32C();
                        checksum.update(body);
                        deliveries.add(new ObservedDelivery(envelope.getDeliveryTag(), envelope.isRedeliver(),
                                body.length, ByteBuffer.wrap(body).getInt(0), checksum.getValue()));
                    }
                });
                byte[] body = new byte[bodyBytes];
                ProducerProgress progress = new ProducerProgress(total);
                AtomicReference<Throwable> producerFailure = new AtomicReference<>();
                long started = System.nanoTime();
                Thread publisher = new Thread(() -> {
                    try {
                        AMQP.BasicProperties properties = storage ? MessageProperties.PERSISTENT_BASIC
                                : MessageProperties.MINIMAL_BASIC;
                        for (int index = 1; index <= total; index++) {
                            fillBody(body, index, name);
                            long sequence = producer.getNextPublishSeqNo();
                            if (sequence != index) {
                                throw new AssertionError("unexpected publish sequence " + sequence
                                        + " expected " + index);
                            }
                            producer.basicPublish("", queue, properties, body);
                            progress.publishedReturned = index;
                            if (!confirms.awaitAtLeast(sequence, 120_000)) {
                                throw new AssertionError("publisher confirm " + sequence + " timed out");
                            }
                            progress.confirmed = sequence;
                        }
                    } catch (Throwable failure) {
                        producerFailure.set(failure);
                    } finally {
                        progress.finished = true;
                    }
                }, "t09-producer-" + name);
                publisher.setDaemon(true);
                publisher.start();

                long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
                long stableConfirmed = -1;
                long stableSince = 0;
                Thread.State blockedState = null;
                long blockedAt = -1;
                long blockedNanos = 0;
                while (System.nanoTime() < deadline) {
                    if (producerFailure.get() != null) {
                        throw new AssertionError("producer failed before backpressure", producerFailure.get());
                    }
                    long confirmed = confirms.confirmedThrough();
                    long now = System.nanoTime();
                    if (confirmed != stableConfirmed) {
                        stableConfirmed = confirmed;
                        stableSince = now;
                    }
                    Thread.State state = publisher.getState();
                    if (confirmed > 0 && confirmed < total
                            && now - stableSince >= Duration.ofSeconds(1).toNanos()) {
                        blockedAt = confirmed;
                        blockedState = state;
                        blockedNanos = now;
                        progress.publishedReturnedAtBlock = progress.publishedReturned;
                        break;
                    }
                    Thread.sleep(20);
                }
                if (blockedAt < 0 || blockedAt >= total) {
                    throw new AssertionError("publisher never stopped at the finite high watermark; confirmed="
                            + confirms.confirmedThrough() + " finished=" + progress.finished
                            + " failure=" + producerFailure.get());
                }
                if (blockedState == null || blockedState == Thread.State.RUNNABLE) {
                    throw new AssertionError("publisher's confirmed plateau was not accompanied by a blocked "
                            + "publisher thread; state=" + blockedState
                            + " confirmed=" + confirms.confirmedThrough());
                }
                writeEvent(events, "blocked", started, 0, confirms.confirmedThrough(), progress.publishedReturned,
                        blockedState, "confirmed_plateau_1s");
                assertTrue(broker.isAlive(), "broker must stay alive at the high watermark");

                int acked = 0;
                long firstResumeAtAck = -1;
                long firstResumeConfirmed = -1;
                long firstResumeElapsed = -1;
                while (acked < total) {
                    ObservedDelivery delivery = deliveries.poll(15, TimeUnit.SECONDS);
                    assertNotNull(delivery, "slow consumer timed out at acked=" + acked
                            + " confirmed=" + confirms.confirmedThrough()
                            + "; failure=" + producerFailure.get());
                    assertTrue(!delivery.redelivered(), "no delivery should be redelivered in a clean run");
                    assertEquals(bodyBytes, delivery.bodyBytes());
                    assertEquals(acked + 1, delivery.sequence(),
                            "messages must arrive in publish order without duplicates or gaps");
                    assertEquals(expectedChecksum(acked + 1, bodyBytes, name), delivery.checksum(),
                            "message body content must match the published sequence");
                    consumer.basicAck(delivery.deliveryTag(), false);
                    acked++;
                    long confirmed = confirms.confirmedThrough();
                    if (firstResumeAtAck < 0 && confirmed > blockedAt) {
                        firstResumeAtAck = acked;
                        firstResumeConfirmed = confirmed;
                        firstResumeElapsed = System.nanoTime() - started;
                        writeEvent(events, "resume_observed", started, acked, confirmed,
                                progress.publishedReturned, publisher.getState(),
                                "same_connection_no_reconnect");
                    }
                    writeEvent(events, "ack", started, acked, confirmed, progress.publishedReturned,
                            publisher.getState(), "");
                    Thread.sleep(ackDelayMillis);
                }
                publisher.join(30_000);
                if (publisher.isAlive()) {
                    throw new AssertionError("publisher did not finish after all messages were acked");
                }
                if (producerFailure.get() != null) {
                    throw new AssertionError("publisher failed after resume", producerFailure.get());
                }
                assertEquals(total, confirms.confirmedThrough());
                assertEquals(total, progress.confirmed);
                assertTrue(confirms.nackedTags.isEmpty(), "publisher received nack for " + confirms.nackedTags);
                assertTrue(firstResumeAtAck > 0 && firstResumeAtAck < total,
                        "producer must progress after the first acks but before the whole backlog was drained");
                assertTrue(firstResumeConfirmed > blockedAt);
                writeEvent(events, "producer_done", started, acked, confirms.confirmedThrough(), total,
                        publisher.getState(), "all_confirmed");
                Thread.sleep(350);
                assertTrue(broker.isAlive(), "broker must remain alive after the full workload");
                consumer.basicCancel(consumerTag);
                result.put("producer_blocked", "true");
                result.put("blocked_at_confirmed", Long.toString(blockedAt));
                result.put("blocked_at_published_returned", Long.toString(progress.publishedReturnedAtBlock));
                result.put("blocked_thread_state", String.valueOf(blockedState));
                result.put("blocked_elapsed_ms", Long.toString(TimeUnit.NANOSECONDS.toMillis(blockedNanos - started)));
                result.put("first_resume_confirmed", Long.toString(firstResumeConfirmed));
                result.put("first_resume_after_acks", Long.toString(firstResumeAtAck));
                result.put("first_resume_elapsed_ms", Long.toString(TimeUnit.NANOSECONDS.toMillis(firstResumeElapsed)));
                result.put("confirmed_total", Long.toString(confirms.confirmedThrough()));
                result.put("acked_total", Integer.toString(acked));
                writeEvent(events, "drained", started, acked, confirms.confirmedThrough(), total,
                        publisher.getState(), "all_acked");
                events.flush();
            }
            Thread.sleep(250);
            Map<String, String> metrics = parseBrokerLog(name, brokerLog, resultDir);
            result.putAll(metrics);
            long finalRetained = Long.parseLong(metrics.get("final_retained_bytes"));
            long finalStorage = Long.parseLong(metrics.get("final_storage_bytes"));
            long peakRetained = Long.parseLong(metrics.get("peak_retained_bytes"));
            long peakStorage = Long.parseLong(metrics.get("peak_storage_bytes"));
            boolean bounded = peakRetained <= memoryHigh + 2L * (bodyBytes + 1024);
            boolean storageBounded = !storage || (peakStorage >= storageHigh
                    && peakStorage <= storageHigh + bodyBytes + 64 * 1024);
            long sampledHeap = Long.parseLong(metrics.get("max_sampled_heap_used_bytes"));
            long maxHeap = Long.parseLong(metrics.get("max_heap_bytes"));
            boolean heapBounded = maxHeap > 0 && sampledHeap <= maxHeap - maxHeap / 8;
            result.put("heap_bound_bytes", Long.toString(maxHeap - maxHeap / 8));
            boolean passed = bounded && storageBounded && heapBounded
                    && finalRetained == 0 && finalStorage == 0
                    && Integer.parseInt(metrics.get("pressure_entries")) >= 1
                    && Integer.parseInt(metrics.get("backpressure_exited")) >= 1
                    && "false".equals(metrics.get("out_of_memory_seen"))
                    && broker.isAlive();
            result.put("peak_retained_bound_bytes", Long.toString(memoryHigh + 2L * (bodyBytes + 1024)));
            result.put("scenario_passed", Boolean.toString(passed));
            if (!passed) {
                throw new AssertionError("scenario " + name + " bounds/pressure checks failed: " + result);
            }
        } finally {
            broker.close();
        }
        return result;
    }

    private static void writeEvent(BufferedWriter writer, String event, long started, int acked, long confirmed,
                                   long published, Thread.State state, String note) throws IOException {
        writer.write(event + "," + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) + "," + acked
                + "," + confirmed + "," + published + "," + state + "," + note);
        writer.newLine();
        writer.flush();
    }

    private static void fillBody(byte[] body, int sequence, String scenario) {
        ByteBuffer.wrap(body).putInt(0, sequence);
        for (int index = 4; index < body.length; index++) {
            body[index] = (byte) (sequence * 31 + index * 17 + scenario.hashCode());
        }
    }

    private static long expectedChecksum(int sequence, int bodyBytes, String scenario) {
        byte[] expected = new byte[bodyBytes];
        fillBody(expected, sequence, scenario);
        CRC32C checksum = new CRC32C();
        checksum.update(expected);
        return checksum.getValue();
    }

    private static Map<String, String> parseBrokerLog(String scenario, Path brokerLog, Path resultDir)
            throws IOException {
        boolean storageScenario = scenario.equals("storage");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        List<String> lines;
        while (true) {
            lines = readCompleteLogLines(brokerLog);
            Map<String, String> terminal = null;
            for (int index = lines.size() - 1; index >= 0; index--) {
                if (lines.get(index).contains("MQ_MEMORY_SAMPLE ")) {
                    terminal = parseSampleLine(lines.get(index));
                    break;
                }
            }
            boolean drained = terminal != null && "0".equals(terminal.get("retained_bytes"))
                    && (!storageScenario || "0".equals(terminal.get("storage_bytes")));
            if (drained || System.nanoTime() >= deadline) {
                break;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        List<Map<String, String>> samples = new ArrayList<>();
        int engaged = 0;
        int released = 0;
        boolean oom = false;
        for (String line : lines) {
            if (line.contains("OutOfMemoryError") || line.contains("Out of memory")) {
                oom = true;
            }
            if (line.contains("MQ_BACKPRESSURE_ENGAGED")) {
                engaged++;
            }
            if (line.contains("MQ_BACKPRESSURE_RELEASED")) {
                released++;
            }
            int start = line.indexOf("MQ_MEMORY_SAMPLE ");
            if (start >= 0) {
                Map<String, String> sample = parseSampleLine(line);
                if (!sample.isEmpty()) {
                    samples.add(sample);
                }
            }
        }
        assertTrue(samples.size() >= 3, "expected periodic memory samples, got " + samples.size());
        List<String> keys = List.copyOf(samples.get(0).keySet());
        StringBuilder csv = new StringBuilder(String.join(",", keys)).append(System.lineSeparator());
        for (Map<String, String> sample : samples) {
            for (int index = 0; index < keys.size(); index++) {
                if (index > 0) {
                    csv.append(',');
                }
                csv.append(sample.getOrDefault(keys.get(index), ""));
            }
            csv.append(System.lineSeparator());
        }
        Path sampleFile = resultDir.resolve("samples-" + scenario + ".csv");
        Files.writeString(sampleFile, csv, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        long maxRetained = 0;
        long maxHeap = 0;
        int backpressuredSamples = 0;
        for (Map<String, String> sample : samples) {
            maxRetained = Math.max(maxRetained, Long.parseLong(sample.get("retained_bytes")));
            maxHeap = Math.max(maxHeap, Long.parseLong(sample.get("heap_used_bytes")));
            if ("true".equals(sample.get("backpressured"))) {
                backpressuredSamples++;
            }
        }
        Map<String, String> last = samples.get(samples.size() - 1);
        Map<String, String> result = new LinkedHashMap<>();
        result.put("memory_samples", Integer.toString(samples.size()));
        result.put("backpressured_samples", Integer.toString(backpressuredSamples));
        result.put("max_sampled_retained_bytes", Long.toString(maxRetained));
        result.put("peak_retained_bytes", last.get("peak_retained_bytes"));
        result.put("peak_delivery_bytes", last.get("peak_delivery_bytes"));
        result.put("peak_storage_bytes", last.get("peak_storage_bytes"));
        result.put("final_retained_bytes", last.get("retained_bytes"));
        result.put("final_storage_bytes", last.get("storage_bytes"));
        result.put("max_sampled_heap_used_bytes", Long.toString(maxHeap));
        result.put("max_heap_bytes", last.get("heap_max_bytes"));
        result.put("pressure_engaged", Integer.toString(engaged));
        result.put("pressure_entries", Integer.toString(engaged));
        result.put("backpressure_exited", Integer.toString(released));
        result.put("out_of_memory_seen", Boolean.toString(oom));
        return result;
    }

    private static List<String> readCompleteLogLines(Path log) throws IOException {
        String text = Files.readString(log, StandardCharsets.UTF_8);
        int lastNewline = text.lastIndexOf('\n');
        if (lastNewline < 0) {
            return List.of();
        }
        return List.of(text.substring(0, lastNewline).split("\\R"));
    }

    private static Map<String, String> parseSampleLine(String line) {
        int start = line.indexOf("MQ_MEMORY_SAMPLE ");
        if (start < 0) {
            return Map.of();
        }
        Map<String, String> sample = new LinkedHashMap<>();
        for (String token : line.substring(start + "MQ_MEMORY_SAMPLE ".length()).trim().split("\\s+")) {
            int equals = token.indexOf('=');
            if (equals > 0) {
                sample.put(token.substring(0, equals), token.substring(equals + 1));
            }
        }
        return sample;
    }

    private static String formatSummary(Map<String, String> summary) {
        StringBuilder text = new StringBuilder();
        for (Map.Entry<String, String> entry : summary.entrySet()) {
            text.append(entry.getKey()).append('=').append(entry.getValue()).append(System.lineSeparator());
        }
        return text.toString().stripTrailing();
    }

    private static Connection connect(int port) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("127.0.0.1");
        factory.setPort(port);
        factory.setUsername("guest");
        factory.setPassword("guest");
        factory.setVirtualHost("/");
        factory.setRequestedHeartbeat(0);
        factory.setConnectionTimeout(5_000);
        factory.setHandshakeTimeout(5_000);
        factory.setAutomaticRecoveryEnabled(false);
        factory.setTopologyRecoveryEnabled(false);
        return factory.newConnection("t09-backpressure-driver");
    }

    private static Path locateBrokerJar() throws IOException {
        String configured = System.getProperty("mq.t09.broker.jar");
        if (configured == null || configured.isBlank()) {
            Path fallback = Path.of("..", "mq", "target", "mq-0.0.1-SNAPSHOT.jar").toAbsolutePath().normalize();
            if (Files.isRegularFile(fallback)) {
                return fallback;
            }
            throw new IOException("set -Dmq.t09.broker.jar to the packaged mq jar");
        }
        Path jar = Path.of(configured).toAbsolutePath().normalize();
        if (!Files.isRegularFile(jar)) {
            throw new IOException("packaged broker jar not found: " + jar);
        }
        return jar;
    }

    private static String sha256(Path path) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(path)) {
            byte[] buffer = new byte[64 * 1024];
            int read;
            while ((read = input.read(buffer)) >= 0) {
                digest.update(buffer, 0, read);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private record ObservedDelivery(long deliveryTag, boolean redelivered, int bodyBytes,
                                    int sequence, long checksum) {
    }

    private static final class ProducerProgress {
        volatile long publishedReturned;
        volatile long confirmed;
        volatile long publishedReturnedAtBlock = -1;
        volatile boolean finished;

        private ProducerProgress(int unused) {
        }
    }

    /**
     * Delivery tags are positive, contiguous and assigned once. Confirms can be multiple
     * (cover a range) or individual and are tracked with a BitSet so an out-of-order
     * individual ack never advances the contiguous high-water mark prematurely.
     */
    private static final class ConfirmTracker implements ConfirmListener {
        private final Object lock = new Object();
        private final BitSet confirmed = new BitSet();
        private final List<Long> nackedTags = new ArrayList<>();
        private long contiguous;

        @Override
        public void handleAck(long deliveryTag, boolean multiple) {
            synchronized (lock) {
                if (multiple) {
                    confirmed.set(1, Math.toIntExact(deliveryTag + 1));
                } else {
                    confirmed.set(Math.toIntExact(deliveryTag));
                }
                while (confirmed.get(Math.toIntExact(contiguous + 1))) {
                    contiguous++;
                }
                lock.notifyAll();
            }
        }

        @Override
        public void handleNack(long deliveryTag, boolean multiple) {
            synchronized (lock) {
                if (multiple) {
                    for (long tag = 1; tag <= deliveryTag; tag++) {
                        nackedTags.add(tag);
                    }
                } else {
                    nackedTags.add(deliveryTag);
                }
                lock.notifyAll();
            }
        }

        long confirmedThrough() {
            synchronized (lock) {
                return contiguous;
            }
        }

        boolean awaitAtLeast(long sequence, long timeoutMillis) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
            synchronized (lock) {
                while (contiguous < sequence && !nackedTags.contains(sequence)) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        return false;
                    }
                    TimeUnit.NANOSECONDS.timedWait(lock, remaining);
                }
                return contiguous >= sequence;
            }
        }
    }

    private static final class BrokerProcess {
        private final Process process;
        private final int port;

        private BrokerProcess(Process process, int port) {
            this.process = process;
            this.port = port;
        }

        static BrokerProcess start(Path jar, Path log, List<String> extraArgs) throws Exception {
            int port = freePort();
            Path javaExecutable = Path.of(System.getProperty("java.home"), "bin",
                    System.getProperty("os.name").toLowerCase(java.util.Locale.ROOT).contains("win")
                            ? "java.exe" : "java");
            List<String> command = new ArrayList<>(List.of(javaExecutable.toString(),
                    "-Xmx128m", "-XX:+UseSerialGC", "-Dfile.encoding=UTF-8", "-jar", jar.toString(),
                    "--mq.amqp.host=127.0.0.1", "--mq.amqp.port=" + port));
            command.addAll(extraArgs);
            ProcessBuilder builder = new ProcessBuilder(command);
            builder.redirectErrorStream(true);
            builder.redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
            Process process = builder.start();
            boolean returned = false;
            try {
                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                IOException lastConnectFailure = null;
                while (System.nanoTime() < deadline) {
                    if (!process.isAlive()) {
                        throw new IOException("broker JVM exited during startup with code " + process.exitValue()
                                + "; see " + log);
                    }
                    try (Socket probe = new Socket()) {
                        probe.connect(new InetSocketAddress("127.0.0.1", port), 200);
                        BrokerProcess started = new BrokerProcess(process, port);
                        returned = true;
                        return started;
                    } catch (IOException notReady) {
                        lastConnectFailure = notReady;
                    }
                    Thread.sleep(25);
                }
                throw new IOException("broker did not listen on port " + port + " within 30s; see " + log,
                        lastConnectFailure);
            } finally {
                if (!returned) {
                    if (process.isAlive()) {
                        process.destroyForcibly();
                    }
                    try {
                        process.waitFor(5, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        }

        int port() {
            return port;
        }

        boolean isAlive() {
            return process.isAlive();
        }

        void close() {
            if (!process.isAlive()) {
                return;
            }
            process.destroyForcibly();
            try {
                process.waitFor(10, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        private static int freePort() throws IOException {
            try (ServerSocket socket = new ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress())) {
                return socket.getLocalPort();
            }
        }
    }
}
