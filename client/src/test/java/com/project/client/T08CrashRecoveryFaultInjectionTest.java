package com.project.client;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConfirmListener;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;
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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * T08 acceptance against real, separately packaged broker JVMs. Every cycle force-kills
 * the broker process and starts a fresh JVM on the same storage directory. Confirmations
 * and deliveries are counted only when this standard RabbitMQ Java client actually
 * received a complete frame; no assertion infers success from a log message.
 *
 * <p>Disabled in ordinary builds. Run after packaging mq with
 * {@code -Dmq.t08.fault.cycles=100}; the PowerShell runner records a reproducible seed
 * and the raw CSV files under experiments/T08-evidence.</p>
 */
@EnabledIfSystemProperty(named = "mq.t08.fault.cycles", matches = "[0-9]+")
class T08CrashRecoveryFaultInjectionTest {

    private static final String QUEUE = "t08.crash.queue";
    private static final Duration CONFIRM_TIMEOUT = Duration.ofSeconds(8);
    private static final List<String> RUNNER_OWNED_FILES = List.of(
            "package.log", "package.exit.txt", "invocation.txt", "fault-driver.log",
            "fault-driver.exit.txt", "executed-mq-t08.jar");

    private enum Scenario {
        CONFIRMED_READY,
        GET_UNACKED,
        CONSUME_UNACKED,
        ACK_MIX,
        INFLIGHT_PUBLISH
    }

    @TempDir
    Path tempDir;

    @Test
    @Timeout(value = 15, unit = TimeUnit.MINUTES)
    void randomForcedTerminationsPreserveConfirmsAndRedeliverEveryUnackedMessage() throws Exception {
        int cycles = Integer.parseInt(System.getProperty("mq.t08.fault.cycles"));
        if (cycles < 1) {
            throw new IllegalArgumentException("mq.t08.fault.cycles must be at least 1, got " + cycles);
        }
        long seed = Long.getLong("mq.t08.seed", System.nanoTime());
        String runId = System.getProperty("mq.t08.run.id", "direct-" + seed);
        Path resultDir = prepareResultDirectory(runId);
        Path brokerLog = resultDir.resolve("broker.log");
        Path storage = tempDir.resolve("durable-storage");
        Path jar = locateBrokerJar();
        String jarDigest = sha256(jar);
        List<Scenario> schedule = shuffledBalancedSchedule(cycles, seed);
        List<CycleResult> results = new ArrayList<>();
        List<DeliveryObservation> deliveries = new ArrayList<>();
        List<ConfirmationObservation> confirmations = new ArrayList<>();

        int forcedKills = 0;
        BrokerProcess broker = BrokerProcess.start(jar, storage, brokerLog);
        try {
            for (int cycle = 0; cycle < cycles; cycle++) {
                Scenario scenario = schedule.get(cycle);
                Random random = new Random(seed ^ (0x9E3779B97F4A7C15L * (cycle + 1)));
                CycleData data = new CycleData(cycle, scenario);
                Connection connection = null;
                Channel channel = null;
                ConfirmTracker tracker = null;
                int jitterMillis;
                int exitCode;
                int deterministicPublishes = 0;
                try {
                    connection = connect(broker.port());
                    channel = connection.createChannel();
                    channel.confirmSelect();
                    tracker = new ConfirmTracker(channel);
                    channel.queueDeclare(QUEUE, true, false, false, Map.of("x-t08-role", "fault-injection"));

                    int messageCount = 2 + random.nextInt(4);
                    deterministicPublishes = messageCount;
                    if (scenario == Scenario.INFLIGHT_PUBLISH) {
                        int publishCount = 16 + random.nextInt(9);
                        jitterMillis = 4 + random.nextInt(20);
                        AtomicInteger killerExit = new AtomicInteger(Integer.MIN_VALUE);
                        AtomicReference<Throwable> killerFailure = new AtomicReference<>();
                        BrokerProcess doomed = broker;
                        // Anchor every in-flight sample with one observed confirm, then race
                        // the remaining publishes against the randomized real process kill.
                        publish(channel, tracker, cycle, 0);
                        tracker.awaitConfirmedCount(1, CONFIRM_TIMEOUT.toMillis());
                        Thread killer = new Thread(() -> {
                            try {
                                Thread.sleep(jitterMillis);
                                killerExit.set(doomed.forceKill());
                            } catch (Throwable failure) {
                                killerFailure.set(failure);
                            }
                        }, "t08-killer-" + cycle);
                        killer.setDaemon(true);
                        killer.start();
                        for (int index = 1; index < publishCount; index++) {
                            if (!connection.isOpen()) {
                                break;
                            }
                            try {
                                publish(channel, tracker, cycle, index);
                            } catch (IOException | RuntimeException closed) {
                                break;
                            }
                            Thread.sleep(random.nextInt(2));
                        }
                        killer.join(15_000);
                        if (killer.isAlive()) {
                            throw new AssertionError("cycle " + cycle + ": killer did not finish");
                        }
                        if (killerFailure.get() != null) {
                            throw new AssertionError("cycle " + cycle + ": killer failed", killerFailure.get());
                        }
                        exitCode = killerExit.get();
                    } else {
                        for (int index = 0; index < messageCount; index++) {
                            publish(channel, tracker, cycle, index);
                        }
                        tracker.awaitConfirmedCount(messageCount, CONFIRM_TIMEOUT.toMillis());
                        if (scenario == Scenario.CONFIRMED_READY) {
                            // No consumer touches these messages before the crash.
                        } else if (scenario == Scenario.GET_UNACKED) {
                            int deliveriesNeeded = 1 + random.nextInt(messageCount);
                            for (int index = 0; index < deliveriesNeeded; index++) {
                                GetResponse response = channel.basicGet(QUEUE, false);
                                assertNotNull(response, "basic.get returned empty before the injected crash");
                                DeliveryObservation observation = getObservation(cycle, "before", response);
                                data.beforeDeliveries.add(observation);
                            }
                        } else if (scenario == Scenario.CONSUME_UNACKED) {
                            int deliveriesNeeded = 1 + random.nextInt(messageCount);
                            channel.basicQos(deliveriesNeeded);
                            List<DeliveryObservation> consumed =
                                    Collections.synchronizedList(new ArrayList<>());
                            CountDownLatch delivered = new CountDownLatch(deliveriesNeeded);
                            int currentCycle = cycle;
                            channel.basicConsume(QUEUE, false, "t08-consumer-" + cycle,
                                    new DefaultConsumer(channel) {
                                        @Override
                                        public void handleDelivery(String consumerTag, Envelope envelope,
                                                                   AMQP.BasicProperties properties, byte[] body) {
                                            consumed.add(observation(currentCycle, "before", envelope, body));
                                            delivered.countDown();
                                        }
                                    });
                            assertTrue(delivered.await(CONFIRM_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS),
                                    "consumer did not receive the requested unacked deliveries");
                            data.beforeDeliveries.addAll(consumed);
                        } else if (scenario == Scenario.ACK_MIX) {
                            List<GetResponse> responses = new ArrayList<>();
                            for (int index = 0; index < messageCount; index++) {
                                GetResponse response = channel.basicGet(QUEUE, false);
                                assertNotNull(response, "basic.get returned empty before ACK_MIX crash");
                                responses.add(response);
                                data.beforeDeliveries.add(getObservation(cycle, "before", response));
                            }
                            int acknowledged = 1 + random.nextInt(messageCount - 1);
                            for (int index = 0; index < acknowledged; index++) {
                                data.ackedSentIds.add(idFrom(responses.get(index).getBody()));
                            }
                            channel.basicAck(responses.get(acknowledged - 1).getEnvelope().getDeliveryTag(), true);
                        }
                        jitterMillis = random.nextInt(10);
                        Thread.sleep(jitterMillis);
                        exitCode = broker.forceKill();
                    }
                    forcedKills++;
                    assertTrue(!broker.isAlive(), "broker process survived force-kill");
                } finally {
                    closeQuietly(connection);
                }

                // Give the client reader thread a bounded opportunity to surface confirms
                // already buffered before the terminating socket error.
                Thread.sleep(200);
                Set<String> confirmedIds = tracker == null ? Set.of() : tracker.confirmedIds();
                Map<Long, String> attemptedByTag = tracker == null
                        ? Map.of() : new LinkedHashMap<>(tracker.attempts);
                if (tracker != null && !tracker.nackedTags.isEmpty()) {
                    data.failures.add("publisher received NACK for tags " + tracker.nackedTags);
                }
                data.attemptedIds.addAll(attemptedByTag.values());
                data.confirmedIds.addAll(confirmedIds);
                data.confirmedCount = confirmedIds.size();
                data.attemptedCount = attemptedByTag.size();
                if (scenario != Scenario.INFLIGHT_PUBLISH
                        && (data.confirmedCount != deterministicPublishes
                        || data.confirmedCount != data.attemptedCount)) {
                    data.failures.add("deterministic publishes were not all confirmed: attempted="
                            + data.attemptedCount + " confirmed=" + data.confirmedCount
                            + " expected=" + deterministicPublishes);
                }
                if (scenario == Scenario.ACK_MIX) {
                    data.unackedRequired.addAll(data.beforeDeliveries.stream()
                            .map(DeliveryObservation::id)
                            .filter(id -> !data.ackedSentIds.contains(id)).toList());
                } else if (scenario == Scenario.GET_UNACKED || scenario == Scenario.CONSUME_UNACKED) {
                    data.unackedRequired.addAll(data.beforeDeliveries.stream()
                            .map(DeliveryObservation::id).toList());
                }
                data.expectedRedelivered.addAll(data.beforeDeliveries.stream()
                        .map(DeliveryObservation::id).toList());

                for (Map.Entry<Long, String> attempt : attemptedByTag.entrySet()) {
                    confirmations.add(new ConfirmationObservation(cycle, attempt.getValue(),
                            attempt.getKey(), confirmedIds.contains(attempt.getValue())));
                }
                deliveries.addAll(data.beforeDeliveries);

                broker = BrokerProcess.start(jar, storage, brokerLog);
                Connection recoveryConnection = null;
                Channel recoveryChannel = null;
                try {
                    recoveryConnection = connect(broker.port());
                    recoveryChannel = recoveryConnection.createChannel();
                    AMQP.Queue.DeclareOk passive = recoveryChannel.queueDeclarePassive(QUEUE);
                    long expectedCount = passive.getMessageCount();
                    List<DeliveryObservation> after = new ArrayList<>();
                    while (true) {
                        GetResponse response = recoveryChannel.basicGet(QUEUE, false);
                        if (response == null) {
                            break;
                        }
                        after.add(getObservation(cycle, "after", response));
                        if (after.size() > attemptedByTag.size() + 2) {
                            throw new AssertionError("cycle " + cycle
                                    + ": recovery produced more deliveries than attempts");
                        }
                    }
                    data.recoveredCount = after.size();
                    deliveries.addAll(after);
                    data.analyze(after, expectedCount);
                    if (!after.isEmpty()) {
                        recoveryChannel.basicAck(after.get(after.size() - 1).deliveryTag(), true);
                    }
                    recoveryChannel.queueDelete(QUEUE);
                    recoveryConnection.close();
                } finally {
                    closeQuietly(recoveryConnection);
                }

                results.add(data.result(exitCode, jitterMillis));
                if (!data.failures.isEmpty()) {
                    // Continue to persist raw rows only for this cycle, then fail fast before
                    // entering another cycle whose preconditions may no longer be clean.
                    writeCsvAndSummary(resultDir, seed, cycles, forcedKills, results, deliveries, confirmations,
                            List.of("cycle " + cycle + " failed: " + String.join("; ", data.failures)),
                            runId, jarDigest);
                    fail("cycle " + cycle + " (" + scenario + ") failed: "
                            + String.join("; ", data.failures));
                }
            }
        } finally {
            broker.close();
        }

        List<String> failures = new ArrayList<>(results.stream().filter(result -> !result.passed)
                .map(result -> "cycle " + result.cycle + ": " + result.failure).toList());
        List<CycleResult> inflightResults = results.stream()
                .filter(result -> result.scenario == Scenario.INFLIGHT_PUBLISH).toList();
        if (inflightResults.isEmpty()) {
            failures.add("run must include at least one INFLIGHT_PUBLISH cycle (cycles >= scenarios)");
        } else if (inflightResults.stream()
                .noneMatch(result -> result.attemptedCount > result.confirmedCount)) {
            // A fast broker can confirm every publish before a kill lands, leaving that
            // cycle without an in-flight boundary. Require the run as a whole to contain at
            // least one genuinely in-flight kill instead of failing an individual healthy cycle.
            failures.add("no INFLIGHT_PUBLISH cycle left an unconfirmed publish at kill time");
        }
        writeCsvAndSummary(resultDir, seed, cycles, forcedKills, results, deliveries, confirmations, failures,
                runId, jarDigest);
        assertTrue(failures.isEmpty(), String.join("\n", failures));
        assertEquals(cycles, forcedKills, "exactly one experimental force-kill per completed cycle");
        assertTrue(results.stream().allMatch(result -> result.passed));
        assertTrue(Files.isRegularFile(resultDir.resolve("summary.txt")));
        System.out.println("T08 FAULT INJECTION run_id=" + runId + " cycles=" + cycles + " seed=" + seed
                + " forced_kills=" + forcedKills
                + " confirmed=" + results.stream().mapToInt(result -> result.confirmedCount).sum()
                + " duplicates=" + results.stream().mapToInt(result -> result.duplicateDeliveries).sum()
                + " result_dir=" + resultDir);
    }

    private static void publish(Channel channel, ConfirmTracker tracker, int cycle, int index)
            throws IOException {
        String id = messageId(cycle, index);
        long tag = channel.getNextPublishSeqNo();
        channel.basicPublish("", QUEUE, MessageProperties.PERSISTENT_BASIC,
                id.getBytes(StandardCharsets.UTF_8));
        // Record only messages the client actually handed to the connection; a publish
        // that threw because the broker was already killed is not an in-flight message.
        tracker.attempts.put(tag, id);
    }

    private static String messageId(int cycle, int index) {
        return String.format(java.util.Locale.ROOT, "t08|%03d|%03d", cycle, index);
    }

    private static String idFrom(byte[] body) {
        return new String(body, StandardCharsets.UTF_8);
    }

    private static DeliveryObservation getObservation(int cycle, String phase, GetResponse response) {
        return observation(cycle, phase, response.getEnvelope(), response.getBody(),
                response.getEnvelope().getDeliveryTag());
    }

    private static DeliveryObservation observation(int cycle, String phase, Envelope envelope, byte[] body) {
        return observation(cycle, phase, envelope, body, envelope.getDeliveryTag());
    }

    private static DeliveryObservation observation(int cycle, String phase, Envelope envelope, byte[] body,
                                                  long deliveryTag) {
        return new DeliveryObservation(cycle, phase, idFrom(body), envelope.isRedeliver(), deliveryTag);
    }

    private static Connection connect(int port) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("127.0.0.1");
        factory.setPort(port);
        factory.setUsername("guest");
        factory.setPassword("guest");
        factory.setVirtualHost("/");
        factory.setRequestedHeartbeat(0);
        factory.setConnectionTimeout(3_000);
        factory.setHandshakeTimeout(5_000);
        factory.setAutomaticRecoveryEnabled(false);
        factory.setTopologyRecoveryEnabled(false);
        return factory.newConnection("t08-fault-driver");
    }

    private static void closeQuietly(Connection connection) {
        if (connection == null) {
            return;
        }
        try {
            connection.close(500);
        } catch (Exception ignored) {
            // The broker may already have been force-killed; nothing is left to close.
        }
    }

    private static List<Scenario> shuffledBalancedSchedule(int cycles, long seed) {
        List<Scenario> schedule = new ArrayList<>(cycles);
        for (int index = 0; index < cycles; index++) {
            schedule.add(Scenario.values()[index % Scenario.values().length]);
        }
        Collections.shuffle(schedule, new Random(seed));
        return schedule;
    }

    private static Path locateBrokerJar() {
        String configured = System.getProperty("mq.t08.broker.jar");
        Path jar = configured == null
                ? Path.of("..", "mq", "target", "mq-0.0.1-SNAPSHOT.jar")
                : Path.of(configured);
        jar = jar.toAbsolutePath().normalize();
        if (!Files.isRegularFile(jar)) {
            throw new IllegalStateException("packaged broker jar not found: " + jar
                    + " (package mq first or pass -Dmq.t08.broker.jar=...)");
        }
        return jar;
    }

    /**
     * The PowerShell runner passes a fresh unique run directory. When invoked directly, a fresh
     * unique child is allocated under {@code target/t08-fault-injection}. A runner-supplied
     * directory is accepted only while it contains at most the runner's own log/metadata files,
     * so existing driver evidence is never deleted or overwritten.
     */
    private static Path prepareResultDirectory(String runId) throws IOException {
        String configured = System.getProperty("mq.t08.result.dir");
        if (configured != null && !configured.isBlank()) {
            Path resultDir = Path.of(configured).toAbsolutePath().normalize();
            if (Files.exists(resultDir) && !Files.isDirectory(resultDir)) {
                throw new IllegalStateException("mq.t08.result.dir is not a directory: " + resultDir);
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
                        throw new IllegalStateException("refusing to reuse non-fresh T08 result directory "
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
                            throw new IllegalStateException("refusing non-empty T08 result directory "
                                    + resultDir + ": invocation.txt does not bind the current run " + runId);
                        }
                    }
                }
            }
            Files.createDirectories(resultDir);
            return resultDir;
        }
        Path base = Path.of("target", "t08-fault-injection").toAbsolutePath().normalize();
        Files.createDirectories(base);
        String name = "run-" + DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmssSSS'Z'")
                .withZone(ZoneOffset.UTC).format(Instant.now()) + "-"
                + UUID.randomUUID().toString().substring(0, 8);
        Path resultDir = base.resolve(name);
        Files.createDirectory(resultDir);
        return resultDir;
    }

    private static void writeCsvAndSummary(Path resultDir, long seed, int cycles, int forcedKills,
                                            List<CycleResult> results,
                                            List<DeliveryObservation> deliveries,
                                            List<ConfirmationObservation> confirmations,
                                            List<String> failures, String runId, String jarSha256)
            throws IOException {
        try (BufferedWriter out = Files.newBufferedWriter(resultDir.resolve("cycles.csv"), StandardCharsets.UTF_8)) {
            out.write("cycle,scenario,jitter_ms,attempted,confirmed,unconfirmed_recovered,pre_delivered,"
                    + "acked_sent,unacked_required,recovered,redelivered_flag_true,duplicate_deliveries,"
                    + "lost_confirmed,missing_unacked,missing_redelivered,unexpected_redelivered,"
                    + "unexpected_recovered,forced_exit_code,passed,failure\n");
            for (CycleResult r : results) {
                out.write(r.csv());
                out.newLine();
            }
        }
        try (BufferedWriter out = Files.newBufferedWriter(resultDir.resolve("deliveries.csv"), StandardCharsets.UTF_8)) {
            out.write("cycle,phase,message_id,broker_redelivered,delivery_tag\n");
            for (DeliveryObservation delivery : deliveries) {
                out.write(delivery.cycle + "," + delivery.phase + "," + delivery.id + ","
                        + delivery.redelivered + "," + delivery.deliveryTag + "\n");
            }
        }
        try (BufferedWriter out = Files.newBufferedWriter(resultDir.resolve("confirms.csv"), StandardCharsets.UTF_8)) {
            out.write("cycle,message_id,publisher_tag,confirmed\n");
            for (ConfirmationObservation confirmation : confirmations) {
                out.write(confirmation.cycle + "," + confirmation.id + "," + confirmation.tag + ","
                        + confirmation.confirmed + "\n");
            }
        }
        try (BufferedWriter out = Files.newBufferedWriter(resultDir.resolve("summary.txt"), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)) {
            out.write("T08 random forced-termination fault injection\n");
            out.write("run_id=" + runId + "\n");
            out.write("jar_sha256=" + jarSha256 + "\n");
            out.write("seed=" + seed + "\n");
            out.write("requested_cycles=" + cycles + "\n");
            out.write("completed_cycles=" + results.size() + "\n");
            out.write("experimental_forced_kills=" + forcedKills + "\n");
            out.write("all_cycles_passed=" + failures.isEmpty() + "\n");
            out.write("confirmed_publishes=" + results.stream().mapToInt(r -> r.confirmedCount).sum() + "\n");
            out.write("confirmed_lost=" + results.stream().mapToInt(r -> r.lostConfirmed).sum() + "\n");
            out.write("unacked_required_redelivery="
                    + results.stream().mapToInt(r -> r.unackedRequiredCount).sum() + "\n");
            out.write("unacked_missing=" + results.stream().mapToInt(r -> r.missingUnacked).sum() + "\n");
            out.write("unacked_missing_redelivered_flag="
                    + results.stream().mapToInt(r -> r.missingRedelivered).sum() + "\n");
            out.write("unexpected_redelivered_flag="
                    + results.stream().mapToInt(r -> r.unexpectedRedelivered).sum() + "\n");
            out.write("duplicate_deliveries_observed="
                    + results.stream().mapToInt(r -> r.duplicateDeliveries).sum() + "\n");
            out.write("redelivered_true_deliveries="
                    + results.stream().mapToInt(r -> r.redeliveredTrue).sum() + "\n");
            out.write("unconfirmed_messages_that_recovered="
                    + results.stream().mapToInt(r -> r.unconfirmedRecovered).sum() + "\n");
            out.write("scenario_counts=" + results.stream().collect(Collectors.groupingBy(
                    result -> result.scenario.name(), LinkedHashMap::new, Collectors.counting())) + "\n");
            out.write("inflight_publish_cycles=" + results.stream()
                    .filter(result -> result.scenario == Scenario.INFLIGHT_PUBLISH).count() + "\n");
            out.write("inflight_unconfirmed_cycles=" + results.stream()
                    .filter(result -> result.scenario == Scenario.INFLIGHT_PUBLISH
                            && result.attemptedCount > result.confirmedCount).count() + "\n");
            if (!failures.isEmpty()) {
                out.write("failures:\n");
                for (String failure : failures) {
                    out.write(failure + "\n");
                }
            }
        }
    }

    private static String sha256(Path file) throws IOException {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static final class ConfirmTracker implements ConfirmListener {
        private final Channel channel;
        private final ConcurrentHashMap<Long, String> attempts = new ConcurrentHashMap<>();
        private final Set<Long> acknowledgedTags = ConcurrentHashMap.newKeySet();
        private final Set<Long> nackedTags = ConcurrentHashMap.newKeySet();

        private ConfirmTracker(Channel channel) throws IOException {
            this.channel = channel;
            channel.addConfirmListener(this);
        }

        @Override
        public void handleAck(long deliveryTag, boolean multiple) {
            acknowledge(deliveryTag, multiple);
        }

        @Override
        public void handleNack(long deliveryTag, boolean multiple) {
            if (multiple) {
                attempts.keySet().stream().filter(tag -> tag <= deliveryTag).forEach(nackedTags::add);
            } else {
                nackedTags.add(deliveryTag);
            }
        }

        private void acknowledge(long deliveryTag, boolean multiple) {
            if (multiple) {
                attempts.keySet().stream().filter(tag -> tag <= deliveryTag).forEach(acknowledgedTags::add);
            } else {
                acknowledgedTags.add(deliveryTag);
            }
        }

        private Set<String> confirmedIds() {
            return acknowledgedTags.stream()
                    .map(attempts::get).filter(java.util.Objects::nonNull)
                    .collect(Collectors.toCollection(LinkedHashSet::new));
        }

        private void awaitConfirmedCount(int count, long timeoutMillis) throws InterruptedException {
            long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
            while (acknowledgedTags.size() < count) {
                if (System.nanoTime() >= deadline) {
                    fail("timed out waiting for " + count + " publisher confirms; received "
                            + acknowledgedTags + " nacks=" + nackedTags);
                }
                Thread.sleep(5);
            }
        }
    }

    private static final class CycleData {
        private final int cycle;
        private final Scenario scenario;
        private final Set<String> attemptedIds = new LinkedHashSet<>();
        private final Set<String> confirmedIds = new LinkedHashSet<>();
        private final Set<String> ackedSentIds = new LinkedHashSet<>();
        private final Set<String> unackedRequired = new LinkedHashSet<>();
        private final Set<String> expectedRedelivered = new LinkedHashSet<>();
        private final List<DeliveryObservation> beforeDeliveries = new ArrayList<>();
        private final List<String> failures = new ArrayList<>();
        private int attemptedCount;
        private int confirmedCount;
        private int recoveredCount;
        private int unconfirmedRecovered;
        private int redeliveredTrue;
        private int duplicateDeliveries;
        private int lostConfirmed;
        private int missingUnacked;
        private int missingRedelivered;
        private int unexpectedRedelivered;
        private int unexpectedRecovered;
        private int unackedRequiredCount;

        private CycleData(int cycle, Scenario scenario) {
            this.cycle = cycle;
            this.scenario = scenario;
        }

        private void analyze(List<DeliveryObservation> after, long expectedCountFromBroker) {
            unackedRequiredCount = unackedRequired.size();
            if (expectedCountFromBroker != after.size()) {
                failures.add("passive declare reported " + expectedCountFromBroker
                        + " ready messages but basic.get returned " + after.size());
            }
            Set<String> recoveredIds = new LinkedHashSet<>();
            Set<String> beforeIds = beforeDeliveries.stream().map(DeliveryObservation::id)
                    .collect(Collectors.toCollection(LinkedHashSet::new));
            int duplicateIdsWithinRecovery = 0;
            for (DeliveryObservation delivery : after) {
                if (!recoveredIds.add(delivery.id)) {
                    duplicateIdsWithinRecovery++;
                }
                redeliveredTrue += delivery.redelivered ? 1 : 0;
                if (beforeIds.contains(delivery.id)) {
                    duplicateDeliveries++;
                }
                if (!attemptedIds.contains(delivery.id)) {
                    unexpectedRecovered++;
                }
                if (!confirmedIds.contains(delivery.id)) {
                    unconfirmedRecovered++;
                }
                boolean shouldBeRedelivered = expectedRedelivered.contains(delivery.id);
                if (shouldBeRedelivered && !delivery.redelivered) {
                    missingRedelivered++;
                }
                if (!shouldBeRedelivered && delivery.redelivered) {
                    unexpectedRedelivered++;
                }
            }
            for (String id : beforeDeliveries.stream().map(DeliveryObservation::id).toList()) {
                if (!attemptedIds.contains(id)) {
                    failures.add("pre-crash delivery has an id that was not attempted: " + id);
                }
            }
            if (beforeDeliveries.stream().anyMatch(DeliveryObservation::redelivered)) {
                failures.add("a first delivery before the crash carried redelivered=true");
            }
            for (String id : confirmedIds) {
                if (!recoveredIds.contains(id) && !ackedSentIds.contains(id)) {
                    lostConfirmed++;
                    failures.add("confirmed message lost: " + id);
                }
            }
            for (String id : unackedRequired) {
                if (!recoveredIds.contains(id)) {
                    missingUnacked++;
                    failures.add("unacked message was not redelivered after restart: " + id);
                }
            }
            for (String id : recoveredIds) {
                if (!attemptedIds.contains(id)) {
                    failures.add("recovered unknown message id: " + id);
                }
            }
            if (duplicateIdsWithinRecovery > 0) {
                failures.add("one recovery pass delivered the same message id more than once: "
                        + duplicateIdsWithinRecovery);
            }
            if (missingRedelivered > 0) {
                failures.add("previously delivered messages recovered with redelivered=false: "
                        + missingRedelivered);
            }
            if (unexpectedRedelivered > 0) {
                failures.add("never-delivered messages recovered with redelivered=true: "
                        + unexpectedRedelivered);
            }
            if (unexpectedRecovered > 0) {
                failures.add("recovered messages whose payload id was never attempted: " + unexpectedRecovered);
            }
        }

        private CycleResult result(int exitCode, int jitterMillis) {
            return new CycleResult(cycle, scenario, jitterMillis, attemptedCount, confirmedCount,
                    unconfirmedRecovered, beforeDeliveries.size(), ackedSentIds.size(), unackedRequiredCount,
                    recoveredCount, redeliveredTrue, duplicateDeliveries, lostConfirmed, missingUnacked,
                    missingRedelivered, unexpectedRedelivered, unexpectedRecovered, exitCode,
                    failures.isEmpty(), String.join("; ", failures));
        }
    }

    private record CycleResult(int cycle, Scenario scenario, int jitterMillis, int attemptedCount,
                               int confirmedCount, int unconfirmedRecovered, int beforeDelivered,
                               int ackedSent, int unackedRequiredCount, int recoveredCount,
                               int redeliveredTrue, int duplicateDeliveries, int lostConfirmed,
                               int missingUnacked, int missingRedelivered, int unexpectedRedelivered,
                               int unexpectedRecovered, int exitCode, boolean passed, String failure) {
        private String csv() {
            return String.join(",", Integer.toString(cycle), scenario.name(), Integer.toString(jitterMillis),
                    Integer.toString(attemptedCount), Integer.toString(confirmedCount),
                    Integer.toString(unconfirmedRecovered), Integer.toString(beforeDelivered),
                    Integer.toString(ackedSent), Integer.toString(unackedRequiredCount),
                    Integer.toString(recoveredCount), Integer.toString(redeliveredTrue),
                    Integer.toString(duplicateDeliveries), Integer.toString(lostConfirmed),
                    Integer.toString(missingUnacked), Integer.toString(missingRedelivered),
                    Integer.toString(unexpectedRedelivered), Integer.toString(unexpectedRecovered),
                    Integer.toString(exitCode), Boolean.toString(passed), "\"" + failure.replace("\"", "\"\"") + "\"");
        }
    }

    private record DeliveryObservation(int cycle, String phase, String id, boolean redelivered,
                                       long deliveryTag) {
    }

    private record ConfirmationObservation(int cycle, String id, long tag, boolean confirmed) {
    }

    private static final class BrokerProcess {
        private final Process process;
        private final int port;

        private BrokerProcess(Process process, int port) {
            this.process = process;
            this.port = port;
        }

        private static BrokerProcess start(Path jar, Path storage, Path log) throws Exception {
            int port = freePort();
            Path javaExecutable = Path.of(System.getProperty("java.home"), "bin",
                    System.getProperty("os.name").toLowerCase(java.util.Locale.ROOT).contains("win")
                            ? "java.exe" : "java");
            ProcessBuilder builder = new ProcessBuilder(javaExecutable.toString(), "-Xmx256m", "-XX:+UseSerialGC",
                    "-Dfile.encoding=UTF-8", "-jar", jar.toString(),
                    "--mq.amqp.host=127.0.0.1",
                    "--mq.amqp.port=" + port,
                    "--mq.amqp.storage-directory=" + storage,
                    "--mq.amqp.heartbeat=0",
                    "--spring.main.banner-mode=off",
                    "--logging.level.root=WARN");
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

        private int port() {
            return port;
        }

        private boolean isAlive() {
            return process.isAlive();
        }

        /** Real OS-level forced termination (TerminateProcess on Windows), then wait for exit. */
        private int forceKill() throws Exception {
            if (!process.isAlive()) {
                throw new AssertionError("broker exited before the requested force-kill with code "
                        + process.exitValue() + "; the cycle cannot be counted as an injected kill");
            }
            process.destroyForcibly();
            if (!process.waitFor(15, TimeUnit.SECONDS)) {
                throw new IOException("force-killed broker did not exit within 15s");
            }
            if (process.isAlive()) {
                throw new IOException("force-killed broker is still alive");
            }
            return process.exitValue();
        }

        private void close() {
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
