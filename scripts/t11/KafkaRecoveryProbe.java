import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

/**
 * Read-only readiness probe for a single-partition Kafka topic.
 *
 * Uses the official kafka-clients already present in the Apache Kafka image. It reads
 * beginning/end offsets only; it never joins a consumer group, commits, or consumes records.
 * This is experiment tooling, not a production client and not a performance measurement.
 */
public final class KafkaRecoveryProbe {
    private KafkaRecoveryProbe() {}

    public static void main(String[] args) {
        if (args.length != 5) {
            System.err.println("usage: KafkaRecoveryProbe bootstrap topic expected timeoutMs sentinel");
            System.exit(64);
        }
        String bootstrap = args[0];
        String topic = args[1];
        long expected = Long.parseLong(args[2]);
        long timeoutMs = Long.parseLong(args[3]);
        String sentinel = args[4];
        long start = System.nanoTime();
        long deadline = start + timeoutMs * 1_000_000L;
        int attempts = 0;
        long lastBeginning = -1;
        long lastEnd = -1;
        String lastError = "none";
        TopicPartition partition = new TopicPartition(topic, 0);
        try {
            System.out.println("PROBE_KIND=kafka");
            System.out.flush();
            if (!sentinel.equals("-")) {
                Path path = Path.of(sentinel);
                if (path.getParent() != null) {
                    Files.createDirectories(path.getParent());
                }
                Files.writeString(path, "started\n", StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            }
            Properties properties = new Properties();
            properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                    "org.apache.kafka.common.serialization.ByteArrayDeserializer");
            properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                    "org.apache.kafka.common.serialization.ByteArrayDeserializer");
            properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
            properties.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "1000");
            properties.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "1500");
            properties.put(ConsumerConfig.RECONNECT_BACKOFF_MS_CONFIG, "50");
            properties.put(ConsumerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, "200");
            properties.put(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG, "50");
            properties.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, "200");

            try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
                while (System.nanoTime() < deadline) {
                    attempts++;
                    try {
                        List<TopicPartition> partitions = List.of(partition);
                        Map<TopicPartition, Long> beginnings = consumer.beginningOffsets(partitions, Duration.ofMillis(800));
                        Map<TopicPartition, Long> ends = consumer.endOffsets(partitions, Duration.ofMillis(800));
                        lastBeginning = beginnings.getOrDefault(partition, -1L);
                        lastEnd = ends.getOrDefault(partition, -1L);
                        if (lastBeginning == 0L && lastEnd == expected) {
                            markReady(sentinel, "ready");
                            long elapsed = (System.nanoTime() - start) / 1_000_000L;
                            System.out.printf(Locale.ROOT,
                                    "status=ready expected=%d observed=%d beginning=%d end=%d attempts=%d elapsed_probe_ms=%d%n",
                                    expected, lastEnd, lastBeginning, lastEnd, attempts, elapsed);
                            System.out.flush();
                            return;
                        }
                    } catch (Exception failure) {
                        lastError = failure.getClass().getSimpleName() + ": "
                                + String.valueOf(failure.getMessage()).replaceAll("[\\r\\n]+", " ");
                    }
                    Thread.sleep(25);
                }
            }

            long elapsed = (System.nanoTime() - start) / 1_000_000L;
            markReady(sentinel, "timeout");
            System.out.printf(Locale.ROOT,
                    "status=timeout expected=%d observed=%d beginning=%d attempts=%d elapsed_probe_ms=%d last_error=%s%n",
                    expected, lastEnd, lastBeginning, attempts, elapsed, lastError);
            System.exit(2);
        } catch (Exception unexpected) {
            long elapsed = (System.nanoTime() - start) / 1_000_000L;
            System.err.println("probe setup failure: " + unexpected);
            System.out.printf(Locale.ROOT,
                    "status=timeout expected=%d observed=%d beginning=%d attempts=%d elapsed_probe_ms=%d last_error=setup%n",
                    expected, lastEnd, lastBeginning, attempts, elapsed);
            System.exit(3);
        }
    }

    private static void markReady(String sentinel, String state) {
        if (sentinel.equals("-") || !"ready".equals(state)) {
            return;
        }
        try {
            // A separate marker avoids racing the host's read of the started sentinel on a
            // Windows bind mount. The host only tests this file's existence, never its contents.
            Files.writeString(Path.of(sentinel + ".ready"), "ready\n", StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (Exception ignored) {
            // The stdout status remains authoritative; the host will report the process timeout.
        }
    }
}
