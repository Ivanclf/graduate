import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.AMQP.Queue.DeclareOk;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Locale;

/**
 * Read-only readiness probe for a durable AMQP queue.
 *
 * It uses the ordinary RabbitMQ Java client and asks the broker, with queue.declare(passive),
 * how many messages are ready. It changes no queue, message, or acknowledgement state.
 * This is experiment tooling, not a production client and not a performance measurement.
 */
public final class AmqpRecoveryProbe {
    private AmqpRecoveryProbe() {}

    public static void main(String[] args) {
        if (args.length != 8) {
            System.err.println("usage: AmqpRecoveryProbe host port user password queue expected timeoutMs sentinel");
            System.exit(64);
        }
        String host = args[0];
        int port = Integer.parseInt(args[1]);
        String user = args[2];
        String password = args[3];
        String queue = args[4];
        int expected = Integer.parseInt(args[5]);
        long timeoutMs = Long.parseLong(args[6]);
        String sentinel = args[7];
        long start = System.nanoTime();
        long deadline = start + timeoutMs * 1_000_000L;
        int attempts = 0;
        int lastObserved = -1;
        String lastError = "none";
        try {
            System.out.println("PROBE_KIND=amqp");
            System.out.flush();
            if (!sentinel.equals("-")) {
                Path path = Path.of(sentinel);
                if (path.getParent() != null) {
                    Files.createDirectories(path.getParent());
                }
                Files.writeString(path, "started\n", StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            }
            ConnectionFactory factory = new ConnectionFactory();
            factory.setHost(host);
            factory.setPort(port);
            factory.setUsername(user);
            factory.setPassword(password);
            factory.setRequestedHeartbeat(0);
            factory.setAutomaticRecoveryEnabled(false);
            factory.setTopologyRecoveryEnabled(false);
            factory.setConnectionTimeout(800);
            factory.setHandshakeTimeout(1500);
            factory.setShutdownTimeout(1000);

            while (System.nanoTime() < deadline) {
                attempts++;
                try (Connection connection = factory.newConnection("t11-recovery-probe");
                     Channel channel = connection.createChannel()) {
                    DeclareOk declaration = channel.queueDeclarePassive(queue);
                    lastObserved = declaration.getMessageCount();
                    if (lastObserved == expected) {
                        markReady(sentinel, "ready");
                        long elapsed = (System.nanoTime() - start) / 1_000_000L;
                        System.out.printf(Locale.ROOT,
                                "status=ready expected=%d observed=%d attempts=%d elapsed_probe_ms=%d%n",
                                expected, lastObserved, attempts, elapsed);
                        System.out.flush();
                        return;
                    }
                } catch (Exception failure) {
                    lastError = failure.getClass().getSimpleName() + ": "
                            + String.valueOf(failure.getMessage()).replaceAll("[\\r\\n]+", " ");
                }
                Thread.sleep(25);
            }

            long elapsed = (System.nanoTime() - start) / 1_000_000L;
            markReady(sentinel, "timeout");
            System.out.printf(Locale.ROOT,
                    "status=timeout expected=%d observed=%d attempts=%d elapsed_probe_ms=%d last_error=%s%n",
                    expected, lastObserved, attempts, elapsed, lastError);
            System.exit(2);
        } catch (Exception unexpected) {
            long elapsed = (System.nanoTime() - start) / 1_000_000L;
            System.err.println("probe setup failure: " + unexpected);
            System.out.printf(Locale.ROOT,
                    "status=timeout expected=%d observed=%d attempts=%d elapsed_probe_ms=%d last_error=setup%n",
                    expected, lastObserved, attempts, elapsed);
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
