package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicAck;
import com.project.mq.protocol.AmqpCommand.BasicCancel;
import com.project.mq.protocol.AmqpCommand.BasicCancelOk;
import com.project.mq.protocol.AmqpCommand.BasicConsume;
import com.project.mq.protocol.AmqpCommand.BasicConsumeOk;
import com.project.mq.protocol.AmqpCommand.BasicDeliver;
import com.project.mq.protocol.AmqpCommand.BasicGet;
import com.project.mq.protocol.AmqpCommand.BasicGetEmpty;
import com.project.mq.protocol.AmqpCommand.BasicGetOk;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.BasicQos;
import com.project.mq.protocol.AmqpCommand.BasicQosOk;
import com.project.mq.protocol.AmqpCommand.ChannelOpen;
import com.project.mq.protocol.AmqpCommand.ChannelOpenOk;
import com.project.mq.protocol.AmqpCommand.ConfirmSelect;
import com.project.mq.protocol.AmqpCommand.ConfirmSelectOk;
import com.project.mq.protocol.AmqpCommand.ConnectionClose;
import com.project.mq.protocol.AmqpCommand.ConnectionOpen;
import com.project.mq.protocol.AmqpCommand.ConnectionOpenOk;
import com.project.mq.protocol.AmqpCommand.ConnectionStartOk;
import com.project.mq.protocol.AmqpCommand.ConnectionTune;
import com.project.mq.protocol.AmqpCommand.ConnectionTuneOk;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.QueueDeclareOk;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameEncoder;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpMethod;
import com.project.mq.protocol.AmqpProtocolHeader;
import io.netty.buffer.ByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Files;
import com.project.mq.storage.LogStore;
import java.util.ArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T09 acceptance over real loopback TCP/NIO sockets. Unlike EmbeddedChannel, these
 * tests go through Netty auto-read: extra publishes remain in the kernel/Netty input
 * path without reaching broker accounting until the low watermark resumes reads.
 */
@ExtendWith(OutputCaptureExtension.class)
class BackpressureTcpIntegrationTest {

    private static final byte[] PLAIN_GUEST = new byte[]{
            0x00, 'g', 'u', 'e', 's', 't', 0x00, 'g', 'u', 'e', 's', 't'
    };

    @TempDir
    Path tempDir;

    @Test
    void slowFragmentedPushLeavesOtherQueueAndControlFramesLive() throws Exception {
        for (int round = 0; round < 3; round++) {
            var config = properties();
            config.setReuseInboundBody(Boolean.getBoolean("mq.bodyProbe"));
            config.setDirectBodyEncoding(Boolean.getBoolean("mq.bodyProbe"));
            var server = new AmqpServer(config);
            server.start();
            try (var hot = WireClient.connect(server.boundPort(), 0, AmqpConstants.FRAME_MIN_SIZE);
                 var other = WireClient.connect(server.boundPort(), 0)) {
                hot.openChannel(1);
                other.openChannel(1);
                other.declareQueue("hot", false);
                other.declareQueue("other", false);
                other.confirmSelect();
                int total = 256;
                for (int i = 1; i <= total; i++) {
                    other.publish("hot", 16384, false);
                    if (i % 32 == 0) {
                        for (int tag = i - 31; tag <= i; tag++) {
                            assertEquals(new BasicAck(1, tag, false), other.readCommand(5000));
                        }
                    }
                }
                for (int i = 1; i <= 32; i++) {
                    other.publish("other", 128, false);
                    assertEquals(new BasicAck(1, total + i, false), other.readCommand(5000));
                }
                long[] controls = new long[32], pulls = new long[32];
                long start = System.nanoTime();
                hot.consume("hot", "slow");
                // Leave the hot socket unread while a second connection issues control and get.
                for (int i = 0; i < controls.length; i++) {
                    long begin = System.nanoTime();
                    other.qos(1);
                    long middle = System.nanoTime();
                    controls[i] = middle - begin;
                    other.getNoAck("other", 128);
                    pulls[i] = System.nanoTime() - middle;
                }
                for (int i = 1; i <= total; i++) {
                    assertEquals(i, hot.readDelivery(16384).deliveryTag());
                }
                long elapsed = System.nanoTime() - start;
                hot.send(new BasicAck(1, total, true));
                hot.qos(1);
                Arrays.sort(controls);
                Arrays.sort(pulls);
                System.out.printf(java.util.Locale.ROOT,
                        "PUSH round=%d rate=%.1f qos99=%.3f get99=%.3f%n",
                        round, total * 1e9 / elapsed, controls[31] / 1e6, pulls[31] / 1e6);
            } finally {
                server.stop();
            }
        }
    }

    private static LogStore liveStore(AmqpServer server) throws Exception {
        var field = AmqpServer.class.getDeclaredField("logStore");
        field.setAccessible(true);
        return (LogStore) field.get(server);
    }

    @Test
    void groupedConfirmsRespectWireBytesRoutesReturnTimerAndFailedCheckpoint() throws Exception {
        var config = properties();
        config.setStorageDirectory(tempDir.resolve("group"));
        config.setConfirmBatchCount(3);
        config.setConfirmBatchBytes(2 * (128 + contentHeader(128, true).length + 16));
        config.setConfirmBatchWait(Duration.ofMillis(500));
        config.setMultipleConfirms(true);
        var server = new AmqpServer(config);
        server.start();
        try (var client = WireClient.connect(server.boundPort(), 0)) {
            client.openChannel(1);
            client.declareQueue("a", true);
            client.declareQueue("b", true);
            client.confirmSelect();
            Path a = liveStore(server).queueDirectory("a");
            client.publish("a", 128, true);
            client.publish("a", 128, true);
            assertEquals(new BasicAck(1, 2, true), client.readCommand(400));
            assertEquals(2, ByteBuffer.wrap(Files.readAllBytes(a.resolve("durable-end.checkpoint"))).getLong(8));
            client.publish("a", 64, true);
            client.publish("b", 64, true);
            client.send(new BasicPublish(1, 0, "", "missing", true, false));
            client.writeFrame(new AmqpFrame(AmqpFrameType.HEADER, 1, contentHeader(0, true)));
            assertEquals(new BasicAck(1, 3, false), client.readCommand(5000));
            assertEquals(new BasicAck(1, 4, false), client.readCommand(5000));
            assertInstanceOf(AmqpCommand.BasicReturn.class, client.readCommand(5000));
            client.readContent(0);
            assertEquals(new BasicAck(1, 5, false), client.readCommand(5000));
            for (int i = 0; i < 3; i++) client.publish("a", 1, true);
            assertEquals(new BasicAck(1, 8, true), client.readCommand(5000));
            client.publish("a", 1, true);
            assertEquals(new BasicAck(1, 9, false), client.readCommand(5000));
            Files.createDirectory(a.resolve("durable-end.checkpoint.tmp"));
            client.publish("a", 128, true);
            client.publish("a", 128, true);
            client.publish("b", 1, true);
            assertInstanceOf(ConnectionClose.class, client.readCommand(5000));
            assertEquals(7, ByteBuffer.wrap(Files.readAllBytes(a.resolve("durable-end.checkpoint"))).getLong(8));
        } finally {
            server.stop();
        }
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "mq.flowProbe", matches = "true")
    void compareBodyAndConsumerPaths() throws Exception {
        String[] cases = {"publish", "pull", "push", "end"};
        for (int round = -1; round < 3; round++) {
            for (String path : cases) {
                int variants = switch (path) {
                    case "end" -> 4;
                    case "push" -> 4;
                    default -> 2;
                };
                for (int i = 0; i < variants; i++) {
                    flow(round, path, Math.floorMod(i + round, variants));
                }
            }
        }
    }

    private void flow(int round, String path, int mode) throws Exception {
        boolean end = path.equals("end"), publish = path.equals("publish"), pull = path.equals("pull");
        boolean push = path.equals("push");
        int prefetch = push && mode == 1 ? 1 : 16;
        int count = 96, size = 16384;
        var config = properties();
        config.setReuseInboundBody((publish || end) && (mode & 1) != 0);
        config.setDirectBodyEncoding(end ? mode >= 2 : pull && mode == 1);
        config.setDeliveryBatchCount(push && mode == 2 ? 1 : 16);
        config.setStorageDirectory(Files.createTempDirectory(tempDir, "flow"));
        var server = new AmqpServer(config);
        server.start();
        try (var producer = WireClient.connect(server.boundPort(), 0);
             var consumer = WireClient.connect(server.boundPort(), 0, AmqpConstants.FRAME_MIN_SIZE)) {
            producer.openChannel(1);
            consumer.openChannel(1);
            producer.declareQueue("flow", true);
            producer.confirmSelect();
            consumer.qos(prefetch);
            var log = liveStore(server).openQueue("flow");
            byte[] method = wire(AmqpCommandCodec.encode(new BasicPublish(1, 0, "", "flow", false, false)));
            byte[] header = wire(new AmqpFrame(AmqpFrameType.HEADER, 1, contentHeader(size, true)));
            byte[] expected = new byte[size];
            new java.util.Random(42).nextBytes(expected);
            byte[] body = wire(new AmqpFrame(AmqpFrameType.BODY, 1, expected));
            if (push || pull) {
                for (int i = 0; i < count; i++) producer.publishChecked(method, header, body, i);
            }
            if (end) consumer.consume("flow", "c");
            var os = (com.sun.management.OperatingSystemMXBean) java.lang.management.ManagementFactory
                    .getOperatingSystemMXBean();
            var collectors = java.lang.management.ManagementFactory.getGarbageCollectorMXBeans();
            var memory = java.lang.management.ManagementFactory.getMemoryMXBean();
            var direct = java.lang.management.ManagementFactory.getPlatformMXBeans(
                    java.lang.management.BufferPoolMXBean.class).stream()
                    .filter(pool -> pool.getName().equals("direct")).findFirst().orElseThrow();
            long[] latency = new long[count];
            long bytes = log.appendedBytes() + log.checkpointBytes();
            long gc = collectors.stream().mapToLong(c -> c.getCollectionCount()).sum();
            long cpu = os.getProcessCpuTime();
            long start = System.nanoTime();
            if (push) consumer.consume("flow", "c");
            for (int i = 0; i < count; i++) {
                long t = System.nanoTime();
                if (end || publish) producer.publishChecked(method, header, body, i);
                if (!publish) {
                    if (pull) {
                        consumer.send(new BasicGet(1, 0, "flow", false));
                        assertEquals(i + 1, consumer.readCommand(BasicGetOk.class, 5000).deliveryTag());
                    } else {
                        assertEquals(i + 1, consumer.readCommand(BasicDeliver.class, 5000).deliveryTag());
                    }
                    ByteBuffer.wrap(expected).putInt(i);
                    consumer.readContent(size, expected);
                    if (!push || mode == 3 || (i + 1) % prefetch == 0) consumer.send(new BasicAck(1, i + 1, true));
                }
                latency[i] = System.nanoTime() - t;
            }
            if (!publish) consumer.qos(prefetch);
            long elapsed = System.nanoTime() - start;
            cpu = os.getProcessCpuTime() - cpu;
            gc = collectors.stream().mapToLong(c -> c.getCollectionCount()).sum() - gc;
            bytes = log.appendedBytes() + log.checkpointBytes() - bytes;
            if (end || publish) bytes += count * Files.size(liveStore(server).queueDirectory("flow")
                    .resolve("durable-end.checkpoint"));
            assertTrue(bytes > 0);
            Arrays.sort(latency);
            System.out.printf("FLOW %d,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d%n",
                    round, path, mode, count, size, elapsed, Arrays.stream(latency).sum(),
                    latency[47], latency[91], latency[95], cpu, gc, memory.getHeapMemoryUsage().getUsed(),
                    direct.getMemoryUsed(), bytes, prefetch);
        } finally {
            server.stop();
        }
        try (var store = new LogStore(config.getStorageDirectory(), config.logConfig())) {
            var log = store.openQueue("flow");
            assertEquals(count, log.nextSequence());
            for (int i = 0; i < count; i++) {
                assertEquals(!publish, log.isAcknowledged(i));
                if (publish) assertEquals(i, ByteBuffer.wrap(log.read(i).orElseThrow()
                        .content().frames().getLast().payload()).getInt());
            }
        }
    }

    private record Sample(long start, long end, long[] latency, int replies) {}

    private static Sample produce(int port, int id, int window, int count, CyclicBarrier barrier) throws Exception {
        try (var client = WireClient.connect(port, 0)) {
            client.openChannel(1);
            client.declareQueue("shared", true);
            client.confirmSelect();
            byte[] method = wire(AmqpCommandCodec.encode(new BasicPublish(1, 0, "", "shared", false, false)));
            byte[] header = wire(new AmqpFrame(AmqpFrameType.HEADER, 1, contentHeader(1024, true)));
            byte[] body = wire(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[1024]));
            long[] times = new long[count];
            barrier.await(10, TimeUnit.SECONDS);
            long start = System.nanoTime();
            int sent = 0, done = 0, replies = 0;
            while (done < count) {
                while (sent < count && sent - done < window) {
                    ByteBuffer.wrap(body).putInt(7, id).putInt(11, sent);
                    times[sent++] = System.nanoTime();
                    client.out.write(method);
                    client.out.write(header);
                    client.out.write(body);
                }
                client.out.flush();
                BasicAck ack = client.readCommand(BasicAck.class, 5000);
                long now = System.nanoTime();
                assertTrue(ack.deliveryTag() > done && ack.deliveryTag() <= sent);
                if (!ack.multiple()) assertEquals(done + 1, ack.deliveryTag());
                replies++;
                while (done < ack.deliveryTag()) {
                    times[done] = now - times[done];
                    done++;
                }
            }
            return new Sample(start, System.nanoTime(), times, replies);
        }
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "mq.windowProbe", matches = "true")
    void compareConfirmWindows() throws Exception {
        for (int round = 0; round < 3; round++) {
            for (int producers : new int[]{1, 4}) {
                for (int window : new int[]{1, 16}) {
                    for (int mode = 0; mode < 3; mode++) {
                        runWindow(round, producers, window, (mode + round) % 3);
                    }
                }
            }
        }
    }

    private void runWindow(int round, int producers, int window, int mode) throws Exception {
        var config = properties();
        config.setStorageDirectory(Files.createTempDirectory(tempDir, "window"));
        config.setConfirmBatchCount(mode == 0 ? 1 : 16);
        config.setMultipleConfirms(mode == 2);
        int count = 96;
        var server = new AmqpServer(config);
        server.start();
        var os = (com.sun.management.OperatingSystemMXBean) java.lang.management.ManagementFactory
                .getOperatingSystemMXBean();
        var collectors = java.lang.management.ManagementFactory.getGarbageCollectorMXBeans();
        var memory = java.lang.management.ManagementFactory.getMemoryMXBean();
        long[] begin = new long[2];
        var barrier = new CyclicBarrier(producers, () -> {
            begin[0] = collectors.stream().mapToLong(c -> c.getCollectionCount()).sum();
            begin[1] = os.getProcessCpuTime();
        });
        long cpu, gc, heap;
        var samples = new ArrayList<Sample>();
        try (var executor = Executors.newFixedThreadPool(producers)) {
            var tasks = new ArrayList<Future<Sample>>();
            for (int i = 0; i < producers; i++) {
                int id = i;
                tasks.add(executor.submit(() -> produce(server.boundPort(), id, window, count, barrier)));
            }
            for (var task : tasks) samples.add(task.get());
            cpu = os.getProcessCpuTime() - begin[1];
            gc = collectors.stream().mapToLong(c -> c.getCollectionCount()).sum() - begin[0];
            heap = memory.getHeapMemoryUsage().getUsed();
            Path checkpoint = liveStore(server).queueDirectory("shared").resolve("durable-end.checkpoint");
            assertEquals(count * producers, ByteBuffer.wrap(Files.readAllBytes(checkpoint)).getLong(8));
        } finally {
            server.stop();
        }
        try (var store = new LogStore(config.getStorageDirectory(), config.logConfig())) {
            var log = store.openQueue("shared");
            assertEquals(count * producers, log.nextSequence());
            int[] expected = new int[producers];
            for (long i = 0; i < log.nextSequence(); i++) {
                var body = ByteBuffer.wrap(log.read(i).orElseThrow().content().frames().getLast().payload());
                assertEquals(expected[body.getInt()]++, body.getInt());
            }
            for (int n : expected) assertEquals(count, n);
            System.out.printf("WINDOW round=%d p=%d w=%d mode=%d replies=%d logBytes=%d cpuNsPerMsg=%d gc=%d heap=%d ",
                    round, producers, window, mode, samples.stream().mapToInt(Sample::replies).sum(),
                    store.retainedLogBytes(), cpu / (count * producers), gc, heap);
            report(samples.stream().flatMapToLong(s -> Arrays.stream(s.latency())).sorted().toArray(),
                    samples.stream().mapToLong(Sample::end).max().orElseThrow()
                            - samples.stream().mapToLong(Sample::start).min().orElseThrow());
        }
    }

    private static void report(long[] ns, long duration) {
        int n = ns.length;
        System.out.printf(java.util.Locale.ROOT, "n=%d rate=%.1f avg=%.3f p50=%.3f p95=%.3f p99=%.3f max=%.3f%n",
                n, n * 1e9 / duration, Arrays.stream(ns).average().orElseThrow() / 1e6,
                ns[(n - 1) / 2] / 1e6, ns[(int) Math.ceil(n * .95) - 1] / 1e6,
                ns[(int) Math.ceil(n * .99) - 1] / 1e6, ns[n - 1] / 1e6);
    }

    @Test
    void heartbeatTimeoutDoesNotTransferQueuedCommandsToTheNextConnection() throws Exception {
        AmqpServerProperties config = properties();
        config.setStorageDirectory(tempDir.resolve("expiry"));
        config.setHeartbeat(1);
        AmqpServer server = new AmqpServer(config);
        server.start();
        try (WireClient first = WireClient.connect(server.boundPort(), 1)) {
            first.openChannel(1);
            first.declareQueue("expiry", true);
            first.confirmSelect();
            var field = AmqpServer.class.getDeclaredField("logStore");
            field.setAccessible(true);
            var log = ((com.project.mq.storage.LogStore) field.get(server)).openQueue("expiry");
            synchronized (log) {
                first.publish("expiry", 512, true);
                first.publish("expiry", 256, true);
                assertThrows(EOFException.class, () -> first.readCommand(5000));
            }
            try (WireClient next = WireClient.connect(server.boundPort(), 0)) {
                next.openChannel(1);
                next.declareQueue("expiry", true);
                next.getNoAck("expiry", 512);
                next.send(new BasicGet(1, 0, "expiry", true));
                next.readCommand(BasicGetEmpty.class, 5000);
                next.confirmSelect();
                next.publish("expiry", 64, true);
                assertEquals(1, next.readCommand(BasicAck.class, 5000).deliveryTag());
            }
        } finally {
            server.stop();
        }
    }

    @Test
    void stalledAppendLeavesNetworkHeartbeatAndMemoryQueueLive() throws Exception {
        AmqpServerProperties config = properties();
        config.setStorageDirectory(tempDir.resolve("stalled"));
        config.setHeartbeat(1);
        AmqpServer server = new AmqpServer(config);
        server.start();
        try (WireClient disk = WireClient.connect(server.boundPort(), 1);
             WireClient memory = WireClient.connect(server.boundPort(), 0)) {
            disk.openChannel(1);
            memory.openChannel(1);
            disk.declareQueue("slow", true);
            disk.confirmSelect();
            memory.declareQueue("fast", false);
            memory.confirmSelect();
            var field = AmqpServer.class.getDeclaredField("logStore");
            field.setAccessible(true);
            var log = ((com.project.mq.storage.LogStore) field.get(server)).openQueue("slow");
            long[] samples = new long[100];
            synchronized (log) {
                disk.publish("slow", 512, true);
                disk.publish("slow", 512, true);
                var threads = java.lang.management.ManagementFactory.getThreadMXBean();
                awaitCondition(() -> Arrays.stream(threads.dumpAllThreads(false, false))
                        .anyMatch(t -> t.getThreadName().startsWith("mq-storage")
                                && t.getLockInfo() != null
                                && t.getLockInfo().getIdentityHashCode() == System.identityHashCode(log)),
                        "append did not reach the storage worker");
                for (int i = 0; i < samples.length; i++) {
                    long start = System.nanoTime();
                    memory.publish("fast", 512, false);
                    assertEquals(i + 1, memory.readCommand(BasicAck.class, 1000).deliveryTag());
                    samples[i] = System.nanoTime() - start;
                }
                disk.socket.setSoTimeout(1500);
                assertEquals(AmqpConstants.FRAME_HEARTBEAT, disk.readOneWireFrame().type);
                Arrays.sort(samples);
                System.out.printf("stalled TCP n=100 p50=%d p95=%d p99=%d ns heartbeat=ok%n",
                        samples[49], samples[94], samples[98]);
            }
            assertEquals(1, disk.readCommand(BasicAck.class, 5000).deliveryTag());
            assertEquals(2, disk.readCommand(BasicAck.class, 5000).deliveryTag());
        } finally {
            server.stop();
        }
    }

    @Test
    void memoryPressureStopsRealTcpProducerSurvivesPauseThenResumesAndConfirmsAfterDrain() throws Exception {
        AmqpServerProperties properties = properties();
        properties.setMemoryHighWatermarkBytes(5_000);
        properties.setMemoryLowWatermarkBytes(1_500);
        properties.setHeartbeat(1);
        AmqpServer server = new AmqpServer(properties);
        server.start();
        try (WireClient producer = WireClient.connect(server.boundPort(), 1);
             WireClient consumer = WireClient.connect(server.boundPort(), 0)) {
            producer.openChannel(1);
            consumer.openChannel(1);
            producer.declareQueue("t09.memory", false);
            producer.confirmSelect();

            int bodySize = 512;
            long accountedPerMessage = 128 + 14 + bodySize;
            int accepted = 0;
            while (!server.resourceSnapshot().backpressured() && accepted < 50) {
                producer.publish("t09.memory", bodySize, false);
                BasicAck confirm = producer.readCommand(BasicAck.class, 5_000);
                accepted++;
                assertEquals(accepted, confirm.deliveryTag());
            }
            assertTrue(accepted < 50, "the finite high watermark must engage");
            BrokerResourceSnapshot high = server.resourceSnapshot();
            assertTrue(high.backpressured());
            assertTrue(high.retainedBytes() >= 5_000);
            assertEquals(accepted, high.retainedMessages());
            assertEquals(1, high.pausedConnections(), "only the producer connection loses auto-read");
            assertTrue(high.peakRetainedBytes() >= 5_000
                            && high.peakRetainedBytes() <= 5_000 + accountedPerMessage,
                    "one overshooting completed message is the documented in-read bound");
            assertTrue(high.heapCommittedBytes() > 0);
            assertTrue(high.heapUsedBytes() >= 0);

            int extra = 3;
            for (int index = 0; index < extra; index++) {
                producer.publish("t09.memory", bodySize, false);
            }
            assertThrows(SocketTimeoutException.class, () -> producer.readCommand(AmqpCommand.class, 700),
                    "the paused TCP reader must not reach more publishes or emit their confirms");
            Thread.sleep(2_300);
            assertEquals(2, server.activeConnections(),
                    "the deliberately paused connection must not expire for missed inbound heartbeats");
            BrokerResourceSnapshot stillPaused = server.resourceSnapshot();
            assertTrue(stillPaused.backpressured());
            assertEquals(accepted, stillPaused.retainedMessages());
            assertEquals(1, stillPaused.pausedConnections());

            for (int index = 0; index < accepted; index++) {
                consumer.getNoAck("t09.memory", bodySize);
            }
            for (int index = 0; index < extra; index++) {
                BasicAck confirm = producer.readCommand(BasicAck.class, 5_000);
                assertEquals(accepted + index + 1, confirm.deliveryTag(),
                        "buffered publishes resume in order after the low watermark");
            }
            awaitCondition(() -> server.resourceSnapshot().retainedMessages() == extra,
                    "resumed buffered publishes were not admitted");
            for (int index = 0; index < extra; index++) {
                consumer.getNoAck("t09.memory", bodySize);
            }
            awaitCondition(() -> server.resourceSnapshot().retainedMessages() == 0
                    && server.resourceSnapshot().storageBytes() == 0, "write completion and reclamation timed out");
            BrokerResourceSnapshot drained = server.resourceSnapshot();
            assertEquals(0, drained.retainedBytes());
            assertEquals(0, drained.retainedMessages());
            assertEquals(0, drained.deliveryOutstandingBytes());
            assertFalse(drained.backpressured());
            assertEquals(0, drained.pausedConnections());
            assertTrue(drained.pressureEntries() >= 1);
            assertTrue(drained.pressureExits() >= 1);
            assertEquals(high.peakRetainedBytes(), drained.peakRetainedBytes());
        } finally {
            server.stop();
        }
    }

    @Test
    void storagePressurePausesRealTcpProducerUntilWholeAcknowledgedSegmentsAreReclaimed() throws Exception {
        AmqpServerProperties properties = properties();
        long memoryHigh = 16L * 1024 * 1024;
        properties.setMemoryHighWatermarkBytes(memoryHigh);
        properties.setMemoryLowWatermarkBytes(memoryHigh / 2);
        properties.setStorageHighWatermarkBytes(4_000);
        properties.setStorageLowWatermarkBytes(1_000);
        properties.setStorageDirectory(tempDir.resolve("storage"));
        properties.setStorageSegmentBytes(1_024);
        properties.setStorageIndexIntervalBytes(128);
        properties.setHeartbeat(0);
        AmqpServer server = new AmqpServer(properties);
        server.start();
        try (WireClient producer = WireClient.connect(server.boundPort(), 0);
             WireClient consumer = WireClient.connect(server.boundPort(), 0)) {
            producer.openChannel(1);
            consumer.openChannel(1);
            producer.declareQueue("t09.storage", true);
            producer.confirmSelect();

            int bodySize = 512;
            int accepted = 0;
            while (!server.resourceSnapshot().backpressured() && accepted < 50) {
                producer.publish("t09.storage", bodySize, true);
                BasicAck confirm = producer.readCommand(BasicAck.class, 5_000);
                accepted++;
                assertEquals(accepted, confirm.deliveryTag());
            }
            assertTrue(accepted < 50);
            BrokerResourceSnapshot high = server.resourceSnapshot();
            assertTrue(high.backpressured());
            assertTrue(high.storageBytes() >= 4_000);
            assertTrue(high.retainedBytes() < high.memoryHighWatermarkBytes(),
                    "tiny storage high mark, not the 16 MiB memory limit, caused this pause");
            assertEquals(1, high.pausedConnections());
            assertTrue(high.peakStorageBytes() >= 4_000);

            int extra = 2;
            for (int index = 0; index < extra; index++) {
                producer.publish("t09.storage", bodySize, true);
            }
            assertThrows(SocketTimeoutException.class, () -> producer.readCommand(AmqpCommand.class, 700));
            assertEquals(accepted, server.resourceSnapshot().retainedMessages());
            assertEquals(high.storageBytes(), server.resourceSnapshot().storageBytes(),
                    "unread durable publishes cannot append or increase storage while paused");

            for (int index = 0; index < accepted; index++) {
                consumer.getNoAck("t09.storage", bodySize);
            }
            for (int index = 0; index < extra; index++) {
                BasicAck confirm = producer.readCommand(BasicAck.class, 5_000);
                assertEquals(accepted + index + 1, confirm.deliveryTag());
            }
            awaitCondition(() -> server.resourceSnapshot().retainedMessages() == extra,
                    "durable publishes buffered behind the paused socket were not admitted");
            for (int index = 0; index < extra; index++) {
                consumer.getNoAck("t09.storage", bodySize);
            }
            awaitCondition(() -> server.resourceSnapshot().retainedMessages() == 0
                    && server.resourceSnapshot().storageBytes() == 0, "write completion and reclamation timed out");
            BrokerResourceSnapshot drained = server.resourceSnapshot();
            assertEquals(0, drained.retainedBytes());
            assertEquals(0, drained.retainedMessages());
            assertEquals(0, drained.storageBytes(), "whole-segment ack reclamation released all durable bytes");
            assertFalse(drained.backpressured());
            assertEquals(0, drained.pausedConnections());
            assertTrue(drained.pressureExits() >= 1);
            assertTrue(drained.peakStorageBytes() < drained.storageHighWatermarkBytes() + 1_024,
                    "the accepted overshoot is bounded by one durable batch/segment allowance");
        } finally {
            server.stop();
        }
    }

    @Test
    void aNewPublisherConnectionAtTheHighMarkIsRejectedBeforeItsMessageIsAdmitted() throws Exception {
        AmqpServerProperties properties = properties();
        properties.setMemoryHighWatermarkBytes(5_000);
        properties.setMemoryLowWatermarkBytes(1_500);
        properties.setHeartbeat(0);
        AmqpServer server = new AmqpServer(properties);
        server.start();
        try (WireClient producer = WireClient.connect(server.boundPort(), 0)) {
            producer.openChannel(1);
            producer.declareQueue("t09.new-publisher", false);
            producer.confirmSelect();
            int accepted = 0;
            while (!server.resourceSnapshot().backpressured() && accepted < 50) {
                producer.publish("t09.new-publisher", 512, false);
                assertEquals(++accepted, producer.readCommand(BasicAck.class, 5_000).deliveryTag());
            }
            assertTrue(server.resourceSnapshot().backpressured());
            BrokerResourceSnapshot before = server.resourceSnapshot();
            assertEquals(1, before.pausedConnections());

            try (WireClient late = WireClient.connect(server.boundPort(), 0)) {
                late.openChannel(1);
                // Only the method frame is sent. The server must refuse at publishStart,
                // before it can read a content HEADER, BODY, append, or retain this message.
                late.send(new BasicPublish(1, 0, "", "t09.new-publisher", false, false));
                ConnectionClose close = late.readCommand(ConnectionClose.class, 5_000);
                assertEquals(506, close.replyCode());
                assertTrue(close.replyText().contains("backpressure"), close.replyText());
            }
            awaitCondition(() -> server.activeConnections() == 1, "late publisher connection was not released");
            BrokerResourceSnapshot after = server.resourceSnapshot();
            assertEquals(before.retainedBytes(), after.retainedBytes());
            assertEquals(before.retainedMessages(), after.retainedMessages());
            assertEquals(1, after.pausedConnections(), "only the already-admitted producer remains paused");
        } finally {
            server.stop();
        }
    }

    @Test
    void exclusiveOwnerCanStartPullAfterPublishCrossesHighWatermark() throws Exception {
        var config = properties();
        config.setHeartbeat(0);
        config.setMemoryHighWatermarkBytes(1024);
        config.setMemoryLowWatermarkBytes(512);
        var server = new AmqpServer(config);
        server.start();
        try (WireClient owner = WireClient.connect(server.boundPort(), 0)) {
            owner.openChannel(1);
            String queue = "exclusive.drain";
            owner.send(new QueueDeclare(1, 0, queue, false, false, true, false, false, Map.of()));
            owner.readCommand(QueueDeclareOk.class, 5_000);
            owner.confirmSelect();
            owner.publish(queue, 1000, false);
            assertEquals(1, owner.readCommand(BasicAck.class, 5_000).deliveryTag());
            assertEquals(1, server.resourceSnapshot().pausedConnections());
            owner.ack(owner.getManual(queue, 1000));
            awaitCondition(() -> server.resourceSnapshot().retainedMessages() == 0,
                    "the exclusive owner was unable to drain its own queue");
            assertFalse(server.resourceSnapshot().backpressured());
        } finally {
            server.stop();
        }
    }

    @Test
    void realTcpPublishingConnectionWithManualAckBasicGetsStaysReadableAcrossPressure() throws Exception {
        AmqpServerProperties properties = properties();
        properties.setMemoryHighWatermarkBytes(900);
        properties.setMemoryLowWatermarkBytes(500);
        properties.setHeartbeat(0);
        AmqpServer server = new AmqpServer(properties);
        server.start();
        String queue = "t09.manual.get";
        int bodySize = 300;
        try (WireClient client = WireClient.connect(server.boundPort(), 0)) {
            client.openChannel(1);
            client.declareQueue(queue, false);
            client.confirmSelect();
            client.publish(queue, bodySize, false);
            assertEquals(1, client.readCommand(BasicAck.class, 5_000).deliveryTag());
            long first = client.getManual(queue, bodySize);

            client.publish(queue, bodySize, false);
            assertEquals(2, client.readCommand(BasicAck.class, 5_000).deliveryTag());
            long second = client.getManual(queue, bodySize);

            client.publish(queue, bodySize, false);
            assertEquals(3, client.readCommand(BasicAck.class, 5_000).deliveryTag());
            BrokerResourceSnapshot high = server.resourceSnapshot();
            assertTrue(high.backpressured());
            assertEquals(3, high.retainedMessages());
            assertEquals(2, high.deliveryOutstandingBytes() / (128 + 14 + bodySize));
            assertEquals(0, high.pausedConnections(),
                    "manual-ack basic.get deliveries on the publishing connection require inbound acks");

            client.ack(first);
            awaitCondition(() -> server.resourceSnapshot().deliveryOutstandingBytes() == 128 + 14 + bodySize,
                    "first basic.get ack was not processed on the still-readable connection");
            assertTrue(server.resourceSnapshot().backpressured());
            assertEquals(0, server.resourceSnapshot().pausedConnections());

            client.ack(second);
            awaitCondition(() -> !server.resourceSnapshot().backpressured(),
                    "settling the remaining unacked basic.get must release memory pressure");
            assertEquals(0, server.resourceSnapshot().pausedConnections());
            long third = client.getManual(queue, bodySize);
            client.ack(third);
            awaitCondition(() -> server.resourceSnapshot().retainedBytes() == 0,
                    "the final manual get/ack did not drain the queue");
            assertFalse(server.resourceSnapshot().backpressured());
        } finally {
            server.stop();
        }
    }

    @Test
    void realTcpCancelledConsumerWithUnackedMessagesStaysReadableUntilTheyAreAcked() throws Exception {
        AmqpServerProperties properties = properties();
        properties.setMemoryHighWatermarkBytes(900);
        properties.setMemoryLowWatermarkBytes(500);
        properties.setHeartbeat(0);
        AmqpServer server = new AmqpServer(properties);
        server.start();
        String queue = "t09.cancel.unacked";
        int bodySize = 300;
        try (WireClient client = WireClient.connect(server.boundPort(), 0)) {
            client.openChannel(1);
            client.declareQueue(queue, false);
            client.qos(10);
            client.consume(queue, "t09-cancel-unacked");
            client.publish(queue, bodySize, false);
            long first = client.readDelivery(bodySize).deliveryTag();
            client.publish(queue, bodySize, false);
            long second = client.readDelivery(bodySize).deliveryTag();
            client.publish(queue, bodySize, false);
            awaitCondition(() -> server.resourceSnapshot().retainedMessages() == 3,
                    "third publish was not retained");
            BrokerResourceSnapshot high = server.resourceSnapshot();
            assertTrue(high.backpressured());
            assertEquals(0, high.pausedConnections());
            long perMessage = 128 + 14 + bodySize;
            assertEquals(2 * perMessage, high.deliveryOutstandingBytes(),
                    "the consumer byte window holds two deliveries and leaves the third ready");

            client.cancel("t09-cancel-unacked");
            BrokerResourceSnapshot afterCancel = server.resourceSnapshot();
            assertTrue(afterCancel.backpressured());
            assertEquals(0, afterCancel.pausedConnections(),
                    "unacked deliveries of the cancelled consumer still need their inbound acks");
            client.ack(first);
            awaitCondition(() -> server.resourceSnapshot().deliveryOutstandingBytes() == perMessage,
                    "ack on the cancelled-consumer connection was not read");
            assertEquals(0, server.resourceSnapshot().pausedConnections());
            client.ack(second);
            awaitCondition(() -> !server.resourceSnapshot().backpressured(),
                    "second unacked ack must release the remaining pressure");
            client.getNoAck(queue, bodySize);
            awaitCondition(() -> server.resourceSnapshot().retainedBytes() == 0,
                    "ready message was not drained after recovery");
        } finally {
            server.stop();
        }
    }

    @Test
    void anAbandonedPausedProducerIsClosedAtTheReadPauseDeadlineAndItsConnectionSlotIsFreed() throws Exception {
        AmqpServerProperties properties = properties();
        properties.setMemoryHighWatermarkBytes(5_000);
        properties.setMemoryLowWatermarkBytes(1_500);
        properties.setHeartbeat(0);
        properties.setMaxReadPause(Duration.ofMillis(500));
        AmqpServer server = new AmqpServer(properties);
        server.start();
        String queue = "t09.abandoned";
        int bodySize = 512;
        WireClient producer = WireClient.connect(server.boundPort(), 0);
        try {
            producer.openChannel(1);
            producer.declareQueue(queue, false);
            producer.confirmSelect();
            int accepted = 0;
            while (!server.resourceSnapshot().backpressured() && accepted < 50) {
                producer.publish(queue, bodySize, false);
                assertEquals(++accepted, producer.readCommand(BasicAck.class, 5_000).deliveryTag());
            }
            assertTrue(server.resourceSnapshot().backpressured());
            assertEquals(1, server.resourceSnapshot().pausedConnections());
            assertEquals(1, server.activeConnections());
            awaitCondition(() -> server.activeConnections() == 0,
                    "a read-paused producer without EOF visibility must be closed at max-read-pause");
            assertEquals(0, server.resourceSnapshot().pausedConnections());
            assertTrue(server.resourceSnapshot().backpressured(),
                    "remaining messages still hold pressure until a consumer drains them");
            try (WireClient consumer = WireClient.connect(server.boundPort(), 0)) {
                consumer.openChannel(1);
                for (int index = 0; index < accepted; index++) {
                    consumer.getNoAck(queue, bodySize);
                }
                awaitCondition(() -> server.resourceSnapshot().retainedBytes() == 0,
                        "new consumer could not drain after abandoned producer was timed out");
                assertFalse(server.resourceSnapshot().backpressured());
            }
        } finally {
            try {
                producer.close();
            } catch (IOException ignored) {
                // The server may already have closed the deliberately abandoned socket.
            }
            server.stop();
        }
    }

    @Test
    void aPipelinedTcpPublishBurstStopsAtTheWatermarkWithOnlyBoundedReadAhead() throws Exception {
        AmqpServerProperties properties = properties();
        long high = 20_000;
        properties.setMemoryHighWatermarkBytes(high);
        properties.setMemoryLowWatermarkBytes(5_000);
        properties.setHeartbeat(0);
        AmqpServer server = new AmqpServer(properties);
        server.start();
        try (WireClient producer = WireClient.connect(server.boundPort(), 0)) {
            producer.openChannel(1);
            producer.declareQueue("t09.burst", false);
            producer.confirmSelect();
            int sent = 200;
            int bodySize = 512;
            long perMessage = 128 + 14 + bodySize;
            for (int index = 0; index < sent; index++) {
                producer.publish("t09.burst", bodySize, false);
            }
            awaitCondition(() -> server.resourceSnapshot().pausedConnections() == 1,
                    "a burst must still engage the high watermark");
            long before = server.resourceSnapshot().retainedMessages();
            Thread.sleep(400);
            BrokerResourceSnapshot bounded = server.resourceSnapshot();
            assertEquals(before, bounded.retainedMessages(),
                    "after auto-read stops, queued kernel/Netty bytes must not keep entering the broker");
            assertTrue(bounded.retainedMessages() < sent, "the whole pipelined burst must not be admitted");
            assertTrue(bounded.retainedBytes() >= high);
            assertEquals((long) bounded.retainedMessages() * perMessage, bounded.peakRetainedBytes());
            assertTrue(bounded.peakRetainedBytes() - high <= 64 * 1024 + perMessage,
                    "read-ahead is a bounded receive-buffer batch, not another unbounded queue; peak="
                            + bounded.peakRetainedBytes() + " high=" + high);
            assertTrue(bounded.peakRetainedBytes() < 256 * 1024,
                    "the default small-socket receive path must not turn a 20 KiB policy limit into heap growth");
            System.out.println("T09 BURST sent=" + sent + " admitted=" + bounded.retainedMessages()
                    + " high=" + high + " peak_retained_bytes=" + bounded.peakRetainedBytes()
                    + " overshoot=" + (bounded.peakRetainedBytes() - high));
        } finally {
            server.stop();
        }
    }

    @Test
    void serverExposesLiveSnapshotAndPeriodicMemorySamples(CapturedOutput output) throws Exception {
        AmqpServerProperties properties = properties();
        properties.setMemoryHighWatermarkBytes(4_096);
        properties.setMemoryLowWatermarkBytes(2_048);
        properties.setStorageHighWatermarkBytes(8_192);
        properties.setStorageLowWatermarkBytes(4_096);
        properties.setMemoryMonitorInterval(Duration.ofMillis(50));
        AmqpServer server = new AmqpServer(properties);
        server.start();
        try {
            BrokerResourceSnapshot snapshot = server.resourceSnapshot();
            assertEquals(4_096, snapshot.memoryHighWatermarkBytes());
            assertEquals(2_048, snapshot.memoryLowWatermarkBytes());
            assertEquals(8_192, snapshot.storageHighWatermarkBytes());
            assertEquals(4_096, snapshot.storageLowWatermarkBytes());
            assertEquals(0, snapshot.retainedBytes());
            assertEquals(0, snapshot.storageBytes());
            assertTrue(snapshot.heapCommittedBytes() > 0);
            awaitCondition(() -> output.getOut().contains("MQ_MEMORY_SAMPLE retained_bytes=0"),
                    "periodic monitor did not emit its parseable sample");
            String samples = output.getOut();
            assertTrue(samples.contains("memory_high=4096"), samples);
            assertTrue(samples.contains("storage_high=8192"), samples);
            assertTrue(samples.contains("heap_used_bytes="), samples);
        } finally {
            server.stop();
        }
        assertThrows(IllegalStateException.class, server::resourceSnapshot);
    }

    private static AmqpServerProperties properties() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHost("127.0.0.1");
        properties.setPort(0);
        properties.setMaxMessageSize(1_048_576);
        properties.setMemoryMonitorInterval(Duration.ofSeconds(1));
        return properties;
    }

    private static void awaitCondition(BooleanSupplier condition, String message) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError(message);
            }
            Thread.sleep(10);
        }
    }

    private static byte[] contentHeader(int bodySize, boolean persistent) {
        ByteBuffer header = ByteBuffer.allocate(persistent ? 15 : 14)
                .putShort((short) 60)
                .putShort((short) 0)
                .putLong(bodySize);
        if (persistent) {
            header.putShort((short) 0x1000).put((byte) 2);
        } else {
            header.putShort((short) 0);
        }
        return header.array();
    }

    private static byte[] wire(AmqpFrame frame) {
        EmbeddedChannel encoder = new EmbeddedChannel(new AmqpFrameEncoder());
        try {
            encoder.writeOutbound(frame);
            ByteBuf encoded = encoder.readOutbound();
            try {
                byte[] bytes = new byte[encoded.readableBytes()];
                encoded.readBytes(bytes);
                return bytes;
            } finally {
                encoded.release();
            }
        } finally {
            encoder.finishAndReleaseAll();
        }
    }

    /**
     * Minimal raw AMQP connection used by these tests. Heartbeats are treated as
     * transport noise; assertions on application progress never count them.
     */
    private static final class WireClient implements AutoCloseable {
        private final Socket socket;
        private final InputStream in;
        private final OutputStream out;

        private WireClient(Socket socket) throws IOException {
            this.socket = socket;
            this.in = socket.getInputStream();
            this.out = socket.getOutputStream();
        }

        static WireClient connect(int port, int heartbeat) throws IOException {
            return connect(port, heartbeat, 0);
        }

        static WireClient connect(int port, int heartbeat, int frameMax) throws IOException {
            Socket socket = new Socket("127.0.0.1", port);
            socket.setTcpNoDelay(true);
            WireClient client = new WireClient(socket);
            try {
                client.out.write(AmqpProtocolHeader.AMQP_0_9_1.wireBytes());
                client.out.flush();
                // The greeting is always started by the server after its response.
                client.readCommand(com.project.mq.protocol.AmqpCommand.ConnectionStart.class, 5_000);
                client.send(new ConnectionStartOk(Map.of("product", "t09-raw-client"), "PLAIN",
                        PLAIN_GUEST, "en_US"));
                ConnectionTune tune = client.readCommand(ConnectionTune.class, 5_000);
                client.send(new ConnectionTuneOk(tune.channelMax(), frameMax == 0 ? tune.frameMax() : frameMax, heartbeat));
                client.send(new ConnectionOpen("/", "", false));
                client.readCommand(ConnectionOpenOk.class, 5_000);
                return client;
            } catch (IOException | RuntimeException failure) {
                try {
                    socket.close();
                } catch (IOException suppressed) {
                    failure.addSuppressed(suppressed);
                }
                throw failure;
            }
        }

        void openChannel(int number) throws IOException {
            send(new ChannelOpen(number, ""));
            ChannelOpenOk ok = readCommand(ChannelOpenOk.class, 5_000);
            assertEquals(number, ok.channel());
        }

        void declareQueue(String name, boolean durable) throws IOException {
            send(new QueueDeclare(1, 0, name, false, durable, false, false, false, Map.of()));
            QueueDeclareOk ok = readCommand(QueueDeclareOk.class, 5_000);
            assertEquals(name, ok.queue());
        }

        void confirmSelect() throws IOException {
            send(new ConfirmSelect(1, false));
            readCommand(ConfirmSelectOk.class, 5_000);
        }

        void publish(String queue, int bodySize, boolean persistent) throws IOException {
            send(new BasicPublish(1, 0, "", queue, false, false));
            byte[] payload = contentHeader(bodySize, persistent);
            writeFrame(new AmqpFrame(AmqpFrameType.HEADER, 1, payload));
            writeFrame(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[bodySize]));
        }

        void getNoAck(String queue, int expectedBodySize) throws IOException {
            send(new BasicGet(1, 0, queue, true));
            AmqpCommand reply = readCommand(5_000);
            if (reply instanceof BasicGetEmpty) {
                throw new AssertionError("basic.get returned empty while draining " + queue);
            }
            BasicGetOk ok = assertInstanceOf(BasicGetOk.class, reply);
            readContent(expectedBodySize);
            assertEquals(1, ok.channel());
        }

        long getManual(String queue, int expectedBodySize) throws IOException {
            send(new BasicGet(1, 0, queue, false));
            AmqpCommand reply = readCommand(5_000);
            if (reply instanceof BasicGetEmpty) {
                throw new AssertionError("manual basic.get returned empty for " + queue);
            }
            BasicGetOk ok = assertInstanceOf(BasicGetOk.class, reply);
            readContent(expectedBodySize);
            return ok.deliveryTag();
        }

        void ack(long deliveryTag) throws IOException {
            send(new BasicAck(1, deliveryTag, false));
        }

        void qos(int prefetchCount) throws IOException {
            send(new BasicQos(1, 0, prefetchCount, false));
            assertEquals(1, readCommand(BasicQosOk.class, 5_000).channel());
        }

        void consume(String queue, String consumerTag) throws IOException {
            send(new BasicConsume(1, 0, queue, consumerTag, false, false, false, false, Map.of()));
            assertEquals(consumerTag, readCommand(BasicConsumeOk.class, 5_000).consumerTag());
        }

        Delivery readDelivery(int expectedBodySize) throws IOException {
            BasicDeliver deliver = readCommand(BasicDeliver.class, 5_000);
            readContent(expectedBodySize);
            return new Delivery(deliver.deliveryTag());
        }

        void cancel(String consumerTag) throws IOException {
            send(new BasicCancel(1, consumerTag, false));
            assertEquals(consumerTag, readCommand(BasicCancelOk.class, 5_000).consumerTag());
        }

        private void publishChecked(byte[] method, byte[] header, byte[] body, int i) throws IOException {
            ByteBuffer.wrap(body).putInt(7, i);
            out.write(method);
            out.write(header);
            out.write(body);
            out.flush();
            assertEquals(new BasicAck(1, i + 1, false), readCommand(5000));
        }

        private void readContent(int expectedBodySize) throws IOException {
            readContent(expectedBodySize, null);
        }

        private void readContent(int expectedBodySize, byte[] expected) throws IOException {
            WireFrame header = readWire(5_000);
            assertEquals(AmqpFrameType.HEADER.wireValue(), header.type);
            AmqpContentHeader contentHeader = AmqpContentHeader.decode(
                    new AmqpFrame(AmqpFrameType.HEADER, 1, header.payload));
            assertEquals(expectedBodySize, contentHeader.bodySize());
            int received = 0;
            while (received < expectedBodySize) {
                WireFrame body = readWire(5_000);
                assertEquals(AmqpFrameType.BODY.wireValue(), body.type);
                assertEquals(1, body.channel);
                if (expected != null) {
                    assertEquals(AmqpConstants.FRAME_END, body.end);
                    assertTrue(Arrays.equals(expected, received, received + body.payload.length,
                            body.payload, 0, body.payload.length));
                }
                received += body.payload.length;
            }
            assertEquals(expectedBodySize, received, "content frames must exactly fill the declared body");
        }

        private void send(AmqpCommand command) throws IOException {
            writeFrame(AmqpCommandCodec.encode(command));
        }

        private void writeFrame(AmqpFrame frame) throws IOException {
            out.write(wire(frame));
            out.flush();
        }

        private <T extends AmqpCommand> T readCommand(Class<T> type, long timeoutMillis) throws IOException {
            AmqpCommand command = readCommand(timeoutMillis);
            return type.cast(command);
        }

        private AmqpCommand readCommand(long timeoutMillis) throws IOException {
            WireFrame frame = readWire(timeoutMillis);
            assertEquals(AmqpConstants.FRAME_METHOD, frame.type, "expected an AMQP method frame");
            assertEquals(AmqpConstants.FRAME_END, frame.end);
            return AmqpCommandCodec.decode(new AmqpFrame(AmqpFrameType.METHOD, frame.channel, frame.payload));
        }

        private WireFrame readWire(long timeoutMillis) throws IOException {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
            while (true) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new SocketTimeoutException("timed out waiting for a non-heartbeat AMQP frame");
                }
                int millis = (int) Math.max(1, Math.min(Integer.MAX_VALUE, TimeUnit.NANOSECONDS.toMillis(remaining)));
                socket.setSoTimeout(millis);
                WireFrame frame;
                try {
                    frame = readOneWireFrame();
                } catch (SocketTimeoutException timeout) {
                    if (System.nanoTime() >= deadline) {
                        throw new SocketTimeoutException("timed out waiting for a non-heartbeat AMQP frame");
                    }
                    continue;
                }
                if (frame.type == AmqpConstants.FRAME_HEARTBEAT) {
                    continue;
                }
                return frame;
            }
        }

        private WireFrame readOneWireFrame() throws IOException {
            byte[] header = in.readNBytes(7);
            if (header.length < 7) {
                throw new EOFException("EOF after " + header.length + " frame-header bytes");
            }
            ByteBuffer fields = ByteBuffer.wrap(header);
            int type = fields.get() & 0xFF;
            int channel = fields.getShort() & 0xFFFF;
            long size = Integer.toUnsignedLong(fields.getInt());
            if (size > AmqpConstants.DEFAULT_FRAME_MAX - 8) {
                throw new IOException("unexpected outbound frame size " + size);
            }
            byte[] payload = in.readNBytes((int) size);
            if (payload.length != size) {
                throw new EOFException("EOF inside an AMQP frame");
            }
            int end = in.read();
            if (end < 0) {
                throw new EOFException("EOF before frame-end");
            }
            return new WireFrame(type, channel, payload, end);
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    private record WireFrame(int type, int channel, byte[] payload, int end) {
    }

    private record Delivery(long deliveryTag) {
    }
}
