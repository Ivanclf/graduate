package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.*;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpProtocolException;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import com.project.mq.storage.MessageContent;
import com.project.mq.storage.QueueDefinition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class DeliveryProgressTest {
    @TempDir Path root;

    private static class Sink implements AmqpBroker.Sink {
        final List<Integer> ids = new ArrayList<>();
        boolean paused;

        @Override public void send(AmqpCommand command) {}
        @Override public void sendContent(byte[] header, byte[] body) { ids.add((int) body[0]); }
        @Override public boolean isActive() { return true; }
        @Override public int maxFrameSize() { return 131072; }
        @Override public void setReadsPaused(boolean paused) { this.paused = paused; }
    }

    private static AmqpServerProperties properties() {
        var p = new AmqpServerProperties();
        p.setMemoryHighWatermarkBytes(1024);
        p.setMemoryLowWatermarkBytes(512);
        return p;
    }

    private static QueueDeclare declare(String name, boolean durable) {
        return new QueueDeclare(1, 0, name, false, durable, false, false, false, Map.of());
    }

    private static byte[] header(int size) {
        return ByteBuffer.allocate(15).putShort((short) 60).putShort((short) 0).putLong(size)
                .putShort((short) 0x1000).put((byte) 2).array();
    }

    private static void publish(AmqpBroker broker, AmqpBroker.ChannelSession session,
                                String name, int id, int size) {
        broker.publishStart(session, new BasicPublish(1, 0, "", name, false, false));
        broker.receiveHeader(session, AmqpContentHeader.parse(header(size)));
        byte[] bytes = new byte[size];
        bytes[0] = (byte) id;
        broker.receiveBody(session, bytes);
    }

    private static BasicGet get(String name) {
        return new BasicGet(1, 0, name, false);
    }

    private static BasicConsume consume(String name) {
        return new BasicConsume(1, 0, name, "c", false, false, false, false, Map.of());
    }

    private LogStore store() throws Exception {
        return new LogStore(root, LogConfig.defaults());
    }

    private void seedColdQueues(String... names) throws Exception {
        try (var db = store()) {
            var broker = new AmqpBroker(new AmqpServerProperties(), db);
            var publisher = broker.openChannel(1, 1, new Sink());
            for (String name : names) {
                broker.declare(publisher, declare(name, true));
                publish(broker, publisher, name, 1, 2048);
            }
        }
    }

    @Test
    void purgePreservesUnackedGapsAcrossReorderedReadyRanges() throws Exception {
        try (var db = store()) {
            var broker = new AmqpBroker(new AmqpServerProperties(), db);
            var publisher = broker.openChannel(1, 1, new Sink());
            broker.declare(publisher, declare("purge", true));
            for (int i = 1; i <= 16; i++) publish(broker, publisher, "purge", i, 1);
            for (int i = 0; i < 5; i++) broker.basicGet(publisher, get("purge"));
            // Ready sequences now start with 3, 1, 5, 6... while 0, 2, 4 are outstanding.
            broker.nack(publisher, new BasicNack(1, 2, false, true));
            broker.nack(publisher, new BasicNack(1, 4, false, true));
            assertEquals(13, broker.purge(publisher, new QueuePurge(1, 0, "purge", false)));
        }
        try (var db = store()) {
            var broker = new AmqpBroker(new AmqpServerProperties(), db);
            var sink = new Sink();
            var reader = broker.openChannel(2, 1, sink);
            assertEquals(3, broker.declare(reader, declare("purge", true)).messageCount());
            for (int i = 0; i < 3; i++) broker.basicGet(reader, get("purge"));
            assertEquals(List.of(1, 3, 5), sink.ids);
        }
    }

    @Test
    void coldReadErrorDuringPushFailsOnlyTheConsumer() throws Exception {
        seedColdQueues("cold");
        try (var db = store()) {
            var broker = new AmqpBroker(properties(), db);
            var slow = new Sink() {
                boolean writable;
                Throwable failure;
                @Override public boolean isWritable() { return writable; }
                @Override public void fail(Throwable cause) { failure = cause; }
            };
            broker.consume(broker.openChannel(1, 1, slow), consume("cold"));
            Path data = db.queueDirectory("cold").resolve("00000000000000000000.log");
            assertTrue(data.startsWith(root.toRealPath()) && Files.isRegularFile(data));
            Files.write(data, new byte[0], StandardOpenOption.TRUNCATE_EXISTING);
            slow.writable = true;
            var publisher = broker.openChannel(2, 1, new Sink());
            broker.publishStart(publisher, new BasicPublish(1, 0, "", "cold", false, false));
            byte[] transientHeader = header(0);
            transientHeader[14] = 1;
            assertDoesNotThrow(() -> broker.receiveHeader(publisher, AmqpContentHeader.parse(transientHeader)));
            assertInstanceOf(AmqpProtocolException.class, slow.failure);
            assertEquals(2, broker.declare(publisher, declare("cold", true)).messageCount());
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        }
    }

    @Test
    void incompatibleConsumersDoNotRepeatedlyDecodeTheSameColdHeader() throws Exception {
        byte[] wideHeader = ByteBuffer.allocate(9019).putShort((short) 60).putShort((short) 0)
                .putLong(1).putShort((short) 0x3000).putInt(9000)
                .put((byte) 1).put((byte) 'x').put((byte) 'S').putInt(8993)
                .put(new byte[8993]).put((byte) 2).array();
        try (var db = store()) {
            db.openDurableQueue(new QueueDefinition("wide", false, false, Map.of()))
                    .append(new MessageContent(List.of(new AmqpFrame(AmqpFrameType.HEADER, 1, wideHeader),
                            new AmqpFrame(AmqpFrameType.BODY, 1, new byte[]{7}))));
        }
        try (var db = store()) {
            var broker = new AmqpBroker(properties(), db);
            var log = db.openQueue("wide");
            long before = log.readDecodes();
            for (int i = 1; i <= 8; i++) {
                var small = new Sink() {
                    @Override public int maxFrameSize() { return 8192; }
                };
                broker.consume(broker.openChannel(i, 1, small), consume("wide"));
                assertTrue(small.ids.isEmpty());
            }
            assertEquals(1, log.readDecodes() - before);
            var capable = new Sink();
            broker.consume(broker.openChannel(9, 1, capable), consume("wide"));
            assertEquals(List.of(7), capable.ids);
        }
    }

    @Test
    void blockedColdReadAllowsUnrelatedMemoryQueueToProgress() throws Exception {
        seedColdQueues("cold");
        try (var db = store(); var workers = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var broker = new AmqpBroker(properties(), db);
            var sink = new Sink();
            var cold = broker.openChannel(1, 1, sink);
            var other = broker.openChannel(2, 1, new Sink());
            var log = db.openQueue("cold");
            var reader = new java.util.concurrent.CompletableFuture<Thread>();
            java.util.concurrent.Future<?> read;
            synchronized (log) {
                read = workers.submit(() -> {
                    reader.complete(Thread.currentThread());
                    broker.basicGet(cold, get("cold"));
                });
                Thread thread = reader.get(3, java.util.concurrent.TimeUnit.SECONDS);
                long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(3);
                while (thread.getState() != Thread.State.BLOCKED && System.nanoTime() < deadline) {
                    Thread.sleep(1);
                }
                assertEquals(Thread.State.BLOCKED, thread.getState());
                var declared = workers.submit(() -> broker.declare(other, declare("other", false)));
                assertEquals("other", declared.get(2, java.util.concurrent.TimeUnit.SECONDS).queue());
            }
            read.get(3, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(List.of(1), sink.ids);
        }
    }

    @Test
    void failedDeliveryAttemptReturnsTheGlobalColdSlot() throws Exception {
        seedColdQueues("a", "b");
        try (var db = store()) {
            var broker = new AmqpBroker(properties(), db);
            var first = broker.openChannel(1, 1, new Sink());
            Path blocker = Files.createDirectory(db.queueDirectory("a").resolve("delivery.checkpoint.tmp"));
            assertThrows(AmqpProtocolException.class, () -> broker.basicGet(first, get("a")));
            broker.connectionClosed(1);
            Files.delete(blocker);
            assertFalse(broker.resourceSnapshot().backpressured());
            var sink = new Sink();
            var other = broker.openChannel(2, 1, sink);
            broker.basicGet(other, get("b"));
            broker.ack(other, new BasicAck(1, 1, false));
            broker.basicGet(other, get("a"));
            assertEquals(List.of(1, 1), sink.ids);
        }
    }

    @Test
    void requeueWakesColdPushWithoutAnotherCommand() throws Exception {
        seedColdQueues("b");
        try (var db = store()) {
            var broker = new AmqpBroker(properties(), db);
            var first = broker.openChannel(1, 1, new Sink());
            broker.declare(first, declare("a", false));
            publish(broker, first, "a", 2, 8);
            broker.basicGet(first, get("a"));
            var sink = new Sink();
            broker.consume(broker.openChannel(2, 1, sink), consume("b"));
            assertTrue(sink.ids.isEmpty());
            broker.nack(first, new BasicNack(1, 1, false, true));
            assertEquals(List.of(1), sink.ids);
        }
    }

    @Test
    void teardownMergesManualAndIncompleteNoAckByDeliveryTag() {
        var broker = new AmqpBroker(properties());
        List<Runnable> completions = new ArrayList<>();
        var first = broker.openChannel(1, 1, new Sink() {
            @Override public AmqpBroker.WriteFence sendContentTracked(byte[] header, byte[] body) {
                return (success, failure) -> completions.add(success);
            }
        });
        broker.declare(first, declare("q", false));
        for (int i = 1; i <= 4; i++) {
            publish(broker, first, "q", i, 1);
            broker.basicGet(first, new BasicGet(1, 0, "q", i % 2 == 0));
        }
        broker.connectionClosed(1);
        completions.forEach(Runnable::run);
        assertEquals(0, broker.resourceSnapshot().deliveryOutstandingBytes());
        var sink = new Sink();
        var next = broker.openChannel(2, 1, sink);
        for (int i = 0; i < 4; i++) broker.basicGet(next, get("q"));
        assertEquals(List.of(1, 2, 3, 4), sink.ids);
    }

    @Test
    void manualGetRestoresReadsUntilAck() {
        var broker = new AmqpBroker(properties());
        var sink = new Sink();
        var first = broker.openChannel(1, 1, sink);
        broker.declare(first, declare("q", false));
        publish(broker, first, "q", 1, 16);
        publish(broker, broker.openChannel(2, 1, new Sink()), "q", 2, 900);
        assertTrue(sink.paused);
        broker.basicGet(first, get("q"));
        assertFalse(sink.paused);
        broker.ack(first, new BasicAck(1, 1, false));
        assertTrue(sink.paused);
    }

    @Test
    void finalAckRetriesWithoutNewTrafficAndReleasesStoragePressure() throws Exception {
        try (var db = store()) {
            var p = properties();
            p.setStorageHighWatermarkBytes(128);
            p.setStorageLowWatermarkBytes(64);
            var broker = new AmqpBroker(p, db);
            var sink = new Sink();
            var publisher = broker.openChannel(1, 1, sink);
            broker.declare(publisher, declare("q", true));
            publish(broker, publisher, "q", 1, 100);
            var consumer = broker.openChannel(2, 1, new Sink());
            broker.basicGet(consumer, get("q"));
            Path blocker = Files.createDirectory(db.queueDirectory("q").resolve("ack.checkpoint.tmp"));
            broker.ack(consumer, new BasicAck(1, 1, false));
            broker.retryAcknowledgements();
            assertTrue(sink.paused);
            Files.delete(blocker);
            broker.retryAcknowledgements();
            assertFalse(sink.paused);
            assertEquals(0, broker.resourceSnapshot().storageBytes());
            assertEquals(1, db.openQueue("q").reclaimedThrough());
        }
        try (var db = store()) {
            assertEquals(0, new AmqpBroker(properties(), db).resourceSnapshot().retainedMessages());
        }
    }

    @Test
    void warmProbeReleasesEveryPartialBatchAndColdReadsShareOneCursor() throws Exception {
        int size = 2048;
        var item = new MessageContent(List.of(new AmqpFrame(AmqpFrameType.HEADER, 1, header(size)),
                new AmqpFrame(AmqpFrameType.BODY, 1, new byte[size])));
        try (var db = store()) {
            for (String name : List.of("a", "b", "c")) {
                var log = db.openQueue(name);
                db.registerDurableQueue(new QueueDefinition(name, false, false, Map.of()));
                log.appendBatch(List.of(item, item));
            }
        }
        try (var db = store()) {
            var broker = new AmqpBroker(properties(), db);
            var consumer = broker.openChannel(1, 1, new Sink());
            for (String name : List.of("a", "b", "c", "a")) {
                var log = db.openQueue(name);
                long before = log.readOpens();
                broker.basicGet(consumer, new BasicGet(1, 0, name, true));
                assertEquals(before + 1, log.readOpens(), "stale per-queue cursor for " + name);
            }
        }
    }

    @Test
    void decodedColdBatchCacheIsIncludedInMemoryPressure() throws Exception {
        int size = 2048;
        var item = new MessageContent(List.of(new AmqpFrame(AmqpFrameType.HEADER, 1, header(size)),
                new AmqpFrame(AmqpFrameType.BODY, 1, new byte[size])));
        try (var db = store()) {
            var log = db.openQueue("cached-batch");
            db.registerDurableQueue(new QueueDefinition("cached-batch", false, false, Map.of()));
            log.appendBatch(List.of(item, item));
        }
        try (var db = store()) {
            var broker = new AmqpBroker(properties(), db);
            var consumer = broker.openChannel(1, 1, new Sink());
            broker.basicGet(consumer, new BasicGet(1, 0, "cached-batch", true));

            var afterFirst = broker.resourceSnapshot();
            assertTrue(afterFirst.retainedBytes() > size,
                    "the decoded batch retained by the cold read cursor must be counted");
            assertTrue(afterFirst.backpressured(),
                    "a decoded batch larger than the memory watermark must apply pressure");

            broker.basicGet(consumer, new BasicGet(1, 0, "cached-batch", true));
            assertEquals(0, broker.resourceSnapshot().retainedBytes(),
                    "reading the final cached message must release its accounting");
        }
    }

    @Test
    void coldReadFailureDoesNotFailHealthyAckOrSkipOtherWaiters() throws Exception {
        seedColdQueues("cold", "next");
        try (var db = store()) {
            var broker = new AmqpBroker(properties(), db);
            var first = broker.openChannel(1, 1, new Sink());
            broker.declare(first, declare("healthy", false));
            publish(broker, first, "healthy", 2, 8);
            broker.basicGet(first, get("healthy"));
            var broken = new Sink();
            var next = new Sink();
            broker.consume(broker.openChannel(2, 1, broken), consume("cold"));
            broker.consume(broker.openChannel(3, 1, next), consume("next"));
            assertTrue(broken.ids.isEmpty() && next.ids.isEmpty());
            // Damage only the test's own temporary log after recovery.
            Path data = db.queueDirectory("cold").resolve("00000000000000000000.log");
            assertTrue(data.startsWith(root.toRealPath()) && Files.isRegularFile(data));
            Files.write(data, new byte[0], StandardOpenOption.TRUNCATE_EXISTING);
            broker.ack(first, new BasicAck(1, 1, false));
            assertTrue(broken.ids.isEmpty());
            assertEquals(List.of(1), next.ids);
            assertEquals(0, broker.declare(first, declare("healthy", false)).messageCount());
        }
    }
}
