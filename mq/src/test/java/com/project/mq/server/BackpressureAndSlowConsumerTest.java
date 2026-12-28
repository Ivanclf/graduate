package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicAck;
import com.project.mq.protocol.AmqpCommand.BasicCancel;
import com.project.mq.protocol.AmqpCommand.BasicConsume;
import com.project.mq.protocol.AmqpCommand.BasicConsumeOk;
import com.project.mq.protocol.AmqpCommand.BasicDeliver;
import com.project.mq.protocol.AmqpCommand.BasicGet;
import com.project.mq.protocol.AmqpCommand.BasicGetEmpty;
import com.project.mq.protocol.AmqpCommand.BasicGetOk;
import com.project.mq.protocol.AmqpCommand.BasicNack;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.BasicQos;
import com.project.mq.protocol.AmqpCommand.ConfirmSelect;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.QueueDelete;
import com.project.mq.protocol.AmqpCommand.QueuePurge;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpProtocolException;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deterministic T09 backpressure tests. The broker is driven through its real package
 * entry points and a controllable sink so that an in-flight outbound write can deliberately
 * remain incomplete; ordinary synchronous embedded writes cannot represent a slow socket.
 */
class BackpressureAndSlowConsumerTest {

    private static final String QUEUE = "t09.work";
    private static final int FRAME_MAX = 131_072;

    @TempDir
    Path tempDir;

    @Test
    void siblingChannelsKeepOutstandingReferencesUntilLastSettlement() throws Exception {
        var broker = new AmqpBroker(new AmqpServerProperties());
        var first = broker.openChannel(1, 1, new RecordingSink());
        var second = broker.openChannel(1, 2, new RecordingSink());
        declare(broker, first, false);
        for (int i = 0; i < 5; i++) publish(broker, first, 1, false);
        for (int i = 0; i < 4; i++) broker.basicGet(second, new BasicGet(2, 0, QUEUE, false));
        broker.consume(first, new BasicConsume(1, 0, QUEUE, "sub", false, false, false, false, Map.of()));
        broker.cancel(first, new BasicCancel(1, "sub", false));
        broker.releaseChannel(first);
        broker.forgetChannel(first);
        broker.ack(second, new BasicAck(2, 2, false));
        broker.ack(second, new BasicAck(2, 3, true));
        assertEquals(2, broker.resourceSnapshot().retainedMessages());
        var reverse = AmqpBroker.class.getDeclaredField("connectionsByQueue");
        reverse.setAccessible(true);
        assertEquals(java.util.Set.of(1L), ((Map<?, ?>) reverse.get(broker)).get(QUEUE));
        broker.connectionClosed(1);
        assertTrue(((Map<?, ?>) reverse.get(broker)).isEmpty());
        var forward = AmqpBroker.class.getDeclaredField("queueReferences");
        forward.setAccessible(true);
        assertTrue(((Map<?, ?>) forward.get(broker)).isEmpty());
        var reader = broker.openChannel(2, 1, new RecordingSink());
        for (int i = 0; i < 2; i++) broker.basicGet(reader, new BasicGet(1, 0, QUEUE, false));
        broker.ack(reader, new BasicAck(1, 0, true));
        assertEquals(0, broker.resourceSnapshot().retainedMessages());
    }

    @Test
    void pushCoalescesOnlyWithinManualConsumerCredit() throws Exception {
        try (LogStore store = new LogStore(tempDir, LogConfig.defaults())) {
            var broker = new AmqpBroker(properties(1024 * 1024, 512 * 1024), store);
            var sink = new RecordingSink();
            var session = broker.openChannel(1, 1, sink);
            declare(broker, session, true);
            for (int i = 0; i < 10; i++) publish(broker, session, 512, true);
            broker.qos(session, new BasicQos(1, 0, 4, false));
            broker.consume(session, new BasicConsume(1, 0, QUEUE, "batch", false, false,
                    false, false, Map.of()));
            var log = store.openQueue(QUEUE);
            assertEquals(4, deliveries(sink).size());
            assertEquals(1, log.checkpointWrites());
            assertTrue(log.wasDeliveryAttempted(3));
            assertFalse(log.wasDeliveryAttempted(4));
            broker.ack(session, new BasicAck(1, 4, true));
            assertEquals(8, deliveries(sink).size());
            assertEquals(3, log.checkpointWrites());
            assertFalse(log.wasDeliveryAttempted(8));
            broker.ack(session, new BasicAck(1, 8, true));
            assertEquals(10, deliveries(sink).size());
            broker.ack(session, new BasicAck(1, 10, true));
            assertEquals(6, log.checkpointWrites());
            assertEquals(0, store.retainedLogBytes());
        }
    }

    @Test
    void coldRecoverySkipsHolesAndPurgesWithoutLoadingTheTail() throws Exception {
        var config = properties(256L << 20, 128L << 20);
        Path root = tempDir.resolve("cold");
        int count = Integer.getInteger("mq.cold.count", 64);
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(config, store);
            var producer = broker.openChannel(1, 1, new RecordingSink());
            declare(broker, producer, true);
            // Write directly to storage so the fixture itself doesn't retain the backlog.
            var log = store.openQueue(QUEUE);
            for (int i = 0; i < count; i++) {
                byte[] body = new byte[65536];
                java.nio.ByteBuffer.wrap(body).putInt(i);
                log.append(new com.project.mq.storage.MessageContent(List.of(
                        new com.project.mq.protocol.AmqpFrame(com.project.mq.protocol.AmqpFrameType.HEADER, 1,
                                contentHeader(body.length, new byte[]{0x10, 0x00, 2})),
                        new com.project.mq.protocol.AmqpFrame(com.project.mq.protocol.AmqpFrameType.BODY, 1, body))));
            }
            log.acknowledgeAll(1, 19, 24);
            log.recordDeliveryAttempt(20);
        }
        var heap = java.lang.management.ManagementFactory.getMemoryMXBean();
        var peak = new java.util.concurrent.atomic.AtomicLong();
        var monitor = java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
        monitor.scheduleAtFixedRate(() -> peak.accumulateAndGet(heap.getHeapMemoryUsage().getUsed(), Math::max),
                0, 1, java.util.concurrent.TimeUnit.MILLISECONDS);
        long start = System.nanoTime();
        try (monitor; LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(config, store);
            long opened = System.nanoTime();
            assertEquals(count - 3, broker.resourceSnapshot().retainedMessages());
            assertTrue(broker.resourceSnapshot().retainedBytes() < 1_200_000);
            List<Integer> ids = new ArrayList<>();
            var sink = new RecordingSink() {
                @Override public void sendContent(byte[] header, byte[] body) {
                    ids.add(java.nio.ByteBuffer.wrap(body).getInt());
                }
            };
            var consumer = broker.openChannel(2, 1, sink);
            for (int i = 0; i < 24; i++) {
                if (i == 1 || i == 19) continue;
                broker.basicGet(consumer, new BasicGet(1, 0, QUEUE, false));
                if (i == 0) System.out.printf("cold n=%d open=%d first=%d ns heapMax=%d%n", count,
                        opened-start, System.nanoTime()-start, Runtime.getRuntime().maxMemory());
                assertEquals(i, ids.getLast());
                assertEquals(i == 20, getOks(sink).getLast().redelivered());
            }
            broker.ack(consumer, new BasicAck(1, 0, true));
            var log = store.openQueue(QUEUE);
            long decodes = log.readDecodes();
            assertEquals(count - 25, broker.purge(consumer, new QueuePurge(1, 0, QUEUE, false)));
            assertEquals(decodes, log.readDecodes());
            assertEquals(0, store.retainedLogBytes());
            assertEquals(0, broker.resourceSnapshot().retainedMessages());
            System.out.printf("cold opens=%d decodes=%d validation=%d/%d sampledPeak=%d%n",
                    log.readOpens(), decodes, log.validationOpens(), log.validationDecodes(), peak.get());
        }
    }

    @Test
    void deletingAQueueReleasesDecodedColdCacheFromMemoryPressure() throws Exception {
        Path root = tempDir.resolve("cold-cache-delete");
        AmqpServerProperties writerProperties = properties(64L << 20, 32L << 20);
        writerProperties.setConfirmBatchCount(4);
        writerProperties.setConfirmBatchWait(Duration.ofMillis(500));
        writerProperties.validate();
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            var broker = new AmqpBroker(writerProperties, store);
            var session = broker.openChannel(1, 1, new RecordingSink());
            declare(broker, session, true);
            broker.confirmSelect(session, new ConfirmSelect(1, false));
            for (int i = 0; i < 4; i++) {
                publish(broker, session, 512, true);
            }
            broker.releaseChannel(session);
            broker.connectionClosed(1);
        }

        AmqpServerProperties coldProperties = properties(512, 0);
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            var broker = new AmqpBroker(coldProperties, store);
            var sink = new RecordingSink();
            var session = broker.openChannel(1, 1, sink);
            broker.declare(session, new QueueDeclare(1, 0, QUEUE, false, true, false, false, false, Map.of()));
            broker.basicGet(session, new BasicGet(1, 0, QUEUE, true));
            assertTrue(broker.resourceSnapshot().backpressured(),
                    "the decoded batch cache plus retained messages exceeds the tiny high watermark");

            broker.delete(session, new QueueDelete(1, 0, QUEUE, false, false, false));

            assertEquals(0, broker.resourceSnapshot().retainedBytes());
            assertFalse(broker.resourceSnapshot().backpressured(),
                    "closing the log clears its decoded cache and must release memory pressure");
        }
    }

    @Test
    void unackedSlowConsumerStopsAtDeliveryByteWindowThenAcksDrainAndResumeProducer() {
        AmqpServerProperties properties = properties(1_300, 500);
        AmqpBroker broker = new AmqpBroker(properties);
        RecordingSink producerSink = new RecordingSink();
        AmqpBroker.ChannelSession producer = broker.openChannel(1, 1, producerSink);
        declare(broker, producer, false);
        for (int index = 0; index < 3; index++) {
            publish(broker, producer, 300, false);
        }

        BrokerResourceSnapshot beforeConsumer = broker.resourceSnapshot();
        assertEquals(3, beforeConsumer.retainedMessages());
        long perMessage = beforeConsumer.retainedBytes() / 3;
        assertTrue(perMessage > 300, "accounting includes frame payloads and per-message overhead");
        assertTrue(beforeConsumer.retainedBytes() > properties.getMemoryHighWatermarkBytes());
        assertTrue(beforeConsumer.backpressured());
        assertTrue(producerSink.readsPaused, "a publisher-only connection is paused at the high mark");

        RecordingSink consumerSink = new RecordingSink();
        AmqpBroker.ChannelSession consumer = broker.openChannel(2, 1, consumerSink);
        broker.qos(consumer, new BasicQos(1, 0, 100, false));
        broker.consume(consumer, new BasicConsume(1, 0, QUEUE, "slow", false, false, false, false, Map.of()));
        List<BasicDeliver> firstDeliveries = deliveries(consumerSink);
        assertTrue(firstDeliveries.size() > 1 && firstDeliveries.size() < 3,
                "prefetch=100 allows more than one message, but the byte window must stop before all three");
        assertFalse(consumerSink.readsPaused, "a connection with a consumer must stay readable so it can ack");
        BrokerResourceSnapshot afterConsume = broker.resourceSnapshot();
        assertEquals(beforeConsumer.retainedBytes(), afterConsume.retainedBytes(),
                "delivery moves ownership to unacked without retaining a second logical copy");
        assertEquals(3, afterConsume.retainedMessages());
        assertTrue(afterConsume.deliveryOutstandingBytes() > 0);
        assertTrue(afterConsume.deliveryOutstandingBytes() <= properties.getMemoryHighWatermarkBytes(),
                "ack-requiring deliveries stay below the byte window after admitting the first message");
        assertTrue(afterConsume.peakDeliveryOutstandingBytes() >= afterConsume.deliveryOutstandingBytes());
        assertTrue(afterConsume.peakRetainedBytes() >= beforeConsumer.retainedBytes());
        assertTrue(afterConsume.pressureEntries() >= 1);

        int nextToAck = 0;
        while (nextToAck < 3) {
            List<BasicDeliver> deliveries = deliveries(consumerSink);
            assertTrue(nextToAck < deliveries.size(), "settlement must wake ready deliveries in the freed window");
            broker.ack(consumer, new BasicAck(1, deliveries.get(nextToAck).deliveryTag(), false));
            nextToAck++;
        }
        assertEquals(3, deliveries(consumerSink).size());
        BrokerResourceSnapshot drained = broker.resourceSnapshot();
        assertEquals(0, drained.retainedBytes());
        assertEquals(0, drained.retainedMessages());
        assertEquals(0, drained.deliveryOutstandingBytes());
        assertFalse(drained.backpressured());
        assertFalse(producerSink.readsPaused, "crossing the low mark resumes the paused publisher");
        assertEquals(1, drained.pressureEntries());
        assertTrue(drained.pressureExits() >= 1);
        assertEquals(3L * perMessage, drained.peakRetainedBytes());
    }

    @Test
    void noAckIgnoresPrefetchCountButOutstandingWritesStillBoundDeliveryMemory() {
        AmqpServerProperties properties = properties(1_300, 500);
        AmqpBroker broker = new AmqpBroker(properties);
        RecordingSink producerSink = new RecordingSink();
        AmqpBroker.ChannelSession producer = broker.openChannel(1, 1, producerSink);
        declare(broker, producer, false);
        for (int index = 0; index < 3; index++) {
            publish(broker, producer, 300, false);
        }
        long perMessage = broker.resourceSnapshot().retainedBytes() / 3;

        DeferredSink slowNoAckSink = new DeferredSink();
        AmqpBroker.ChannelSession consumer = broker.openChannel(2, 1, slowNoAckSink);
        broker.qos(consumer, new BasicQos(1, 0, 1, false));
        broker.consume(consumer, new BasicConsume(1, 0, QUEUE, "auto", false, true, false, false, Map.of()));

        int deliveriesBeforeWrites = deliveries(slowNoAckSink).size();
        assertTrue(deliveriesBeforeWrites > 1,
                "AMQP noAck ignores the prefetch-count limit and still keeps delivering");
        assertTrue(deliveriesBeforeWrites < 3,
                "pending outbound writes remain bounded even though noAck has no manual ack window");
        BrokerResourceSnapshot pending = broker.resourceSnapshot();
        assertEquals((long) deliveriesBeforeWrites * perMessage, pending.deliveryOutstandingBytes());
        assertEquals(3, pending.retainedMessages());
        assertEquals(2 * deliveriesBeforeWrites, slowNoAckSink.pendingWrites.size(),
                "each delivery owns one tracked method fence and one tracked content fence");

        int completed = 0;
        while (completed < 3) {
            assertFalse(slowNoAckSink.pendingWrites.isEmpty(), "more deliveries are sent as write credit returns");
            DeferredWrite method = slowNoAckSink.pendingWrites.removeFirst();
            DeferredWrite content = slowNoAckSink.pendingWrites.removeFirst();
            method.succeed();
            content.succeed();
            completed++;
            if (completed < 3) {
                assertTrue(deliveries(slowNoAckSink).size() > completed,
                        "completion must pump the next message without waiting for another client command");
            }
        }
        assertEquals(3, deliveries(slowNoAckSink).size());
        BrokerResourceSnapshot drained = broker.resourceSnapshot();
        assertEquals(0, drained.retainedBytes());
        assertEquals(0, drained.deliveryOutstandingBytes());
        assertEquals(0, drained.retainedMessages());
        assertFalse(drained.backpressured());
        assertFalse(producerSink.readsPaused, "all noAck completions release memory and resume the publisher");
    }

    @Test
    void basicGetDoesNotOverrunTheDeliveryByteWindowAndAckMakesItAvailableAgain() {
        AmqpServerProperties properties = properties(1_300, 500);
        AmqpBroker broker = new AmqpBroker(properties);
        RecordingSink producerSink = new RecordingSink();
        AmqpBroker.ChannelSession producer = broker.openChannel(1, 1, producerSink);
        declare(broker, producer, false);
        for (int index = 0; index < 3; index++) {
            publish(broker, producer, 300, false);
        }
        long perMessage = broker.resourceSnapshot().retainedBytes() / 3;

        RecordingSink getSink = new RecordingSink();
        AmqpBroker.ChannelSession getter = broker.openChannel(2, 1, getSink);
        broker.basicGet(getter, new BasicGet(1, 0, QUEUE, false));
        broker.basicGet(getter, new BasicGet(1, 0, QUEUE, false));
        broker.basicGet(getter, new BasicGet(1, 0, QUEUE, false));
        List<AmqpCommand> replies = new ArrayList<>(getSink.commands);
        assertEquals(2, replies.stream().filter(BasicGetOk.class::isInstance).count(),
                "two messages fit in the 1300-byte global window; the third would exceed it");
        assertEquals(1, replies.stream().filter(BasicGetEmpty.class::isInstance).count(),
                "a get that cannot fit the window is answered with get-empty, not a connection error");
        BrokerResourceSnapshot held = broker.resourceSnapshot();
        assertEquals(2 * perMessage, held.deliveryOutstandingBytes());
        assertEquals(3, held.retainedMessages(), "a rejected get must not remove a ready message");

        BasicGetOk first = (BasicGetOk) replies.stream().filter(BasicGetOk.class::isInstance).findFirst().orElseThrow();
        broker.ack(getter, new BasicAck(1, first.deliveryTag(), false));
        broker.basicGet(getter, new BasicGet(1, 0, QUEUE, false));
        assertEquals(3, getSink.commands.stream().filter(BasicGetOk.class::isInstance).count());
        assertEquals(2 * perMessage, broker.resourceSnapshot().deliveryOutstandingBytes(),
                "the ack released one window slot; the new get refilled it without exceeding the limit");
    }

    @Test
    void aSlowConsumerOnOneChannelCannotSpendAnotherConsumersDeliveryByteWindow() {
        AmqpServerProperties properties = properties(1_300, 500);
        AmqpBroker broker = new AmqpBroker(properties);
        RecordingSink producerSink = new RecordingSink();
        AmqpBroker.ChannelSession producer = broker.openChannel(1, 1, producerSink);
        declare(broker, producer, false);
        declareNamed(broker, producer, "t09.other", false);
        publishNamed(broker, producer, "t09.other", 300, false);
        publish(broker, producer, 300, false);
        publish(broker, producer, 300, false);
        long perMessage = broker.resourceSnapshot().retainedBytes() / 3;
        assertTrue(broker.resourceSnapshot().backpressured());

        RecordingSink slowSink = new RecordingSink();
        AmqpBroker.ChannelSession slow = broker.openChannel(2, 1, slowSink);
        broker.qos(slow, new BasicQos(1, 0, 1, false));
        broker.consume(slow, new BasicConsume(1, 0, QUEUE, "slow", false, false, false, false, Map.of()));
        assertTrue(deliveries(slowSink).size() >= 1);
        assertEquals(1, deliveries(slowSink).size(), "the slow channel uses its own bounded window");

        RecordingSink independentSink = new RecordingSink();
        AmqpBroker.ChannelSession independent = broker.openChannel(3, 1, independentSink);
        broker.qos(independent, new BasicQos(1, 0, 100, false));
        broker.consume(independent, new BasicConsume(1, 0, "t09.other", "other", false, false,
                false, false, Map.of()));
        assertTrue(deliveries(independentSink).size() >= 1,
                "an unrelated consumer must not be starved by another consumer's unacked byte window");
        assertEquals((deliveries(slowSink).size() + deliveries(independentSink).size()) * perMessage,
                broker.resourceSnapshot().deliveryOutstandingBytes(),
                "the monitor still reports the broker-wide sum of all outstanding deliveries");
    }

    @Test
    void manualAckBasicGetKeepsAPublishingConnectionReadableUntilItsSettlementDrainsPressure() {
        AmqpServerProperties properties = properties(900, 500);
        AmqpBroker broker = new AmqpBroker(properties);
        RecordingSink sink = new RecordingSink();
        AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
        declare(broker, session, false);
        publish(broker, session, 300, false);
        broker.basicGet(session, new BasicGet(1, 0, QUEUE, false));
        long perMessage = broker.resourceSnapshot().retainedBytes();
        assertEquals(1, getOks(sink).size());
        publish(broker, session, 300, false);
        broker.basicGet(session, new BasicGet(1, 0, QUEUE, false));
        publish(broker, session, 300, false);
        BrokerResourceSnapshot high = broker.resourceSnapshot();
        assertTrue(high.backpressured());
        assertEquals(3 * perMessage, high.retainedBytes());
        assertEquals(2 * perMessage, high.deliveryOutstandingBytes());
        assertFalse(sink.readsPaused,
                "a manual-ack basic.get still needs inbound ack frames, so its TCP reads must stay enabled");

        BasicGetOk first = getOks(sink).get(0);
        BasicGetOk second = getOks(sink).get(1);
        broker.ack(session, new BasicAck(1, first.deliveryTag(), false));
        assertFalse(sink.readsPaused,
                "the second unacked basic.get still requires settlement on this same connection");
        assertTrue(broker.resourceSnapshot().backpressured());
        assertEquals(2 * perMessage, broker.resourceSnapshot().retainedBytes());
        broker.ack(session, new BasicAck(1, second.deliveryTag(), false));
        assertFalse(broker.resourceSnapshot().backpressured(),
                "the remaining ready message retains less than the low watermark");
        assertEquals(perMessage, broker.resourceSnapshot().retainedBytes());
        broker.basicGet(session, new BasicGet(1, 0, QUEUE, false));
        BasicGetOk third = getOks(sink).get(2);
        broker.ack(session, new BasicAck(1, third.deliveryTag(), false));
        BrokerResourceSnapshot drained = broker.resourceSnapshot();
        assertEquals(0, drained.retainedBytes());
        assertEquals(0, drained.deliveryOutstandingBytes());
        assertFalse(drained.backpressured());
        assertFalse(sink.readsPaused);
    }

    @Test
    void cancelledConsumerWithUnackedDeliveriesKeepsItsPublishingConnectionReadable() {
        // 900 admits two 444-byte accounted deliveries in the consumer window and the
        // third publish then pushes retained memory over the high mark.
        AmqpServerProperties properties = properties(900, 100);
        AmqpBroker broker = new AmqpBroker(properties);
        RecordingSink sink = new RecordingSink();
        AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
        declare(broker, session, false);
        broker.qos(session, new BasicQos(1, 0, 10, false));
        broker.consume(session, new BasicConsume(1, 0, QUEUE, "mixed-manual", false, false,
                false, false, Map.of()));
        publish(broker, session, 300, false);
        publish(broker, session, 300, false);
        publish(broker, session, 300, false);
        assertTrue(broker.resourceSnapshot().backpressured());
        List<BasicDeliver> unacked = deliveries(sink);
        assertEquals(2, unacked.size());
        assertFalse(sink.readsPaused);

        broker.cancel(session, new BasicCancel(1, "mixed-manual", false));
        assertTrue(broker.resourceSnapshot().backpressured(),
                "the cancelled consumer's unacked messages still retain the backlog");
        assertTrue(broker.resourceSnapshot().deliveryOutstandingBytes() > 0);
        assertFalse(sink.readsPaused,
                "cancelling a consumer does not remove the inbound ack obligation for its unacked messages");
        broker.ack(session, new BasicAck(1, unacked.get(0).deliveryTag(), false));
        assertFalse(sink.readsPaused, "one remaining unacked delivery still needs its ack read");
        broker.basicGet(session, new BasicGet(1, 0, QUEUE, false));
        BasicGetOk third = getOks(sink).get(0);
        assertEquals(1, getOks(sink).size());
        broker.ack(session, new BasicAck(1, unacked.get(1).deliveryTag(), false));
        assertFalse(sink.readsPaused, "the manual basic.get still needs its ack read");
        broker.ack(session, new BasicAck(1, third.deliveryTag(), false));
        assertFalse(broker.resourceSnapshot().backpressured());
        assertFalse(sink.readsPaused);
    }

    @Test
    void aNewPublisherConnectionIsRejectedWhileBackpressureIsAlreadyActive() {
        AmqpServerProperties properties = properties(650, 100);
        AmqpBroker broker = new AmqpBroker(properties);
        RecordingSink firstSink = new RecordingSink();
        AmqpBroker.ChannelSession first = broker.openChannel(1, 1, firstSink);
        declare(broker, first, false);
        publish(broker, first, 300, false);
        publish(broker, first, 300, false);
        assertTrue(broker.resourceSnapshot().backpressured());
        assertTrue(firstSink.readsPaused);
        long retainedAtHigh = broker.resourceSnapshot().retainedBytes();

        RecordingSink lateSink = new RecordingSink();
        AmqpBroker.ChannelSession late = broker.openChannel(2, 1, lateSink);
        AmqpProtocolException rejected = assertThrows(AmqpProtocolException.class,
                () -> publish(broker, late, 300, false));
        assertEquals(506, rejected.replyCode());
        assertTrue(rejected.replyText().contains("backpressure"));
        BrokerResourceSnapshot unchanged = broker.resourceSnapshot();
        assertEquals(retainedAtHigh, unchanged.retainedBytes(),
                "a connection arriving after the high mark must not admit a full extra message");
        assertEquals(2, unchanged.retainedMessages());
        assertEquals(1, unchanged.pausedConnections());
    }

    @Test
    void storageHighWatermarkPausesPublisherAndResumesAfterWholeSegmentsReclaim() throws Exception {
        long tinyMemoryLimit = 16L * 1024 * 1024;
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMemoryHighWatermarkBytes(tinyMemoryLimit);
        properties.setMemoryLowWatermarkBytes(tinyMemoryLimit / 2);
        properties.setStorageHighWatermarkBytes(500);
        properties.setStorageLowWatermarkBytes(100);
        properties.validate();

        try (LogStore store = new LogStore(tempDir.resolve("logs"),
                new LogConfig(256, 128, 1_000_000))) {
            AmqpBroker broker = new AmqpBroker(properties, store);
            RecordingSink producerSink = new RecordingSink();
            AmqpBroker.ChannelSession producer = broker.openChannel(1, 1, producerSink);
            declare(broker, producer, true);

            int published = 0;
            while (!broker.resourceSnapshot().backpressured() && published < 20) {
                publish(broker, producer, 200, true);
                published++;
            }
            BrokerResourceSnapshot high = broker.resourceSnapshot();
            assertTrue(published > 1, "one small message must not reach the test's storage high mark");
            assertTrue(high.storageBytes() >= 500);
            assertTrue(high.retainedBytes() < tinyMemoryLimit,
                    "the pause in this test is caused by durable bytes, not the much larger memory allowance");
            assertTrue(high.backpressured());
            assertTrue(producerSink.readsPaused);
            assertEquals(published, high.retainedMessages());

            RecordingSink consumerSink = new RecordingSink();
            AmqpBroker.ChannelSession consumer = broker.openChannel(2, 1, consumerSink);
            broker.consume(consumer, new BasicConsume(1, 0, QUEUE, "drain", false, true, false, false, Map.of()));
            assertEquals(published, deliveries(consumerSink).size());
            BrokerResourceSnapshot drained = broker.resourceSnapshot();
            assertEquals(0, drained.retainedBytes());
            assertEquals(0, drained.retainedMessages());
            assertEquals(0, drained.deliveryOutstandingBytes());
            assertTrue(drained.storageBytes() <= 100, "full acknowledgement reclaims every small segment");
            assertFalse(drained.backpressured());
            assertFalse(producerSink.readsPaused);
            assertTrue(drained.peakStorageBytes() >= high.storageBytes());
            assertTrue(drained.pressureExits() >= 1);
        }
    }

    @Test
    void mixedProducerConsumerConnectionFailsClosedOnlyWhileBackpressured() {
        AmqpServerProperties properties = properties(1_300, 500);
        AmqpBroker broker = new AmqpBroker(properties);
        RecordingSink sink = new RecordingSink();
        AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
        declare(broker, session, false);
        broker.consume(session, new BasicConsume(1, 0, QUEUE, "mixed", false, false, false, false, Map.of()));

        int published = 0;
        while (!broker.resourceSnapshot().backpressured() && published < 10) {
            publish(broker, session, 300, false);
            published++;
        }
        assertTrue(broker.resourceSnapshot().backpressured());
        assertFalse(sink.readsPaused,
                "TCP backpressure cannot be applied to only the publish direction of a mixed connection");
        long beforeRejected = broker.resourceSnapshot().retainedMessages();
        AmqpProtocolException rejected = assertThrows(AmqpProtocolException.class,
                () -> publish(broker, session, 300, false));
        assertEquals(506, rejected.replyCode());
        assertTrue(rejected.replyText().contains("backpressure"), rejected.replyText());
        assertEquals(beforeRejected, broker.resourceSnapshot().retainedMessages(),
                "the fail-closed publish must not be partially enqueued");

        List<BasicDeliver> deliveries = deliveries(sink);
        broker.ack(session, new BasicAck(1, deliveries.get(0).deliveryTag(), false));
        for (int index = 1; index < deliveries.size(); index++) {
            broker.ack(session, new BasicAck(1, deliveries.get(index).deliveryTag(), false));
        }
        while (broker.resourceSnapshot().backpressured()) {
            deliveries = deliveries(sink);
            for (BasicDeliver delivery : deliveries) {
                broker.ack(session, new BasicAck(1, delivery.deliveryTag(), false));
            }
            if (deliveries.isEmpty()) {
                break;
            }
        }
        assertFalse(broker.resourceSnapshot().backpressured());
        publish(broker, session, 300, false);
        assertTrue(broker.resourceSnapshot().retainedMessages() > 0);
    }

    @Test
    void memoryPressureReleasesBelowItsLowMarkWhenStorageNeverReachedItsHighMark() throws Exception {
        long memoryHigh = 3_000;
        long memoryLow = 2_000;
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMemoryHighWatermarkBytes(memoryHigh);
        properties.setMemoryLowWatermarkBytes(memoryLow);
        properties.setStorageHighWatermarkBytes(10_000);
        properties.setStorageLowWatermarkBytes(100);
        properties.validate();
        try (LogStore store = new LogStore(tempDir.resolve("memory-deadband-storage"),
                new LogConfig(1024 * 1024, 4096, 1_000_000))) {
            AmqpBroker broker = new AmqpBroker(properties, store);
            RecordingSink producerSink = new RecordingSink();
            AmqpBroker.ChannelSession producer = broker.openChannel(1, 1, producerSink);
            declare(broker, producer, true);
            for (int index = 0; index < 5; index++) {
                publish(broker, producer, 512, true);
            }
            BrokerResourceSnapshot high = broker.resourceSnapshot();
            assertTrue(high.retainedBytes() >= memoryHigh);
            assertTrue(high.storageBytes() > 100 && high.storageBytes() < 10_000,
                    "storage sits strictly inside its low/high dead band and never caused pressure");
            assertTrue(high.backpressured());

            RecordingSink getSink = new RecordingSink();
            AmqpBroker.ChannelSession getter = broker.openChannel(2, 1, getSink);
            for (int index = 0; index < 4; index++) {
                broker.basicGet(getter, new BasicGet(1, 0, QUEUE, true));
            }
            BrokerResourceSnapshot released = broker.resourceSnapshot();
            assertTrue(released.retainedBytes() <= memoryLow);
            assertTrue(released.storageBytes() > 100 && released.storageBytes() < 10_000,
                    "the last unacknowledged message still retains the same durable segment");
            assertFalse(released.backpressured(),
                    "memory hysteresis must not wait for an unrelated storage signal that never fired");
            assertFalse(producerSink.readsPaused);
        }
    }

    @Test
    void storagePressureReleasesWhenMemoryNeverReachedItsHighMarkAndOnlyItsDeadBandRemains() throws Exception {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMemoryHighWatermarkBytes(10_000);
        properties.setMemoryLowWatermarkBytes(100);
        properties.setStorageHighWatermarkBytes(1_500);
        properties.setStorageLowWatermarkBytes(500);
        properties.validate();
        try (LogStore store = new LogStore(tempDir.resolve("storage-deadband-memory"),
                new LogConfig(1024 * 1024, 4096, 1_000_000))) {
            AmqpBroker broker = new AmqpBroker(properties, store);
            RecordingSink producerSink = new RecordingSink();
            AmqpBroker.ChannelSession producer = broker.openChannel(1, 1, producerSink);
            declare(broker, producer, true);
            declareNamed(broker, producer, "other", false);
            publishNamed(broker, producer, "other", 512, false);
            publishNamed(broker, producer, "other", 512, false);
            for (int index = 0; index < 3; index++) {
                publish(broker, producer, 512, true);
            }
            BrokerResourceSnapshot high = broker.resourceSnapshot();
            assertTrue(high.storageBytes() >= 1_500);
            assertTrue(high.retainedBytes() > 100 && high.retainedBytes() < 10_000,
                    "memory sits strictly inside its low/high dead band and never caused pressure");
            assertTrue(high.backpressured());

            RecordingSink getSink = new RecordingSink();
            AmqpBroker.ChannelSession getter = broker.openChannel(2, 1, getSink);
            for (int index = 0; index < 3; index++) {
                broker.basicGet(getter, new BasicGet(1, 0, QUEUE, true));
            }
            BrokerResourceSnapshot released = broker.resourceSnapshot();
            assertEquals(0, released.storageBytes());
            assertTrue(released.retainedBytes() > 100 && released.retainedBytes() < 10_000,
                    "two transient messages remain in memory, but memory pressure never fired");
            assertFalse(released.backpressured(),
                    "storage hysteresis must not wait for an unrelated memory signal that never fired");
            assertFalse(producerSink.readsPaused);
        }
    }

    @Test
    void ackNackRequeuePurgeCloseAndDeleteKeepAccountingBalanced() {
        AmqpServerProperties properties = properties(1024 * 1024, 512 * 1024);
        AmqpBroker broker = new AmqpBroker(properties);
        RecordingSink producerSink = new RecordingSink();
        AmqpBroker.ChannelSession producer = broker.openChannel(1, 1, producerSink);
        declare(broker, producer, false);
        for (int index = 0; index < 5; index++) {
            publish(broker, producer, 300, false);
        }
        long perMessage = broker.resourceSnapshot().retainedBytes() / 5;

        RecordingSink consumerSink = new RecordingSink();
        AmqpBroker.ChannelSession consumer = broker.openChannel(2, 1, consumerSink);
        broker.qos(consumer, new BasicQos(1, 0, 10, false));
        broker.consume(consumer, new BasicConsume(1, 0, QUEUE, "settlements", false, false,
                false, false, Map.of()));
        List<BasicDeliver> delivered = deliveries(consumerSink);
        assertEquals(5, delivered.size());
        assertEquals(5 * perMessage, broker.resourceSnapshot().retainedBytes());
        assertEquals(5 * perMessage, broker.resourceSnapshot().deliveryOutstandingBytes(),
                "moving ready messages to unacked keeps one retained copy and reserves delivery credit");

        broker.ack(consumer, new BasicAck(1, delivered.get(1).deliveryTag(), true));
        assertEquals(3 * perMessage, broker.resourceSnapshot().retainedBytes());
        assertEquals(3 * perMessage, broker.resourceSnapshot().deliveryOutstandingBytes());

        broker.nack(consumer, new BasicNack(1, delivered.get(2).deliveryTag(), false, true));
        assertEquals(3 * perMessage, broker.resourceSnapshot().retainedBytes(), "requeue must not double count");
        assertEquals(3 * perMessage, broker.resourceSnapshot().deliveryOutstandingBytes());
        BasicDeliver redelivered = deliveries(consumerSink).get(deliveries(consumerSink).size() - 1);
        assertTrue(redelivered.redelivered());

        broker.nack(consumer, new BasicNack(1, delivered.get(3).deliveryTag(), false, false));
        broker.nack(consumer, new BasicNack(1, delivered.get(4).deliveryTag(), false, false));
        assertEquals(perMessage, broker.resourceSnapshot().retainedBytes());
        assertEquals(perMessage, broker.resourceSnapshot().deliveryOutstandingBytes());

        broker.cancel(consumer, new BasicCancel(1, "settlements", false));
        broker.nack(consumer, new BasicNack(1, redelivered.deliveryTag(), false, true));
        assertEquals(perMessage, broker.resourceSnapshot().retainedBytes(),
                "a requeued manual delivery leaves the delivery window but remains ready");
        assertEquals(0, broker.resourceSnapshot().deliveryOutstandingBytes());
        assertEquals(1, broker.purge(producer, new QueuePurge(1, 0, QUEUE, false)));
        assertEquals(0, broker.resourceSnapshot().retainedBytes());
        assertEquals(0, broker.resourceSnapshot().retainedMessages());

        for (int index = 0; index < 2; index++) {
            publish(broker, producer, 300, false);
        }
        RecordingSink closingSink = new RecordingSink();
        AmqpBroker.ChannelSession closing = broker.openChannel(3, 1, closingSink);
        broker.consume(closing, new BasicConsume(1, 0, QUEUE, "closing", false, false,
                false, false, Map.of()));
        assertEquals(2 * perMessage, broker.resourceSnapshot().retainedBytes());
        assertEquals(2 * perMessage, broker.resourceSnapshot().deliveryOutstandingBytes());
        broker.releaseChannel(closing);
        assertEquals(2 * perMessage, broker.resourceSnapshot().retainedBytes(),
                "channel-close requeue retains both logical messages once");
        assertEquals(0, broker.resourceSnapshot().deliveryOutstandingBytes());
        assertEquals(2, broker.purge(producer, new QueuePurge(1, 0, QUEUE, false)));

        for (int index = 0; index < 2; index++) {
            publish(broker, producer, 300, false);
        }
        RecordingSink doomedSink = new RecordingSink();
        AmqpBroker.ChannelSession doomed = broker.openChannel(4, 1, doomedSink);
        broker.consume(doomed, new BasicConsume(1, 0, QUEUE, "doomed", false, false,
                false, false, Map.of()));
        List<BasicDeliver> doomedDeliveries = deliveries(doomedSink);
        assertEquals(0, broker.delete(producer, new QueueDelete(1, 0, QUEUE, false, false, false)),
                "existing delete-count semantics count ready messages; both messages are in-flight unacked");
        assertEquals(2 * perMessage, broker.resourceSnapshot().retainedBytes(),
                "deleting a queue frees ready messages but not the channel's in-flight unacked copies");
        broker.ack(doomed, new BasicAck(1, doomedDeliveries.get(0).deliveryTag(), false));
        broker.ack(doomed, new BasicAck(1, doomedDeliveries.get(1).deliveryTag(), false));
        BrokerResourceSnapshot empty = broker.resourceSnapshot();
        assertEquals(0, empty.retainedBytes());
        assertEquals(0, empty.retainedMessages());
        assertEquals(0, empty.deliveryOutstandingBytes());
    }

    @Test
    void recoveredBacklogIsAccountedAtStartupAndDrainingItReleasesMemoryAndStorage() throws Exception {
        long memoryHigh = 1_000;
        long perMessage = 128 + 15 + 512;
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMemoryHighWatermarkBytes(memoryHigh);
        properties.setMemoryLowWatermarkBytes(500);
        properties.setStorageHighWatermarkBytes(1024 * 1024);
        properties.setStorageLowWatermarkBytes(512 * 1024);
        properties.validate();
        Path directory = tempDir.resolve("recovered-accounting");
        LogConfig config = new LogConfig(1024 * 1024, 4096, 1_000_000);
        try (LogStore first = new LogStore(directory, config)) {
            AmqpBroker broker = new AmqpBroker(properties(10_000, 500), first);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession producer = broker.openChannel(1, 1, sink);
            declare(broker, producer, true);
            for (int index = 0; index < 3; index++) {
                publish(broker, producer, 512, true);
            }
            assertEquals(3 * perMessage, broker.resourceSnapshot().retainedBytes());
            assertFalse(broker.resourceSnapshot().backpressured());
        }
        try (LogStore reopened = new LogStore(directory, config)) {
            AmqpBroker broker = new AmqpBroker(properties, reopened);
            BrokerResourceSnapshot recovered = broker.resourceSnapshot();
            assertEquals(3, recovered.retainedMessages());
            assertEquals(perMessage + 128, recovered.retainedBytes());
            assertFalse(recovered.backpressured());
            assertEquals(0, recovered.pausedConnections());

            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession consumer = broker.openChannel(1, 1, sink);
            broker.consume(consumer, new BasicConsume(1, 0, QUEUE, "recovered", false, true,
                    false, false, Map.of()));
            assertEquals(3, deliveries(sink).size());
            BrokerResourceSnapshot drained = broker.resourceSnapshot();
            assertEquals(0, drained.retainedBytes());
            assertEquals(0, drained.retainedMessages());
            assertEquals(0, drained.deliveryOutstandingBytes());
            assertEquals(0, drained.storageBytes());
            assertFalse(drained.backpressured());
            assertTrue(drained.peakRetainedBytes() <= memoryHigh);
        }
    }

    @Test
    void failedPurgeCannotLeakIntoNextAppend() throws Exception {
        try (var store = new LogStore(tempDir, LogConfig.defaults())) {
            var broker = new AmqpBroker(new AmqpServerProperties(), store);
            var producer = broker.openChannel(1, 1, new RecordingSink());
            declare(broker, producer, true);
            publish(broker, producer, 100, true);
            var tmp = java.nio.file.Files.createDirectory(store.queueDirectory(QUEUE).resolve("ack.checkpoint.tmp"));
            assertThrows(AmqpProtocolException.class, () -> broker.purge(producer, new QueuePurge(1, 0, QUEUE, false)));
            assertEquals(1, broker.resourceSnapshot().retainedMessages());
            assertFalse(store.openQueue(QUEUE).isAcknowledged(0));
            java.nio.file.Files.delete(tmp);
            publish(broker, producer, 100, true);
            assertEquals(0, store.openQueue(QUEUE).reclaimedThrough());
            assertEquals(2, broker.purge(producer, new QueuePurge(1, 0, QUEUE, false)));
        }
    }

    @Test
    void assemblingAndPausedPublishersCannotStartAnotherMessage() {
        var broker = new AmqpBroker(properties(1024, 512));
        var first = broker.openChannel(1, 1, new RecordingSink());
        var second = broker.openChannel(2, 1, new RecordingSink());
        declare(broker, first, false);
        broker.publishStart(first, new BasicPublish(1, 0, "", QUEUE, false, false));
        broker.receiveHeader(first, AmqpContentHeader.parse(contentHeader(1100, new byte[2])));
        assertTrue(broker.resourceSnapshot().assemblingBytes() >= 1100);
        assertThrows(AmqpProtocolException.class, () -> publish(broker, second, 1, false));
        broker.receiveBody(first, new byte[1100]);
        assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        assertThrows(AmqpProtocolException.class, () -> publish(broker, first, 1, false));
        assertEquals(1, broker.resourceSnapshot().retainedMessages());
    }

    @Test
    void coldBudgetIsSharedAcrossConnectionsAndReleasedOnAck() throws Exception {
        try (var store = new LogStore(tempDir, LogConfig.defaults())) {
            var broker = new AmqpBroker(new AmqpServerProperties(), store);
            var producer = broker.openChannel(1, 1, new RecordingSink());
            declare(broker, producer, true);
            for (int i = 0; i < 32; i++) publish(broker, producer, 65536, true);
        }
        try (var store = new LogStore(tempDir, LogConfig.defaults())) {
            var broker = new AmqpBroker(properties(131072, 65536), store);
            var first = broker.openChannel(1, 1, new RecordingSink());
            var get = new BasicGet(1, 0, QUEUE, false);
            broker.basicGet(first, get);
            for (int i = 2; i <= 30; i++) {
                var nextSink = new RecordingSink();
                var next = broker.openChannel(i, 1, nextSink);
                broker.basicGet(next, get);
                assertTrue(nextSink.commands.stream().anyMatch(BasicGetEmpty.class::isInstance),
                        "a get outside the shared window must return get-empty, channel=" + i);
            }
            assertTrue(broker.resourceSnapshot().peakRetainedBytes() <= 131072);
            broker.ack(first, new BasicAck(1, 1, false));
            broker.basicGet(first, get);
            assertEquals(31, broker.resourceSnapshot().retainedMessages());
        }
    }

    @Test
    void agedColdConsumerGetsATurnEvenWhileHotTrafficKeepsTheWindowFull() throws Exception {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMemoryHighWatermarkBytes(1_024);
        properties.setMemoryLowWatermarkBytes(512);
        properties.setStorageHighWatermarkBytes(1024 * 1024);
        properties.setStorageLowWatermarkBytes(512 * 1024);
        properties.validate();
        Path directory = tempDir.resolve("cold-starvation");
        try (LogStore first = new LogStore(directory, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(10_000, 500), first);
            var producer = broker.openChannel(1, 1, new RecordingSink());
            declareNamed(broker, producer, "cold", true);
            publishNamed(broker, producer, "cold", 2_000, true);
        }
        try (LogStore reopened = new LogStore(directory, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties, reopened);
            RecordingSink hotSink = new RecordingSink();
            RecordingSink coldSink = new RecordingSink();
            var hotConsumer = broker.openChannel(2, 1, hotSink);
            var coldConsumer = broker.openChannel(3, 1, coldSink);
            var producer = broker.openChannel(4, 1, new RecordingSink());
            declareNamed(broker, producer, "hot", false);
            broker.qos(hotConsumer, new BasicQos(2, 0, 1, true));
            broker.consume(hotConsumer, new BasicConsume(2, 0, "hot", "hot", false,
                    false, false, false, Map.of()));
            publishNamed(broker, producer, "hot", 300, false);
            assertEquals(1, deliveries(hotSink).size());

            broker.consume(coldConsumer, new BasicConsume(3, 0, "cold", "cold", false,
                    false, false, false, Map.of()));
            assertTrue(deliveries(coldSink).isEmpty(),
                    "the 2 KiB cold message cannot be admitted while the hot delivery holds the window");
            long hotTag = deliveries(hotSink).getFirst().deliveryTag();
            for (int i = 0; i < 100 && deliveries(coldSink).isEmpty(); i++) {
                publishNamed(broker, producer, "hot", 300, false);
                broker.ack(hotConsumer, new BasicAck(2, hotTag, false));
                hotTag++;
            }
            assertEquals(1, deliveries(coldSink).size(),
                    "an aged cold consumer must be admitted instead of starving behind hot traffic");
        }
    }

    @Test
    void unsupportedPoliciesFailAndUnwritableConsumerResumes() {
        var broker = new AmqpBroker(new AmqpServerProperties());
        boolean[] writable = {false};
        var sink = new RecordingSink() {
            @Override public boolean isWritable() { return writable[0]; }
        };
        var channel = broker.openChannel(1, 1, sink);
        assertThrows(AmqpProtocolException.class, () -> broker.declare(channel,
                new QueueDeclare(1, 0, QUEUE, false, false, false, false, false, Map.of("x-message-ttl", 1))));
        declare(broker, channel, false);
        assertThrows(AmqpProtocolException.class, () -> broker.consume(channel,
                new BasicConsume(1, 0, QUEUE, "c", true, false, false, false, Map.of())));
        assertThrows(AmqpProtocolException.class, () -> broker.consume(channel,
                new BasicConsume(1, 0, QUEUE, "c", false, false, false, false, Map.of("x-priority", 1))));
        broker.consume(channel, new BasicConsume(1, 0, QUEUE, "c", false, false, false, false, Map.of()));
        publish(broker, channel, 12, false);
        assertTrue(deliveries(sink).isEmpty());
        writable[0] = true;
        broker.writable(channel);
        assertEquals(1, deliveries(sink).size());
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "mq.settlementProbe", matches = "true")
    void settlementProbe() {
        for (int idle : new int[]{0, 512}) {
            for (boolean multiple : new boolean[]{false, true}) {
                for (int run = 0; run < 4; run++) {
                    var broker = new AmqpBroker(new AmqpServerProperties());
                    var session = broker.openChannel(1, 1, new RecordingSink());
                    declare(broker, session, false);
                    for (int i = 0; i < idle; i++) broker.openChannel(i + 2, 1, new RecordingSink());
                    int count = 8192;
                    for (int i = 0; i < count; i++) {
                        publish(broker, session, 0, false);
                        broker.basicGet(session, new BasicGet(1, 0, QUEUE, false));
                    }
                    long start = System.nanoTime();
                    for (int tag = 1; tag <= count; tag++) broker.ack(session, new BasicAck(1, tag, multiple));
                    long elapsed = System.nanoTime() - start;
                    assertEquals(0, broker.resourceSnapshot().retainedMessages());
                    System.out.printf("settlement idle=%d multiple=%s run=%d us=%d%n",
                            idle, multiple, run, elapsed / 1000);
                }
            }
        }
    }

    @Test
    void deliveryBatchingStaysBoundedAfterOperationBudgetIsExhausted() throws Exception {
        try (LogStore store = new LogStore(tempDir.resolve("batch-limit"), LogConfig.defaults())) {
            var broker = new AmqpBroker(properties(64L << 20, 32L << 20), store);
            var sink = new RecordingSink();
            var session = broker.openChannel(1, 1, sink);
            declare(broker, session, true);
            for (int i = 0; i < 100; i++) {
                publish(broker, session, 32, true);
            }
            var log = store.openQueue(QUEUE);
            broker.consume(session, new BasicConsume(1, 0, QUEUE, "bounded", false, false,
                    false, false, Map.of()));

            assertEquals(100, deliveries(sink).size());
            assertEquals(40, log.checkpointWrites(),
                    "four batches of at most 16 messages followed by one attempt checkpoint per "
                            + "single delivery once the 64-send operation budget is exhausted");
        }
    }

    private static AmqpServerProperties properties(long memoryHigh, long memoryLow) {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMaxMessageSize(1_048_576);
        properties.setMemoryHighWatermarkBytes(memoryHigh);
        properties.setMemoryLowWatermarkBytes(memoryLow);
        properties.validate();
        return properties;
    }

    private static void declare(AmqpBroker broker, AmqpBroker.ChannelSession session, boolean durable) {
        declareNamed(broker, session, QUEUE, durable);
    }

    private static void declareNamed(AmqpBroker broker, AmqpBroker.ChannelSession session,
                                     String queue, boolean durable) {
        broker.declare(session, new QueueDeclare(1, 0, queue, false, durable, false, false, false, Map.of()));
    }

    private static void publish(AmqpBroker broker, AmqpBroker.ChannelSession session,
                                int bodySize, boolean persistent) {
        publishNamed(broker, session, QUEUE, bodySize, persistent);
    }

    private static void publishNamed(AmqpBroker broker, AmqpBroker.ChannelSession session, String queue,
                                     int bodySize, boolean persistent) {
        broker.publishStart(session, new BasicPublish(1, 0, "", queue, false, false));
        byte[] properties = persistent ? new byte[]{0x10, 0x00, 0x02} : new byte[]{0x00, 0x00};
        byte[] header = contentHeader(bodySize, properties);
        broker.receiveHeader(session, AmqpContentHeader.parse(header));
        if (bodySize > 0) {
            broker.receiveBody(session, new byte[bodySize]);
        }
    }

    private static byte[] contentHeader(long bodySize, byte[] properties) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(0);
        out.write(60);
        out.write(0);
        out.write(0);
        for (int shift = 56; shift >= 0; shift -= 8) {
            out.write((int) ((bodySize >>> shift) & 0xFF));
        }
        out.writeBytes(properties);
        return out.toByteArray();
    }

    private static List<BasicDeliver> deliveries(RecordingSink sink) {
        return sink.commands.stream()
                .filter(BasicDeliver.class::isInstance)
                .map(BasicDeliver.class::cast)
                .toList();
    }

    private static List<BasicDeliver> deliveries(DeferredSink sink) {
        return sink.commands.stream()
                .filter(BasicDeliver.class::isInstance)
                .map(BasicDeliver.class::cast)
                .toList();
    }

    private static List<BasicGetOk> getOks(RecordingSink sink) {
        return sink.commands.stream()
                .filter(BasicGetOk.class::isInstance)
                .map(BasicGetOk.class::cast)
                .toList();
    }

    private static class RecordingSink implements AmqpBroker.Sink {
        final List<AmqpCommand> commands = new ArrayList<>();
        boolean active = true;
        boolean readsPaused;

        @Override
        public void send(AmqpCommand command) {
            commands.add(command);
        }

        @Override
        public void sendContent(byte[] headerPayload, byte[] body) {
        }

        @Override
        public boolean isActive() {
            return active;
        }

        @Override
        public int maxFrameSize() {
            return FRAME_MAX;
        }

        @Override
        public void setReadsPaused(boolean paused) {
            readsPaused = paused;
        }
    }

    /**
     * Models a slow socket: method/content writes stay pending until the test completes
     * their callbacks. Delivery still records commands in order so the test can count them.
     */
    private static final class DeferredSink extends RecordingSink {
        final ArrayDeque<DeferredWrite> pendingWrites = new ArrayDeque<>();

        @Override
        public AmqpBroker.WriteFence sendTracked(AmqpCommand command) {
            commands.add(command);
            DeferredWrite write = new DeferredWrite();
            pendingWrites.addLast(write);
            return write;
        }

        @Override
        public AmqpBroker.WriteFence sendContentTracked(byte[] headerPayload, byte[] body) {
            DeferredWrite write = new DeferredWrite();
            pendingWrites.addLast(write);
            return write;
        }
    }

    private static final class DeferredWrite implements AmqpBroker.WriteFence {
        private Runnable success;
        private boolean completed;

        @Override
        public void onComplete(Runnable success,
                               java.util.function.Consumer<Throwable> failure) {
            if (this.success != null) {
                throw new IllegalStateException("write listener registered twice");
            }
            this.success = success;
        }

        void succeed() {
            if (completed || success == null) {
                throw new IllegalStateException("write is not awaiting completion");
            }
            completed = true;
            success.run();
        }
    }
}
