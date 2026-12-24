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
                client.send(new ConnectionTuneOk(tune.channelMax(), tune.frameMax(), heartbeat));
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

        private void readContent(int expectedBodySize) throws IOException {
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
