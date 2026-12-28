package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicAck;
import com.project.mq.protocol.AmqpCommand.BasicNack;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.BasicQos;
import com.project.mq.protocol.AmqpCommand.ChannelOpen;
import com.project.mq.protocol.AmqpCommand.ConfirmSelect;
import com.project.mq.protocol.AmqpCommand.ConnectionOpen;
import com.project.mq.protocol.AmqpCommand.ConnectionStartOk;
import com.project.mq.protocol.AmqpCommand.ConnectionTuneOk;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpProtocolException;
import com.project.mq.protocol.AmqpProtocolHeader;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import com.project.mq.storage.LogStoreTestSupport;
import com.project.mq.storage.MessageContent;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.stream.ChunkedWriteHandler;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Regression coverage for the P1 findings in the 2026-12-27 review. */
class ReviewP1FixesTest {

    @TempDir
    Path root;

    private static class Sink implements AmqpBroker.Sink {
        final List<Integer> ids = new ArrayList<>();
        boolean paused;

        @Override public void send(AmqpCommand command) { }
        @Override public void sendContent(byte[] header, byte[] body) { ids.add((int) body[0]); }
        @Override public boolean isActive() { return true; }
        @Override public int maxFrameSize() { return 131_072; }
        @Override public void setReadsPaused(boolean value) { paused = value; }
    }

    private static QueueDeclare declare(String queue, boolean durable) {
        return new QueueDeclare(1, 0, queue, false, durable, false, false, false, Map.of());
    }

    private static byte[] header(long bodySize, int deliveryMode) {
        return ByteBuffer.allocate(15).putShort((short) 60).putShort((short) 0)
                .putLong(bodySize).putShort((short) 0x1000).put((byte) deliveryMode).array();
    }

    private static void publish(AmqpBroker broker, AmqpBroker.ChannelSession session,
                                String queue, int first, int length) {
        broker.publishStart(session, new BasicPublish(1, 0, "", queue, false, false));
        broker.receiveHeader(session, AmqpContentHeader.parse(header(length, 2)));
        byte[] body = new byte[length];
        body[0] = (byte) first;
        broker.receiveBody(session, body);
    }

    @Test
    void defaultMaxPersistentMessageFitsIn64MiBHeap() throws Exception {
        Path directory = root.resolve("large");
        try (LogStore store = LogStoreTestSupport.create(directory, LogConfig.defaults(), path -> false)) {
            AmqpServerProperties properties = new AmqpServerProperties();
            properties.setStorageDirectory(directory);
            properties.validate();
            AmqpBroker broker = new AmqpBroker(properties, store);
            AmqpBroker.ChannelSession publisher = broker.openChannel(1, 1, new Sink());
            broker.declare(publisher, declare("large", true));
            broker.confirmSelect(publisher, new ConfirmSelect(1, false));

            broker.publishStart(publisher, new BasicPublish(1, 0, "", "large", false, false));
            broker.receiveHeader(publisher,
                    AmqpContentHeader.parse(header(properties.getMaxMessageSize(), 2)));
            byte[] chunk = new byte[65_536];
            Arrays.fill(chunk, (byte) 0x5A);
            for (int written = 0; written < properties.getMaxMessageSize(); written += chunk.length) {
                broker.receiveBody(publisher, chunk);
            }

            assertEquals(1, store.openQueue("large").nextSequence());
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        }
    }

    @Test
    void excessiveEmptyBodyFramesAreRefusedBeforeCompletion() throws Exception {
        Path directory = root.resolve("empty-frames");
        try (LogStore store = LogStoreTestSupport.create(directory, LogConfig.defaults(), path -> false)) {
            AmqpServerProperties properties = new AmqpServerProperties();
            properties.setStorageDirectory(directory);
            properties.validate();
            AmqpBroker broker = new AmqpBroker(properties, store);
            AmqpBroker.ChannelSession publisher = broker.openChannel(1, 1, new Sink());
            broker.declare(publisher, declare("empty-frames", true));
            broker.publishStart(publisher, new BasicPublish(1, 0, "", "empty-frames", false, false));
            broker.receiveHeader(publisher, AmqpContentHeader.parse(header(1024, 2)));

            AmqpProtocolException refused = assertThrows(AmqpProtocolException.class, () -> {
                for (int i = 0; i < 5000; i++) {
                    broker.receiveBody(publisher, new byte[0]);
                }
            });
            assertEquals(506, refused.replyCode());
            broker.connectionClosed(1);
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        }
    }

    @Test
    void defaultMaxPersistentMessageIsReadableAfterRestart() throws Exception {
        Path directory = root.resolve("large-readback");
        int size = new AmqpServerProperties().getMaxMessageSize();
        try (LogStore store = LogStoreTestSupport.create(directory, LogConfig.defaults(), path -> false)) {
            AmqpServerProperties properties = new AmqpServerProperties();
            properties.setStorageDirectory(directory);
            properties.validate();
            AmqpBroker broker = new AmqpBroker(properties, store);
            AmqpBroker.ChannelSession publisher = broker.openChannel(1, 1, new Sink());
            broker.declare(publisher, declare("large-readback", true));
            broker.confirmSelect(publisher, new ConfirmSelect(1, false));
            broker.publishStart(publisher,
                    new BasicPublish(1, 0, "", "large-readback", false, false));
            broker.receiveHeader(publisher, AmqpContentHeader.parse(header(size, 2)));
            for (int offset = 0; offset < size; offset += 65_536) {
                byte[] chunk = new byte[Math.min(65_536, size - offset)];
                Arrays.fill(chunk, (byte) (offset >>> 16));
                broker.receiveBody(publisher, chunk);
            }
        }
        try (LogStore reopened = new LogStore(directory, LogConfig.defaults())) {
            MessageContent content = reopened.openQueue("large-readback").read(0)
                    .orElseThrow().content();
            byte[] body = content.body();
            assertEquals(size, body.length);
            assertEquals(0, body[0]);
            assertEquals((byte) ((size - 65_536) >>> 16), body[size - 1]);
        }
    }

    @Test
    void concurrentMaxPersistentMessagesAreEitherAdmittedOrRefusedButNeverOom() throws Exception {
        Path directory = root.resolve("large-concurrent");
        int size = new AmqpServerProperties().getMaxMessageSize();
        try (LogStore store = LogStoreTestSupport.create(directory, LogConfig.defaults(), path -> false)) {
            AmqpServerProperties properties = new AmqpServerProperties();
            properties.setStorageDirectory(directory);
            properties.validate();
            AmqpBroker broker = new AmqpBroker(properties, store);
            AmqpBroker.ChannelSession first = broker.openChannel(1, 1, new Sink());
            AmqpBroker.ChannelSession second = broker.openChannel(2, 1, new Sink());
            broker.declare(first, declare("large-concurrent", true));
            broker.confirmSelect(first, new ConfirmSelect(1, false));
            broker.confirmSelect(second, new ConfirmSelect(1, false));
            broker.publishStart(first, new BasicPublish(1, 0, "", "large-concurrent", false, false));
            broker.receiveHeader(first, AmqpContentHeader.parse(header(size, 2)));
            boolean secondAdmitted = true;
            try {
                broker.publishStart(second,
                        new BasicPublish(1, 0, "", "large-concurrent", false, false));
                broker.receiveHeader(second, AmqpContentHeader.parse(header(size, 2)));
            } catch (AmqpProtocolException refused) {
                secondAdmitted = false;
                assertEquals(506, refused.replyCode());
                broker.connectionClosed(2);
            }
            byte[] chunk = new byte[65_536];
            for (int written = 0; written < size; written += chunk.length) {
                broker.receiveBody(first, chunk);
                if (secondAdmitted) broker.receiveBody(second, chunk);
            }
            assertEquals(secondAdmitted ? 2 : 1, store.openQueue("large-concurrent").nextSequence());
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        }
    }

    @Test
    void retainedMaxMessagesDoNotOomWhenAnotherMaximumMessageArrives() {
        AmqpServerProperties properties = new AmqpServerProperties();
        int size = properties.getMaxMessageSize();
        // Let exactly two maximum-sized messages fit; the third must be refused by the
        // watermark check instead of the loop silently accepting everything.
        properties.setMemoryHighWatermarkBytes(2L * size);
        properties.setMemoryLowWatermarkBytes(size);
        AmqpBroker broker = new AmqpBroker(properties);
        AmqpBroker.ChannelSession publisher = broker.openChannel(1, 1, new Sink());
        broker.declare(publisher, declare("large-in-memory", false));
        int accepted = 0;
        boolean refused = false;
        byte[] chunk = new byte[65_536];
        for (int attempt = 0; attempt < 3 && !refused; attempt++) {
            try {
                broker.publishStart(publisher,
                        new BasicPublish(1, 0, "", "large-in-memory", false, false));
                broker.receiveHeader(publisher, AmqpContentHeader.parse(header(size, 2)));
                for (int written = 0; written < size; written += chunk.length) {
                    broker.receiveBody(publisher, chunk);
                }
                accepted++;
            } catch (AmqpProtocolException rejected) {
                assertEquals(506, rejected.replyCode());
                refused = true;
            }
        }

        assertTrue(accepted >= 1, "at least one maximum message must be admitted");
        assertEquals(2, accepted, "two maximum messages fit below the two-message watermark");
        assertTrue(refused, "the third maximum message must be refused while the first two are retained");
        if (refused) broker.connectionClosed(1);
        assertEquals(0, broker.resourceSnapshot().assemblingBytes(),
                "closing the refused connection must release its assembly reservation");
        AmqpBroker.ChannelSession observer = broker.openChannel(2, 1, new Sink());
        assertEquals(accepted, broker.declare(observer, new QueueDeclare(1, 0, "large-in-memory", true,
                false, false, false, false, Map.of())).messageCount());
    }

    @Test
    void sharedPrefetchNackWakesOtherConnectionConsumer() {
        AmqpBroker broker = new AmqpBroker(new AmqpServerProperties());
        Sink firstConsumer = new Sink();
        Sink secondConsumer = new Sink();
        AmqpBroker.ChannelSession first = broker.openChannel(1, 1, firstConsumer);
        AmqpBroker.ChannelSession second = broker.openChannel(2, 1, secondConsumer);
        AmqpBroker.ChannelSession publisher = broker.openChannel(3, 1, new Sink());
        broker.declare(publisher, declare("A", false));
        broker.declare(publisher, declare("B", false));
        broker.qos(first, new BasicQos(1, 0, 1, true));
        broker.consume(first, new AmqpCommand.BasicConsume(1, 0, "A", "a", false,
                false, false, false, Map.of()));
        broker.consume(first, new AmqpCommand.BasicConsume(1, 0, "B", "b", false,
                false, false, false, Map.of()));
        broker.consume(second, new AmqpCommand.BasicConsume(1, 0, "A", "c", false,
                false, false, false, Map.of()));
        publish(broker, publisher, "A", 1, 1);
        publish(broker, publisher, "B", 2, 1);
        broker.nack(first, new BasicNack(1, 1, false, true));

        assertEquals(List.of(1), secondConsumer.ids);
    }

    @Test
    void automaticCleanupFailureIsRetriedUntilBackpressureClears() throws Exception {
        Path directory = root.resolve("cleanup-retry");
        AtomicBoolean failing = new AtomicBoolean(true);
        try (LogStore store = LogStoreTestSupport.create(directory, LogConfig.defaults(),
                path -> failing.get())) {
            AmqpServerProperties properties = new AmqpServerProperties();
            properties.setStorageHighWatermarkBytes(1);
            properties.setStorageLowWatermarkBytes(0);
            AmqpBroker broker = new AmqpBroker(properties, store);
            AmqpBroker.ChannelSession owner = broker.openChannel(1, 1, new Sink());
            broker.declare(owner, new QueueDeclare(1, 0, "exclusive-q", false, true,
                    true, false, false, Map.of()));
            publish(broker, owner, "exclusive-q", 1, 100);
            assertTrue(broker.resourceSnapshot().backpressured());

            broker.connectionClosed(1);
            BrokerResourceSnapshot failed = broker.resourceSnapshot();
            assertTrue(failed.storageBytes() > 1);
            assertTrue(failed.backpressured());
            Path queueDirectory = store.queueDirectory("exclusive-q");
            assertTrue(Files.exists(queueDirectory.resolve(".deleting")));

            failing.set(false);
            broker.resampleStorage();

            BrokerResourceSnapshot recovered = broker.resourceSnapshot();
            assertEquals(0, recovered.storageBytes());
            assertFalse(recovered.backpressured());
            assertFalse(Files.exists(queueDirectory.resolve(".deleting")));
        }
    }

    @Test
    void cleanupRetryDoesNotRemoveANewGenerationWithTheSameName() throws Exception {
        Path directory = root.resolve("cleanup-generation");
        AtomicBoolean failing = new AtomicBoolean(true);
        try (LogStore store = LogStoreTestSupport.create(directory, LogConfig.defaults(),
                path -> failing.get())) {
            AmqpServerProperties properties = new AmqpServerProperties();
            properties.setStorageHighWatermarkBytes(1);
            properties.setStorageLowWatermarkBytes(0);
            AmqpBroker broker = new AmqpBroker(properties, store);
            AmqpBroker.ChannelSession owner = broker.openChannel(1, 1, new Sink());
            broker.declare(owner, new QueueDeclare(1, 0, "reused", false, true,
                    true, false, false, Map.of()));
            publish(broker, owner, "reused", 1, 100);
            broker.connectionClosed(1);

            failing.set(false);
            AmqpBroker.ChannelSession next = broker.openChannel(2, 1, new Sink());
            broker.declare(next, declare("reused", true));
            publish(broker, next, "reused", 2, 100);
            broker.resampleStorage();

            assertEquals(1, broker.declare(next, new QueueDeclare(1, 0, "reused", true,
                    true, false, false, false, Map.of())).messageCount());
            assertTrue(broker.resourceSnapshot().storageBytes() > 1);
        }
    }

    @Test
    void brokerDeliversMethodAndContentThroughOneFence() {
        AmqpBroker broker = new AmqpBroker(new AmqpServerProperties());
        List<String> calls = new ArrayList<>();
        AmqpBroker.Sink recording = (AmqpBroker.Sink) Proxy.newProxyInstance(
                AmqpBroker.Sink.class.getClassLoader(), new Class<?>[]{AmqpBroker.Sink.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "send" -> {
                        calls.add("send:" + ((AmqpCommand) arguments[0]).method().amqpName());
                        yield null;
                    }
                    case "sendContent", "setReadsPaused", "fail" -> {
                        calls.add(method.getName());
                        yield null;
                    }
                    case "sendTracked" -> {
                        calls.add("sendTracked:" + ((AmqpCommand) arguments[0]).method().amqpName());
                        yield AmqpBroker.WriteFence.completed();
                    }
                    case "sendContentTracked" -> {
                        calls.add("sendContentTracked");
                        yield AmqpBroker.WriteFence.completed();
                    }
                    case "sendDelivery" -> {
                        calls.add("sendDelivery");
                        yield AmqpBroker.WriteFence.completed();
                    }
                    case "sendReturnTracked" -> AmqpBroker.WriteFence.completed();
                    case "isActive", "isWritable" -> true;
                    case "defer" -> false;
                    case "maxFrameSize" -> 131_072;
                    case "toString" -> "RecordingSink";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == arguments[0];
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        AmqpBroker.ChannelSession consumer = broker.openChannel(2, 1, recording);
        AmqpBroker.ChannelSession publisher = broker.openChannel(1, 1, new Sink());
        broker.declare(publisher, declare("q", false));
        broker.qos(consumer, new BasicQos(1, 0, 10, false));
        broker.consume(consumer, new AmqpCommand.BasicConsume(1, 0, "q", "c", false,
                false, false, false, Map.of()));
        publish(broker, publisher, "q", 1, 8);

        assertTrue(calls.contains("sendDelivery"), calls.toString());
        assertFalse(calls.contains("sendTracked:BasicDeliver"), calls.toString());
        assertFalse(calls.contains("sendContentTracked"), calls.toString());
    }

    private static EmbeddedChannel openChannelWithBlocker(AmqpBroker broker, AmqpServerProperties properties,
                                                          ChannelOutboundHandlerAdapter blocker) {
        EmbeddedChannel channel = new EmbeddedChannel(blocker, new ChunkedWriteHandler(),
                new AmqpConnectionHandler(properties, System::nanoTime, broker));
        channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                Map.of(), "PLAIN", "\0guest\0guest".getBytes(StandardCharsets.UTF_8), "en_US")));
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(
                properties.getChannelMax(), properties.getFrameMax(), 0)));
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
        channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
        while (channel.readOutbound() != null) {
            // Discard handshake and channel-open replies.
        }
        return channel;
    }

    private static AmqpServerProperties embeddedProperties() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHeartbeat(0);
        properties.setFrameMax(131_072);
        properties.setStorageDirectory(null);
        return properties;
    }

    @Test
    void confirmAckWriteFailureClosesConnectionBeforeLaterCommandReplies() {
        AmqpServerProperties properties = embeddedProperties();
        AmqpBroker broker = new AmqpBroker(properties);
        AckBlocker blocker = new AckBlocker(BasicAck.class, false);
        EmbeddedChannel channel = openChannelWithBlocker(broker, properties, blocker);
        try {
            channel.writeInbound(AmqpCommandCodec.encode(declare("q", false)));
            channel.writeInbound(AmqpCommandCodec.encode(new ConfirmSelect(1, false)));
            while (channel.readOutbound() != null) {
                // Drain declare/confirm replies.
            }
            channel.writeInbound(AmqpCommandCodec.encode(new BasicPublish(1, 0, "", "q",
                    false, false)));
            channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, header(1, 2)));
            channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[]{1}));
            channel.runPendingTasks();

            assertEquals(1, blocker.dropped);
            assertFalse(channel.isActive());
            assertNull(channel.readOutbound(), "no later command may be answered after confirm loss");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedOrCanceledNackClosesConnection(boolean cancel) {
        AmqpServerProperties properties = embeddedProperties();
        AmqpBroker broker = new AmqpBroker(properties);
        AckBlocker blocker = new AckBlocker(BasicNack.class, cancel);
        EmbeddedChannel channel = openChannelWithBlocker(broker, properties, blocker);
        try {
            channel.writeInbound(AmqpCommandCodec.encode(declare("durable-without-store", true)));
            channel.writeInbound(AmqpCommandCodec.encode(new ConfirmSelect(1, false)));
            while (channel.readOutbound() != null) {
                // Drain declare/confirm replies.
            }
            channel.writeInbound(AmqpCommandCodec.encode(new BasicPublish(1, 0, "", "durable-without-store",
                    false, false)));
            channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, header(1, 2)));
            channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[]{1}));
            channel.runPendingTasks();

            assertEquals(1, blocker.dropped);
            assertFalse(channel.isActive());
            assertNull(channel.readOutbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static final class AckBlocker extends ChannelOutboundHandlerAdapter {
        private final Class<?> target;
        private final boolean cancel;
        int dropped;

        private AckBlocker(Class<?> target, boolean cancel) {
            this.target = target;
            this.cancel = cancel;
        }

        @Override
        public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
            if (message instanceof AmqpFrame frame && frame.type() == AmqpFrameType.METHOD
                    && target.isInstance(AmqpCommandCodec.decode(frame))) {
                ReferenceCountUtil.release(message);
                dropped++;
                if (cancel) promise.cancel(false);
                else promise.tryFailure(new IOException("injected outbound confirmation failure"));
                return;
            }
            context.write(message, promise);
        }
    }
}
