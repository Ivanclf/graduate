package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.ChannelOpen;
import com.project.mq.protocol.AmqpCommand.ChannelOpenOk;
import com.project.mq.protocol.AmqpCommand.ConnectionClose;
import com.project.mq.protocol.AmqpCommand.ConnectionCloseOk;
import com.project.mq.protocol.AmqpCommand.ConnectionOpen;
import com.project.mq.protocol.AmqpCommand.ConnectionOpenOk;
import com.project.mq.protocol.AmqpCommand.ConnectionStart;
import com.project.mq.protocol.AmqpCommand.ConnectionStartOk;
import com.project.mq.protocol.AmqpCommand.ConnectionTune;
import com.project.mq.protocol.AmqpCommand.ConnectionTuneOk;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.QueueDeclareOk;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpProtocolHeader;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import com.project.mq.storage.QueueLog;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StorageFailureConnectionHandlingTest {

    private static final byte[] PLAIN_GUEST = {
            0x00, 'g', 'u', 'e', 's', 't', 0x00, 'g', 'u', 'e', 's', 't'
    };

    @TempDir
    Path tempDir;

    @Test
    void failedDeclarationReleasesNewWriterLockAndCanBeRetried() throws Exception {
        try (var store = new LogStore(tempDir, LogConfig.defaults())) {
            var broker = new AmqpBroker(properties(), store);
            var directory = Files.createDirectory(store.queueDirectory("retry"));
            var blocked = Files.createDirectory(directory.resolve("queue.meta.tmp"));
            var declare = new QueueDeclare(1, 0, "retry", false, true, false, false, false, Map.of());
            var channel = openConnection(properties(), broker);
            try {
                channel.writeInbound(AmqpCommandCodec.encode(declare));
                expectClose(channel, 541, "INTERNAL-ERROR");
                completeClose(channel);
            } finally {
                channel.finishAndReleaseAll();
            }
            Files.delete(blocked);
            try (var independent = new QueueLog(directory, LogConfig.defaults())) {
                assertEquals(0, independent.nextSequence());
            }
            var other = broker.openChannel(20, 1, new NoopSink());
            assertEquals("retry", broker.declare(other, declare).queue());
        }
    }

    @Test
    void durableQueueOpenIoFailureReturnsInternalErrorInsteadOfSilentEof() throws Exception {
        Path root = tempDir.resolve("cannot-open");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpBroker broker = new AmqpBroker(properties(), store);
            Files.createFile(store.queueDirectory("blocked.open"));
            EmbeddedChannel channel = openConnection(properties(), broker);
            try {
                channel.writeInbound(AmqpCommandCodec.encode(
                        new QueueDeclare(1, 0, "blocked.open", false, true,
                                false, false, false, Map.of())));

                ConnectionClose close = expectClose(channel, 541, "INTERNAL-ERROR");
                assertTrue(close.replyText().contains("cannot open durable queue log"),
                        close.replyText());
                assertNull(channel.readOutbound(), "the failed declaration must not produce declare-ok");
                completeClose(channel);
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    @Test
    void persistentAppendIoFailureReturnsInternalErrorAndPublishesNothing() throws Exception {
        Path root = tempDir.resolve("cannot-append");
        try (LogStore store = new LogStore(root, LogConfig.defaults())) {
            AmqpServerProperties properties = properties();
            AmqpBroker broker = new AmqpBroker(properties, store);
            EmbeddedChannel channel = openConnection(properties, broker);
            try {
                channel.writeInbound(AmqpCommandCodec.encode(
                        new QueueDeclare(1, 0, "orders.fault", false, true,
                                false, false, false, Map.of())));
                assertEquals("orders.fault", expect(channel, QueueDeclareOk.class).queue());

                QueueLog live = store.openQueue("orders.fault");
                byte[] firstBody = "already-ready".getBytes(StandardCharsets.UTF_8);
                writePersistentPublish(channel, "orders.fault", firstBody);
                assertEquals(1, live.nextSequence());
                closeAppendChannel(live);
                byte[] body = "must-not-become-ready".getBytes(StandardCharsets.UTF_8);
                writePersistentPublish(channel, "orders.fault", body);

                ConnectionClose close = expectClose(channel, 541, "INTERNAL-ERROR");
                assertTrue(close.replyText().contains("cannot append persistent message"),
                        close.replyText());
                assertEquals(1, live.nextSequence(), "a failed append must not advance the log");
                AmqpBroker.ChannelSession observer = broker.openChannel(999, 2, new NoopSink());
                assertEquals(1, broker.declare(observer, new QueueDeclare(
                        2, 0, "orders.fault", true, true, false, false, false, Map.of())).messageCount(),
                        "a message whose durable append failed must not enter the ready queue");
                completeClose(channel);
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    private static AmqpServerProperties properties() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setMaxMessageSize(1_048_576);
        properties.setFrameMax(AmqpConstants.DEFAULT_FRAME_MAX);
        properties.setHeartbeat(0);
        return properties;
    }

    private static EmbeddedChannel openConnection(AmqpServerProperties properties, AmqpBroker broker) {
        EmbeddedChannel channel = new EmbeddedChannel(
                new AmqpConnectionHandler(properties, System::nanoTime, broker));
        channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
        expect(channel, ConnectionStart.class);
        channel.writeInbound(AmqpCommandCodec.encode(
                new ConnectionStartOk(Map.of(), "PLAIN", PLAIN_GUEST, "en_US")));
        ConnectionTune tune = expect(channel, ConnectionTune.class);
        channel.writeInbound(AmqpCommandCodec.encode(
                new ConnectionTuneOk(tune.channelMax(), tune.frameMax(), 0)));
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
        expect(channel, ConnectionOpenOk.class);
        channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
        expect(channel, ChannelOpenOk.class);
        return channel;
    }

    private static void writePersistentPublish(EmbeddedChannel channel, String queue, byte[] body) {
        channel.writeInbound(AmqpCommandCodec.encode(
                new BasicPublish(1, 0, "", queue, false, false)));
        channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, persistentHeader(body.length)));
        channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, body));
    }

    private static ConnectionClose expectClose(EmbeddedChannel channel, int replyCode, String replyName) {
        Object outbound = channel.readOutbound();
        assertNotNull(outbound, "storage failure must return an AMQP connection.close reply");
        AmqpCommand command = AmqpCommandCodec.decode(assertInstanceOf(AmqpFrame.class, outbound));
        ConnectionClose close = assertInstanceOf(ConnectionClose.class, command);
        assertEquals(0, close.channel());
        assertEquals(replyCode, close.replyCode());
        assertTrue(close.replyText().startsWith(replyName + " - "), close.replyText());
        return close;
    }

    private static void completeClose(EmbeddedChannel channel) {
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionCloseOk()));
        channel.runPendingTasks();
        assertFalse(channel.isActive());
    }

    private static <T extends AmqpCommand> T expect(EmbeddedChannel channel, Class<T> expected) {
        Object outbound = channel.readOutbound();
        assertNotNull(outbound, "expected outbound " + expected.getSimpleName());
        AmqpFrame frame = assertInstanceOf(AmqpFrame.class, outbound);
        return expected.cast(AmqpCommandCodec.decode(frame));
    }

    private static byte[] persistentHeader(int bodySize) {
        return ByteBuffer.allocate(15).putShort((short) 60).putShort((short) 0)
                .putLong(bodySize).putShort((short) 0x1000).put((byte) 2).array();
    }

    private static void closeAppendChannel(QueueLog log) throws Exception {
        Field activeField = QueueLog.class.getDeclaredField("active");
        activeField.setAccessible(true);
        Object active = activeField.get(log);
        Field channelField = active.getClass().getDeclaredField("appendChannel");
        channelField.setAccessible(true);
        FileChannel appendChannel = (FileChannel) channelField.get(active);
        appendChannel.close();
    }

    private static final class NoopSink implements AmqpBroker.Sink {

        @Override
        public void send(AmqpCommand command) {
        }

        @Override
        public void sendContent(byte[] headerPayload, byte[] body) {
        }

        @Override
        public boolean isActive() {
            return true;
        }

        @Override
        public int maxFrameSize() {
            return AmqpConstants.DEFAULT_FRAME_MAX;
        }
    }
}
