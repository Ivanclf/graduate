package com.project.mq.server;

import com.project.mq.protocol.AmqpChannelException;
import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicAck;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.ConfirmSelect;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.QueueDelete;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpProtocolException;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import com.project.mq.storage.LogStoreTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression coverage for the data-loss path where a failed durable delete created its
 * tombstone but the broker kept treating the old generation as live.
 */
class ReviewP0DeleteTombstoneTest {

    private static final String QUEUE = "confirmed-data";

    @TempDir
    Path tempDir;

    @Test
    void tombstonedDeleteFailureRetiresTheLiveQueueAndPendingCleanupCompletes() throws Exception {
        Path root = tempDir.resolve("retire-generation");
        try (LogStore store = LogStoreTestSupport.createWithFailingFirstMarkerForce(
                root, LogConfig.defaults())) {
            AmqpServerProperties properties = properties(root);
            AmqpBroker broker = new AmqpBroker(properties, store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, declare(false));
            broker.confirmSelect(session, new ConfirmSelect(1, false));
            publishPersistent(broker, session);
            assertEquals(1, sink.ackCount(), "setup must positively confirm a persistent message");

            Path directory = store.queueDirectory(QUEUE);
            Path data = directory.resolve("00000000000000000000.log");
            assertTrue(Files.isRegularFile(data));

            assertThrows(AmqpProtocolException.class, () -> broker.delete(session,
                    new QueueDelete(1, 0, QUEUE, false, false, false)));

            assertTrue(Files.isRegularFile(directory.resolve(".deleting")),
                    "the failed delete must leave the forced tombstone for its pending cleanup");
            assertTrue(Files.isRegularFile(data), "the tombstoned bytes remain until cleanup actually unlinks them");
            assertThrows(AmqpChannelException.class, () -> broker.declare(session, declare(true)),
                    "a generation with a tombstone must no longer be a live queue that can accept data");

            broker.resampleStorage();

            assertFalse(Files.exists(directory.resolve(".deleting")));
            assertFalse(Files.exists(data));
            assertEquals(0, broker.resourceSnapshot().storageBytes());
            assertTrue(Files.isDirectory(directory), "the lock inode directory remains for a later generation");
        }
    }

    @Test
    void failedDeleteMarkerIsCompletedInsteadOfResurrectingTheQueueOnRestart() throws Exception {
        Path root = tempDir.resolve("restart-after-failed-delete");
        Path directory;
        try (LogStore store = LogStoreTestSupport.createWithFailingFirstMarkerForce(
                root, LogConfig.defaults())) {
            AmqpServerProperties properties = properties(root);
            AmqpBroker broker = new AmqpBroker(properties, store);
            RecordingSink sink = new RecordingSink();
            AmqpBroker.ChannelSession session = broker.openChannel(1, 1, sink);
            broker.declare(session, declare(false));
            broker.confirmSelect(session, new ConfirmSelect(1, false));
            publishPersistent(broker, session);
            assertEquals(1, sink.ackCount());
            directory = store.queueDirectory(QUEUE);

            assertThrows(AmqpProtocolException.class, () -> broker.delete(session,
                    new QueueDelete(1, 0, QUEUE, false, false, false)));
            assertTrue(Files.isRegularFile(directory.resolve(".deleting")),
                    "the forced tombstone must be durable before restart recovery runs");
        }

        try (LogStore reopened = new LogStore(root, LogConfig.defaults())) {
            assertTrue(reopened.durableQueueDefinitions().isEmpty(),
                    "startup must finish the tombstoned deletion, not resurrect the confirmed generation");
            assertFalse(Files.exists(directory.resolve(".deleting")));
            try (Stream<Path> files = Files.list(directory)) {
                assertFalse(files.anyMatch(path -> path.getFileName().toString().endsWith(".log")));
            }
            AmqpBroker restarted = new AmqpBroker(properties(root), reopened);
            AmqpBroker.ChannelSession session = restarted.openChannel(2, 1, new RecordingSink());
            assertThrows(AmqpChannelException.class, () -> restarted.declare(session, declare(true)),
                    "the queue deleted before restart must not be recovered as an empty queue");
        }
    }

    private static AmqpServerProperties properties(Path root) {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setStorageDirectory(root);
        properties.setMaxMessageSize(1_048_576);
        properties.validate();
        return properties;
    }

    private static QueueDeclare declare(boolean passive) {
        return new QueueDeclare(1, 0, QUEUE, passive, true, false, false, false, Map.of());
    }

    private static void publishPersistent(AmqpBroker broker, AmqpBroker.ChannelSession session) {
        broker.publishStart(session, new BasicPublish(1, 0, "", QUEUE, false, false));
        byte[] body = new byte[64];
        body[0] = 42;
        byte[] header = ByteBuffer.allocate(15)
                .putShort((short) 60)
                .putShort((short) 0)
                .putLong(body.length)
                .putShort((short) 0x1000)
                .put((byte) 2)
                .array();
        broker.receiveHeader(session, AmqpContentHeader.parse(header));
        broker.receiveBody(session, body);
    }

    private static final class RecordingSink implements AmqpBroker.Sink {
        private final List<AmqpCommand> commands = new ArrayList<>();

        @Override
        public void send(AmqpCommand command) {
            commands.add(command);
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
            return 131_072;
        }

        private long ackCount() {
            return commands.stream().filter(BasicAck.class::isInstance).count();
        }
    }
}
