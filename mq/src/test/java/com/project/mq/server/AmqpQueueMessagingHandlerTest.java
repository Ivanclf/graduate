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
import com.project.mq.protocol.AmqpCommand.BasicNack;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
import com.project.mq.protocol.AmqpCommand.BasicQos;
import com.project.mq.protocol.AmqpCommand.BasicQosOk;
import com.project.mq.protocol.AmqpCommand.BasicReject;
import com.project.mq.protocol.AmqpCommand.BasicReturn;
import com.project.mq.protocol.AmqpCommand.ChannelClose;
import com.project.mq.protocol.AmqpCommand.ChannelCloseOk;
import com.project.mq.protocol.AmqpCommand.ChannelOpen;
import com.project.mq.protocol.AmqpCommand.ChannelOpenOk;
import com.project.mq.protocol.AmqpCommand.ConnectionClose;
import com.project.mq.protocol.AmqpCommand.ConnectionCloseOk;
import com.project.mq.protocol.AmqpCommand.ConnectionOpen;
import com.project.mq.protocol.AmqpCommand.ConnectionStartOk;
import com.project.mq.protocol.AmqpCommand.ConnectionTuneOk;
import com.project.mq.protocol.AmqpCommand.ConfirmSelect;
import com.project.mq.protocol.AmqpCommand.ConfirmSelectOk;
import com.project.mq.protocol.AmqpCommand.ExchangeDeclare;
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.QueueDeclareOk;
import com.project.mq.protocol.AmqpCommand.QueueDelete;
import com.project.mq.protocol.AmqpCommand.QueueDeleteOk;
import com.project.mq.protocol.AmqpCommand.QueuePurge;
import com.project.mq.protocol.AmqpCommand.QueuePurgeOk;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameEncoder;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpMethod;
import com.project.mq.protocol.AmqpProtocolHeader;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T03 in-memory queue behaviour over the real T03 command codec and handler state
 * machine. No Netty encoder is installed here, so outbound content frames can be
 * inspected byte-for-byte and frame sizes verified before the T01 encoder sees them.
 */
class AmqpQueueMessagingHandlerTest {

    private static final byte[] PLAIN_GUEST = new byte[]{
            0x00, 'g', 'u', 'e', 's', 't', 0x00, 'g', 'u', 'e', 's', 't'
    };

    @Test
    void confirmSelectOverTheRealHandlerAcknowledgesEachPublishWithItsChannelOrdinal() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new QueueDeclare(1, 0, "confirms", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new ConfirmSelect(1, false));
            assertEquals(new ConfirmSelectOk(1), expect(channel, ConfirmSelectOk.class));

            publish(channel, "confirms", "first", basicHeader(5, new byte[]{0, 0}));
            assertEquals(new BasicAck(1, 1, false), expect(channel, BasicAck.class));
            publish(channel, "confirms", "second", basicHeader(6, new byte[]{0, 0}));
            assertEquals(new BasicAck(1, 2, false), expect(channel, BasicAck.class));

            send(channel, new ConfirmSelect(1, true));
            send(channel, new ConfirmSelect(1, false));
            assertEquals(new ConfirmSelectOk(1), expect(channel, ConfirmSelectOk.class),
                    "no-wait suppresses only its own select-ok and does not reset delivery tags");
            publish(channel, "confirms", "third", basicHeader(5, new byte[]{0, 0}));
            assertEquals(new BasicAck(1, 3, false), expect(channel, BasicAck.class));
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void queueDeclareReportsCountsValidatesFlagsAndPurgeDeleteOperateOnReadyMessages() {
        EmbeddedChannel channel = openConnection();
        try {
            QueueDeclare declaration = new QueueDeclare(
                    1, 0, "orders", false, false, false, false, false, Map.of());
            send(channel, declaration);
            QueueDeclareOk declared = expect(channel, QueueDeclareOk.class);
            assertEquals("orders", declared.queue());
            assertEquals(0, declared.messageCount());
            assertEquals(0, declared.consumerCount());

            send(channel, new QueueDeclare(
                    1, 0, "orders", false, true, false, false, false, Map.of()));
            ChannelClose mismatch = expectChannelClose(channel, 406, "PRECONDITION-FAILED",
                    1, AmqpMethod.QUEUE_DECLARE);
            assertTrue(mismatch.replyText().contains("inequivalent"), mismatch.replyText());
            acceptChannelClose(channel, 1);
            reopenChannel(channel, 1);

            send(channel, new QueueDeclare(
                    1, 0, "missing", true, false, false, false, false, Map.of()));
            expectChannelClose(channel, 404, "NOT-FOUND", 1, AmqpMethod.QUEUE_DECLARE);
            acceptChannelClose(channel, 1);
            reopenChannel(channel, 1);

            send(channel, new QueueDeclare(
                    1, 0, "orders", true, true, false, false, false, Map.of()));
            QueueDeclareOk passive = expect(channel, QueueDeclareOk.class);
            assertEquals("orders", passive.queue());

            publish(channel, "orders", "hello", basicHeader(5, new byte[]{0, 0}));
            send(channel, new QueuePurge(1, 0, "orders", false));
            assertEquals(1, expect(channel, QueuePurgeOk.class).messageCount());
            send(channel, new BasicGet(1, 0, "orders", false));
            assertEquals(new BasicGetEmpty(1, ""), expect(channel, BasicGetEmpty.class));

            publish(channel, "orders", "one", basicHeader(3, new byte[]{0, 0}));
            publish(channel, "orders", "two", basicHeader(3, new byte[]{0, 0}));
            send(channel, new QueueDelete(1, 0, "orders", false, true, false));
            expectChannelClose(channel, 406, "PRECONDITION-FAILED", 1, AmqpMethod.QUEUE_DELETE);
            acceptChannelClose(channel, 1);
            reopenChannel(channel, 1);

            send(channel, new QueueDelete(1, 0, "orders", false, false, false));
            QueueDeleteOk deleted = expect(channel, QueueDeleteOk.class);
            assertEquals(2, deleted.messageCount());
            send(channel, new QueueDeclare(
                    1, 0, "orders", true, false, false, false, false, Map.of()));
            expectChannelClose(channel, 404, "NOT-FOUND", 1, AmqpMethod.QUEUE_DECLARE);
            acceptChannelClose(channel, 1);
            assertTrue(channel.isActive(), "a channel error must not close the TCP connection");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void deletingAbsentQueueIsIdempotentAndReturnsZero() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new QueueDelete(1, 0, "never-existed", false, false, false));
            assertEquals(new QueueDeleteOk(1, 0), expect(channel, QueueDeleteOk.class));

            send(channel, new QueueDelete(1, 0, "never-existed", true, true, false));
            assertEquals(new QueueDeleteOk(1, 0), expect(channel, QueueDeleteOk.class));
            assertTrue(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void basicPublishAndGetRoundTripRawHeaderBodyAndEmptyReply() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new QueueDeclare(
                    1, 0, "jobs", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);

            byte[] header = basicHeader(5, properties("text/plain"));
            publish(channel, "jobs", "hello", header);
            publish(channel, "jobs", "world", basicHeader(5, new byte[]{0, 0}));

            send(channel, new BasicGet(1, 0, "jobs", false));
            BasicGetOk first = expect(channel, BasicGetOk.class);
            assertEquals(1, first.deliveryTag());
            assertFalse(first.redelivered());
            assertEquals("", first.exchange());
            assertEquals("jobs", first.routingKey());
            assertEquals(1, first.messageCount());
            assertContent(channel, header, bytes("hello"));

            send(channel, new BasicGet(1, 0, "jobs", false));
            BasicGetOk second = expect(channel, BasicGetOk.class);
            assertEquals(2, second.deliveryTag());
            assertEquals(0, second.messageCount());
            assertContent(channel, basicHeader(5, new byte[]{0, 0}), bytes("world"));

            send(channel, new BasicGet(1, 0, "jobs", true));
            assertEquals(new BasicGetEmpty(1, ""), expect(channel, BasicGetEmpty.class));

            send(channel, new BasicAck(1, 1, false));
            send(channel, new BasicAck(1, 2, false));
            assertNull(channel.readOutbound());
            send(channel, new ChannelClose(1, 200, "OK", 0, 0));
            assertEquals(new ChannelCloseOk(1), expect(channel, ChannelCloseOk.class));
            reopenChannel(channel, 1);
            send(channel, new QueueDeclare(
                    1, 0, "jobs", true, false, false, false, false, Map.of()));
            QueueDeclareOk afterAck = expect(channel, QueueDeclareOk.class);
            assertEquals(0, afterAck.messageCount());
            assertEquals(0, afterAck.consumerCount());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void zeroLengthBodyCompletesAtHeaderAndLargeBodyIsRechunkedAtNegotiatedFrameMax() {
        EmbeddedChannel channel = openConnection(AmqpConstants.FRAME_MIN_SIZE);
        try {
            send(channel, new QueueDeclare(
                    1, 0, "binary", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);

            byte[] emptyHeader = basicHeader(0, new byte[]{0, 0});
            send(channel, new BasicPublish(1, 0, "", "binary", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, emptyHeader));
            send(channel, new BasicGet(1, 0, "binary", true));
            assertEquals(1, expect(channel, BasicGetOk.class).deliveryTag());
            assertContent(channel, emptyHeader, new byte[0]);

            byte[] body = new byte[20_000];
            for (int i = 0; i < body.length; i++) {
                body[i] = (byte) (i % 251);
            }
            byte[] largeHeader = basicHeader(body.length, new byte[]{0, 0});
            send(channel, new BasicPublish(1, 0, "", "binary", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, largeHeader));
            int payloadLimit = AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
            for (int offset = 0; offset < body.length; offset += payloadLimit) {
                int length = Math.min(payloadLimit, body.length - offset);
                send(channel, new AmqpFrame(AmqpFrameType.BODY, 1,
                        Arrays.copyOfRange(body, offset, offset + length)));
            }

            send(channel, new BasicGet(1, 0, "binary", true));
            BasicGetOk large = expect(channel, BasicGetOk.class);
            assertEquals(2, large.deliveryTag());
            AmqpFrame headerFrame = readFrame(channel);
            assertEquals(AmqpFrameType.HEADER, headerFrame.type());
            assertArrayEquals(largeHeader, headerFrame.payload());

            ByteArrayOutputStream received = new ByteArrayOutputStream();
            List<Integer> chunkSizes = new ArrayList<>();
            while (received.size() < body.length) {
                AmqpFrame part = readFrame(channel);
                assertEquals(AmqpFrameType.BODY, part.type());
                assertTrue(part.wireSize() <= AmqpConstants.FRAME_MIN_SIZE,
                        "outbound BODY must honor negotiated frame-max, wireSize=" + part.wireSize());
                chunkSizes.add(part.payloadSize());
                received.writeBytes(part.payload());
            }
            assertEquals(List.of(payloadLimit, payloadLimit, body.length - 2 * payloadLimit), chunkSizes);
            assertArrayEquals(body, received.toByteArray());
            assertNull(channel.readOutbound(), "a zero-body message has no BODY and a large one is complete");
            assertTrue(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void basicQosPrefetchCountOneLimitsANewManualAckConsumerUntilAckOrReject() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new QueueDeclare(
                    1, 0, "tasks", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            publish(channel, "tasks", "one", basicHeader(3, new byte[]{0, 0}));
            publish(channel, "tasks", "two", basicHeader(3, new byte[]{0, 0}));
            publish(channel, "tasks", "three", basicHeader(5, new byte[]{0, 0}));

            send(channel, new BasicQos(1, 0, 1, false));
            assertEquals(new BasicQosOk(1), expect(channel, BasicQosOk.class));
            send(channel, new BasicConsume(1, 0, "tasks", "c1", false, false, false, false, Map.of()));
            assertEquals(new BasicConsumeOk(1, "c1"), expect(channel, BasicConsumeOk.class));
            assertDelivery(channel, "c1", 1, false, "tasks", bytes("one"));
            assertNull(channel.readOutbound(), "prefetch=1 must hold the other ready messages");

            send(channel, new BasicAck(1, 1, false));
            assertDelivery(channel, "c1", 2, false, "tasks", bytes("two"));
            assertNull(channel.readOutbound());

            send(channel, new BasicReject(1, 2, true));
            assertDelivery(channel, "c1", 3, true, "tasks", bytes("two"));
            assertNull(channel.readOutbound());

            send(channel, new BasicAck(1, 3, false));
            assertDelivery(channel, "c1", 4, false, "tasks", bytes("three"));
            send(channel, new BasicNack(1, 4, false, false));
            assertNull(channel.readOutbound(), "requeue=false discards the rejected message");

            send(channel, new BasicCancel(1, "c1", false));
            assertEquals(new BasicCancelOk(1, "c1"), expect(channel, BasicCancelOk.class));
            publish(channel, "tasks", "four", basicHeader(4, new byte[]{0, 0}));
            assertNull(channel.readOutbound(), "cancel must stop push delivery");

            send(channel, new BasicGet(1, 0, "tasks", false));
            BasicGetOk pulled = expect(channel, BasicGetOk.class);
            assertEquals(5, pulled.deliveryTag(), "delivery tags are per-channel and monotonic");
            assertContent(channel, basicHeader(4, new byte[]{0, 0}), bytes("four"));
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void deleteIfUnusedIsPreconditionFailedWhileAConsumerExistsAndCancelStopsIt() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new QueueDeclare(
                    1, 0, "guarded", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new BasicConsume(1, 0, "guarded", "c1", false, true, false, false, Map.of()));
            assertEquals(new BasicConsumeOk(1, "c1"), expect(channel, BasicConsumeOk.class));

            send(channel, new QueueDelete(1, 0, "guarded", true, false, false));
            expectChannelClose(channel, 406, "PRECONDITION-FAILED", 1, AmqpMethod.QUEUE_DELETE);
            acceptChannelClose(channel, 1);
            reopenChannel(channel, 1);

            send(channel, new QueueDeclare(
                    1, 0, "guarded", true, false, false, false, false, Map.of()));
            QueueDeclareOk stats = expect(channel, QueueDeclareOk.class);
            assertEquals(0, stats.consumerCount(), "closing a channel must cancel its consumers");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void ackAndNackMultipleOperateOnPerChannelDeliveryTagsIncludingZeroAckAll() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new QueueDeclare(
                    1, 0, "batch", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            publish(channel, "batch", "a", basicHeader(1, new byte[]{0, 0}));
            publish(channel, "batch", "b", basicHeader(1, new byte[]{0, 0}));
            publish(channel, "batch", "c", basicHeader(1, new byte[]{0, 0}));
            send(channel, new BasicConsume(1, 0, "batch", "reader", false, false, false, false, Map.of()));
            assertEquals(new BasicConsumeOk(1, "reader"), expect(channel, BasicConsumeOk.class));
            assertDelivery(channel, "reader", 1, false, "batch", bytes("a"));
            assertDelivery(channel, "reader", 2, false, "batch", bytes("b"));
            assertDelivery(channel, "reader", 3, false, "batch", bytes("c"));

            send(channel, new BasicNack(1, 2, true, true));
            assertDelivery(channel, "reader", 4, true, "batch", bytes("a"));
            assertDelivery(channel, "reader", 5, true, "batch", bytes("b"));
            assertNull(channel.readOutbound(), "tag 3 remains unacked and already-delivered");

            send(channel, new BasicAck(1, 0, true));
            assertNull(channel.readOutbound(), "delivery-tag=0 with multiple=true acks all outstanding");
            send(channel, new BasicAck(1, 1, false));
            expectChannelClose(channel, 406, "PRECONDITION-FAILED", 1, AmqpMethod.BASIC_ACK);
            acceptChannelClose(channel, 1);

            reopenChannel(channel, 1);
            send(channel, new QueueDeclare(
                    1, 0, "batch", true, false, false, false, false, Map.of()));
            QueueDeclareOk stats = expect(channel, QueueDeclareOk.class);
            assertEquals(0, stats.messageCount());
            assertEquals(0, stats.consumerCount());
            assertTrue(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void closingAChannelRequeuesUnackedDeliveriesAsRedeliveredAndReleasesConsumers() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new QueueDeclare(
                    1, 0, "reliable", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            publish(channel, "reliable", "a", basicHeader(1, new byte[]{0, 0}));
            publish(channel, "reliable", "b", basicHeader(1, new byte[]{0, 0}));
            send(channel, new BasicConsume(1, 0, "reliable", "worker", false, false, false, false, Map.of()));
            assertEquals(new BasicConsumeOk(1, "worker"), expect(channel, BasicConsumeOk.class));
            assertDelivery(channel, "worker", 1, false, "reliable", bytes("a"));
            assertDelivery(channel, "worker", 2, false, "reliable", bytes("b"));

            send(channel, new ChannelClose(1, 200, "OK", 0, 0));
            assertEquals(new ChannelCloseOk(1), expect(channel, ChannelCloseOk.class));
            reopenChannel(channel, 1);
            send(channel, new QueueDeclare(
                    1, 0, "reliable", true, false, false, false, false, Map.of()));
            QueueDeclareOk stats = expect(channel, QueueDeclareOk.class);
            assertEquals(2, stats.messageCount());
            assertEquals(0, stats.consumerCount());

            send(channel, new BasicGet(1, 0, "reliable", false));
            BasicGetOk redelivered = expect(channel, BasicGetOk.class);
            assertEquals(1, redelivered.deliveryTag(), "a fresh channel starts delivery tags at one");
            assertTrue(redelivered.redelivered());
            assertEquals(1, redelivered.messageCount());
            assertContent(channel, basicHeader(1, new byte[]{0, 0}), bytes("a"));
            assertTrue(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void nonemptyExchangeIsChannelNotFoundAndExchangeDeclareIsExplicitlyNotImplemented() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new BasicPublish(1, 0, "events", "orders", false, false));
            ChannelClose notFound = expectChannelClose(channel, 404, "NOT-FOUND",
                    1, AmqpMethod.BASIC_PUBLISH);
            assertTrue(notFound.replyText().contains("events"), notFound.replyText());
            acceptChannelClose(channel, 1);
            assertTrue(channel.isActive(), "404 is a channel error; the connection remains usable");
            reopenChannel(channel, 1);
            send(channel, new QueueDeclare(
                    1, 0, "orders", false, false, false, false, false, Map.of()));
            assertEquals("orders", expect(channel, QueueDeclareOk.class).queue());

            send(channel, new ExchangeDeclare(
                    1, 0, "events", "direct", false, false, false, false, false, Map.of()));
            ConnectionClose unsupported = expect(channel, ConnectionClose.class);
            assertEquals(540, unsupported.replyCode());
            assertTrue(unsupported.replyText().startsWith("NOT-IMPLEMENTED - "), unsupported.replyText());
            assertTrue(unsupported.replyText().contains("exchange.declare"), unsupported.replyText());
            assertEquals(AmqpMethod.EXCHANGE_DECLARE.classId(), unsupported.classId());
            assertEquals(AmqpMethod.EXCHANGE_DECLARE.methodId(), unsupported.methodId());
            send(channel, new ConnectionCloseOk());
            channel.runPendingTasks();
            assertFalse(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void mandatoryPublishOfAnUnroutableMessageReturnsItsContentAndNonMandatoryDropsIt() {
        EmbeddedChannel channel = openConnection();
        try {
            byte[] header = basicHeader(4, new byte[]{0, 0});
            send(channel, new BasicPublish(1, 0, "", "missing", true, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, header));
            send(channel, new AmqpFrame(AmqpFrameType.BODY, 1, bytes("lost")));

            BasicReturn returned = expect(channel, BasicReturn.class);
            assertEquals(312, returned.replyCode());
            assertTrue(returned.replyText().startsWith("NO-ROUTE - "), returned.replyText());
            assertEquals("", returned.exchange());
            assertEquals("missing", returned.routingKey());
            assertContent(channel, header, bytes("lost"));

            send(channel, new BasicPublish(1, 0, "", "also-missing", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, header));
            send(channel, new AmqpFrame(AmqpFrameType.BODY, 1, bytes("lost")));
            assertNull(channel.readOutbound());
            send(channel, new QueueDeclare(
                    1, 0, "also-missing", true, false, false, false, false, Map.of()));
            expectChannelClose(channel, 404, "NOT-FOUND", 1, AmqpMethod.QUEUE_DECLARE);
            acceptChannelClose(channel, 1);

            reopenChannel(channel, 1);
            send(channel, new QueueDeclare(
                    1, 0, "exists", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new BasicPublish(1, 0, "", "exists", false, true));
            ConnectionClose immediate = expectConnectionClose(channel, 540, "NOT-IMPLEMENTED",
                    AmqpMethod.BASIC_PUBLISH);
            assertTrue(immediate.replyText().contains("immediate=true"), immediate.replyText());
            acceptConnectionClose(channel);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void nonZeroTicketIsAConnectionCommandInvalidError() {
        withChannel(channel -> {
            send(channel, new BasicPublish(1, 7, "", "q", false, false));
            ConnectionClose invalid = expectConnectionClose(channel, 503, "COMMAND-INVALID",
                    AmqpMethod.BASIC_PUBLISH);
            assertTrue(invalid.replyText().contains("ticket"), invalid.replyText());
            acceptConnectionClose(channel);
        });
    }

    @Test
    void misorderedContentFramesAreUnexpectedFrames505AndCloseTheConnection() {
        withChannel(channel -> {
            send(channel, new BasicPublish(1, 0, "", "q", false, false));
            send(channel, new BasicGet(1, 0, "q", false));
            ConnectionClose close = expect(channel, ConnectionClose.class);
            assertEquals(505, close.replyCode());
            assertEquals(AmqpMethod.BASIC_GET.classId(), close.classId());
            assertEquals(AmqpMethod.BASIC_GET.methodId(), close.methodId());
            send(channel, new ConnectionCloseOk());
            channel.runPendingTasks();
            assertFalse(channel.isActive());
        });
        withChannel(channel -> {
            send(channel, new BasicPublish(1, 0, "", "q", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.BODY, 1, bytes("x")));
            assertEquals(505, expect(channel, ConnectionClose.class).replyCode());
        });
        withChannel(channel -> {
            send(channel, new BasicPublish(1, 0, "", "q", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, basicHeader(3, new byte[]{0, 0})));
            send(channel, new AmqpFrame(AmqpFrameType.BODY, 1, bytes("ab")));
            send(channel, new BasicGet(1, 0, "q", false));
            assertEquals(505, expect(channel, ConnectionClose.class).replyCode());
        });
        withChannel(channel -> {
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, basicHeader(0, new byte[]{0, 0})));
            assertEquals(505, expect(channel, ConnectionClose.class).replyCode());
        });
    }

    @Test
    void malformedContentHeadersAndBodyOverrunsAreFrameErrors501() {
        withChannel(channel -> {
            send(channel, new BasicPublish(1, 0, "", "q", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, rawHeader(51, 0, 0, 0)));
            assertFrameError(channel);
        });
        withChannel(channel -> {
            send(channel, new BasicPublish(1, 0, "", "q", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, rawHeader(60, 1, 0, 0)));
            assertFrameError(channel);
        });
        AmqpServerProperties limited = defaultProperties();
        limited.setMaxMessageSize(64);
        withChannel(limited, channel -> {
            send(channel, new BasicPublish(1, 0, "", "q", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, basicHeader(65, new byte[]{0, 0})));
            expectChannelClose(channel, 406, "PRECONDITION-FAILED", 1, AmqpMethod.BASIC_PUBLISH);
            assertTrue(channel.isActive(),
                    "a well-formed message over the configured size limit closes only its channel");
        });
        withChannel(channel -> {
            send(channel, new BasicPublish(1, 0, "", "q", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, basicHeader(3, new byte[]{0, 0})));
            send(channel, new AmqpFrame(AmqpFrameType.BODY, 1, bytes("four")));
            assertTrue(assertFrameError(channel).replyText().contains("remaining"));
        });
        withChannel(channel -> {
            send(channel, new BasicPublish(1, 0, "", "q", false, false));
            byte[] truncatedContentType = new byte[]{(byte) 0x80, 0x00, 5, 'a'};
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1,
                    basicHeader(0, truncatedContentType)));
            assertTrue(assertFrameError(channel).replyText().contains("content-type"));
        });
        withChannel(channel -> {
            send(channel, new BasicPublish(1, 0, "", "q", false, false));
            byte[] truncatedHeadersTable = new byte[]{0x20, 0x00, 0, 0, 0, 16, 1, 'x'};
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1,
                    basicHeader(0, truncatedHeadersTable)));
            assertTrue(assertFrameError(channel).replyText().contains("headers"));
        });
        withChannel(channel -> {
            send(channel, new BasicPublish(1, 0, "", "q", false, false));
            byte[] truncatedBoolean = new byte[]{0x20, 0x00, 0, 0, 0, 3, 1, 'a', 't'};
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1,
                    basicHeader(0, truncatedBoolean)));
            assertTrue(assertFrameError(channel).replyText().contains("boolean"));
        });
        withChannel(channel -> {
            send(channel, new BasicPublish(1, 0, "", "q", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1,
                    basicHeader(0, new byte[]{0, 0, (byte) 0xFF})));
            assertTrue(assertFrameError(channel).replyText().contains("trailing"));
        });
    }

    @Test
    void undefinedDeliveryModeIsRejectedOnTheChannelAndNeverConfirmed() {
        withChannel(channel -> {
            send(channel, new QueueDeclare(
                    1, 0, "mode", false, true, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new ConfirmSelect(1, false));
            expect(channel, ConfirmSelectOk.class);
            for (int mode : new int[]{0, 3, 255}) {
                send(channel, new BasicPublish(1, 0, "", "mode", false, false));
                send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1,
                        basicHeader(0, new byte[]{0x10, 0x00, (byte) mode})));
                ChannelClose close = expectChannelClose(channel, 406, "PRECONDITION-FAILED",
                        1, AmqpMethod.BASIC_PUBLISH);
                assertTrue(close.replyText().contains("delivery-mode"), close.replyText());
                assertNull(channel.readOutbound(),
                        "an invalid delivery-mode must not be confirmed, mode=" + mode);
                assertTrue(channel.isActive());
                acceptChannelClose(channel, 1);
                reopenChannel(channel, 1);
            }
        });
    }

    @Test
    void emptyQueueNameUsesTheLastQueueDeclaredOnThisChannelAndRejectsAnUndeclaredChannel() {
        withChannel(channel -> {
            send(channel, new QueuePurge(1, 0, "", false));
            expectConnectionClose(channel, 530, "NOT-ALLOWED", AmqpMethod.QUEUE_PURGE);
            acceptConnectionClose(channel);
        });

        withChannel(channel -> {
            send(channel, new QueueDeclare(
                    1, 0, "", false, false, true, false, false, Map.of()));
            String generated = expect(channel, QueueDeclareOk.class).queue();

            publish(channel, generated, "one", basicHeader(3, new byte[]{0, 0}));
            send(channel, new QueuePurge(1, 0, "", false));
            assertEquals(1, expect(channel, QueuePurgeOk.class).messageCount(),
                    "empty purge name refers to the generated last-declared queue");

            publish(channel, generated, "two", basicHeader(3, new byte[]{0, 0}));
            send(channel, new BasicGet(1, 0, "", true));
            BasicGetOk pulled = expect(channel, BasicGetOk.class);
            assertEquals(generated, pulled.routingKey());
            assertContent(channel, basicHeader(3, new byte[]{0, 0}), bytes("two"));

            publish(channel, generated, "three", basicHeader(5, new byte[]{0, 0}));
            send(channel, new BasicConsume(
                    1, 0, "", "last-tag", false, true, false, false, Map.of()));
            assertEquals("last-tag", expect(channel, BasicConsumeOk.class).consumerTag());
            assertDelivery(channel, "last-tag", 2, false, generated, bytes("three"));
            send(channel, new BasicCancel(1, "last-tag", false));
            expect(channel, BasicCancelOk.class);

            publish(channel, generated, "four", basicHeader(4, new byte[]{0, 0}));
            send(channel, new QueueDelete(1, 0, "", false, false, false));
            assertEquals(1, expect(channel, QueueDeleteOk.class).messageCount());
            send(channel, new QueueDeclare(
                    1, 0, generated, true, false, false, false, false, Map.of()));
            expectChannelClose(channel, 404, "NOT-FOUND", 1, AmqpMethod.QUEUE_DECLARE);
            acceptChannelClose(channel, 1);
            assertTrue(channel.isActive());
        });
    }

    @Test
    void generatedQueueAndConsumerNamesAreReturnedAndNoWaitSuppressesSuccessReplies() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new QueueDeclare(
                    1, 0, "", false, false, true, false, false, Map.of()));
            QueueDeclareOk generated = expect(channel, QueueDeclareOk.class);
            assertTrue(generated.queue().startsWith("amq.gen-"), generated.queue());
            assertEquals(0, generated.messageCount());
            assertEquals(0, generated.consumerCount());

            send(channel, new BasicConsume(1, 0, generated.queue(), "", false, false, false, false, Map.of()));
            BasicConsumeOk consumeOk = expect(channel, BasicConsumeOk.class);
            assertTrue(consumeOk.consumerTag().startsWith("amq.ctag-"), consumeOk.consumerTag());
            publish(channel, generated.queue(), "named later", basicHeader(11, new byte[]{0, 0}));
            assertDelivery(channel, consumeOk.consumerTag(), 1, false, generated.queue(), bytes("named later"));
            send(channel, new BasicCancel(1, consumeOk.consumerTag(), false));
            assertEquals(new BasicCancelOk(1, consumeOk.consumerTag()), expect(channel, BasicCancelOk.class));

            send(channel, new QueueDeclare(
                    1, 0, "quiet", false, false, false, false, true, Map.of()));
            assertNull(channel.readOutbound(), "no-wait queue.declare has no declare-ok");
            send(channel, new BasicGet(1, 0, "quiet", true));
            assertEquals(new BasicGetEmpty(1, ""), expect(channel, BasicGetEmpty.class));
            publish(channel, "quiet", "purge me", basicHeader(8, new byte[]{0, 0}));
            send(channel, new QueuePurge(1, 0, "quiet", true));
            assertNull(channel.readOutbound(), "no-wait queue.purge has no purge-ok");
            send(channel, new BasicGet(1, 0, "quiet", true));
            assertEquals(new BasicGetEmpty(1, ""), expect(channel, BasicGetEmpty.class));

            publish(channel, "quiet", "consume me", basicHeader(10, new byte[]{0, 0}));
            send(channel, new BasicConsume(1, 0, "quiet", "quiet-tag", false, true, false, true, Map.of()));
            assertDelivery(channel, "quiet-tag", 2, false, "quiet", bytes("consume me"));
            assertNull(channel.readOutbound(), "no-wait consume still delivers but has no consume-ok");
            send(channel, new BasicCancel(1, "quiet-tag", true));
            assertNull(channel.readOutbound(), "no-wait cancel has no cancel-ok");

            send(channel, new QueueDelete(1, 0, "quiet", false, false, true));
            assertNull(channel.readOutbound(), "no-wait queue.delete has no delete-ok");
            send(channel, new QueueDeclare(
                    1, 0, "quiet", true, false, false, false, false, Map.of()));
            expectChannelClose(channel, 404, "NOT-FOUND", 1, AmqpMethod.QUEUE_DECLARE);
            acceptChannelClose(channel, 1);
            assertTrue(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void exclusiveQueueRejectsOtherConnectionsAndIsRemovedWhenItsOwnerCloses() {
        AmqpServerProperties properties = defaultProperties();
        AmqpBroker broker = new AmqpBroker(properties);
        EmbeddedChannel owner = openConnection(properties, broker, properties.getFrameMax());
        EmbeddedChannel other = openConnection(properties, broker, properties.getFrameMax());
        try {
            send(owner, new QueueDeclare(
                    1, 0, "owned", false, false, true, false, false, Map.of()));
            assertEquals("owned", expect(owner, QueueDeclareOk.class).queue());
            publish(owner, "owned", "private", basicHeader(7, new byte[]{0, 0}));

            send(other, new BasicGet(1, 0, "owned", false));
            expectChannelClose(other, 405, "RESOURCE-LOCKED", 1, AmqpMethod.BASIC_GET);
            acceptChannelClose(other, 1);
            reopenChannel(other, 1);
            send(other, new QueueDeclare(
                    1, 0, "owned", true, false, true, false, false, Map.of()));
            expectChannelClose(other, 405, "RESOURCE-LOCKED", 1, AmqpMethod.QUEUE_DECLARE);
            acceptChannelClose(other, 1);
            reopenChannel(other, 1);

            send(owner, new ConnectionClose(200, "OK", 0, 0));
            assertEquals(new ConnectionCloseOk(), expect(owner, ConnectionCloseOk.class));
            owner.runPendingTasks();
            assertFalse(owner.isActive());

            send(other, new QueueDeclare(
                    1, 0, "owned", true, false, false, false, false, Map.of()));
            expectChannelClose(other, 404, "NOT-FOUND", 1, AmqpMethod.QUEUE_DECLARE);
            acceptChannelClose(other, 1);
            reopenChannel(other, 1);
            send(other, new QueueDeclare(
                    1, 0, "owned", false, false, false, false, false, Map.of()));
            assertEquals("owned", expect(other, QueueDeclareOk.class).queue(),
                    "the exclusive name is reusable after the owner connection is gone");
        } finally {
            owner.finishAndReleaseAll();
            other.finishAndReleaseAll();
        }
    }

    @Test
    void otherConnectionCanRoutePublishToAnExclusiveReplyToQueue() {
        AmqpServerProperties properties = defaultProperties();
        AmqpBroker broker = new AmqpBroker(properties);
        EmbeddedChannel owner = openConnection(properties, broker, properties.getFrameMax());
        EmbeddedChannel other = openConnection(properties, broker, properties.getFrameMax());
        try {
            send(owner, new QueueDeclare(1, 0, "private.publish", false, false, true, false, false, Map.of()));
            assertEquals("private.publish", expect(owner, QueueDeclareOk.class).queue());

            String reply = "reply-message";
            publish(other, "private.publish", reply, basicHeader(reply.length(), new byte[]{0, 0}));
            assertTrue(other.isActive(), "cross-connection reply publishing keeps the channel open");
            assertNull(other.readOutbound(), "a successful publish to an exclusive queue has no reply");

            send(owner, new QueueDeclare(1, 0, "private.publish", true, false, true, false, false, Map.of()));
            QueueDeclareOk declaration = expect(owner, QueueDeclareOk.class);
            assertEquals(1, declaration.messageCount(),
                    "the other connection's routed publish must enter the owner's ready queue");

            send(owner, new BasicGet(1, 0, "private.publish", true));
            BasicGetOk delivery = expect(owner, BasicGetOk.class);
            assertEquals("private.publish", delivery.routingKey());
            assertContent(owner, basicHeader(reply.length(), new byte[]{0, 0}), bytes(reply));
        } finally {
            owner.finishAndReleaseAll();
            other.finishAndReleaseAll();
        }
    }

    @Test
    void autoDeleteQueuesNeedAConsumerAndAreRemovedAfterTheLastOneLeaves() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new QueueDeclare(
                    1, 0, "auto-cancel", false, false, false, true, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new BasicConsume(1, 0, "auto-cancel", "temp", false, true, false, false, Map.of()));
            assertEquals(new BasicConsumeOk(1, "temp"), expect(channel, BasicConsumeOk.class));
            send(channel, new BasicCancel(1, "temp", false));
            assertEquals(new BasicCancelOk(1, "temp"), expect(channel, BasicCancelOk.class));
            send(channel, new QueueDeclare(
                    1, 0, "auto-cancel", true, false, false, true, false, Map.of()));
            expectChannelClose(channel, 404, "NOT-FOUND", 1, AmqpMethod.QUEUE_DECLARE);
            acceptChannelClose(channel, 1);
            reopenChannel(channel, 1);

            send(channel, new QueueDeclare(
                    1, 0, "auto-close", false, false, false, true, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new QueueDeclare(
                    1, 0, "auto-close", true, false, false, true, false, Map.of()));
            assertEquals("auto-close", expect(channel, QueueDeclareOk.class).queue(),
                    "an auto-delete queue is not removed until it has had a consumer");
            send(channel, new BasicConsume(1, 0, "auto-close", "closing-consumer", false, true, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            send(channel, new ChannelClose(1, 200, "OK", 0, 0));
            assertEquals(new ChannelCloseOk(1), expect(channel, ChannelCloseOk.class));
            reopenChannel(channel, 1);
            send(channel, new QueueDeclare(
                    1, 0, "auto-close", true, false, false, true, false, Map.of()));
            expectChannelClose(channel, 404, "NOT-FOUND", 1, AmqpMethod.QUEUE_DECLARE);
            acceptChannelClose(channel, 1);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void noAckConsumerAutoAcknowledgesAllAvailableMessagesAndIgnoresPrefetch() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new QueueDeclare(
                    1, 0, "fireforget", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new BasicQos(1, 0, 1, false));
            expect(channel, BasicQosOk.class);
            send(channel, new BasicConsume(1, 0, "fireforget", "auto", false, true, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            publish(channel, "fireforget", "a", basicHeader(1, new byte[]{0, 0}));
            assertDelivery(channel, "auto", 1, false, "fireforget", bytes("a"));
            publish(channel, "fireforget", "b", basicHeader(1, new byte[]{0, 0}));
            assertDelivery(channel, "auto", 2, false, "fireforget", bytes("b"));
            publish(channel, "fireforget", "c", basicHeader(1, new byte[]{0, 0}));
            assertDelivery(channel, "auto", 3, false, "fireforget", bytes("c"));
            assertNull(channel.readOutbound());

            send(channel, new ChannelClose(1, 200, "OK", 0, 0));
            expect(channel, ChannelCloseOk.class);
            reopenChannel(channel, 1);
            send(channel, new QueueDeclare(
                    1, 0, "fireforget", true, false, false, false, false, Map.of()));
            QueueDeclareOk stats = expect(channel, QueueDeclareOk.class);
            assertEquals(0, stats.messageCount(), "auto-ack deliveries must not be requeued on close");
            assertEquals(0, stats.consumerCount());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void perConsumerAndChannelWideQosWindowsAreBothEnforced() {
        EmbeddedChannel perConsumer = openConnection();
        try {
            send(perConsumer, new QueueDeclare(
                    1, 0, "per-consumer", false, false, false, false, false, Map.of()));
            expect(perConsumer, QueueDeclareOk.class);
            send(perConsumer, new BasicQos(1, 0, 1, false));
            expect(perConsumer, BasicQosOk.class);
            send(perConsumer, new BasicConsume(1, 0, "per-consumer", "c1", false, false, false, false, Map.of()));
            assertEquals(new BasicConsumeOk(1, "c1"), expect(perConsumer, BasicConsumeOk.class));
            send(perConsumer, new BasicConsume(1, 0, "per-consumer", "c2", false, false, false, false, Map.of()));
            assertEquals(new BasicConsumeOk(1, "c2"), expect(perConsumer, BasicConsumeOk.class));
            publish(perConsumer, "per-consumer", "one", basicHeader(3, new byte[]{0, 0}));
            publish(perConsumer, "per-consumer", "two", basicHeader(3, new byte[]{0, 0}));
            assertDelivery(perConsumer, "c1", 1, false, "per-consumer", bytes("one"));
            assertDelivery(perConsumer, "c2", 2, false, "per-consumer", bytes("two"));
            assertNull(perConsumer.readOutbound(), "each consumer gets its own one-message window");
            send(perConsumer, new BasicAck(1, 0, true));
        } finally {
            perConsumer.finishAndReleaseAll();
        }

        EmbeddedChannel channelWide = openConnection();
        try {
            send(channelWide, new QueueDeclare(
                    1, 0, "channel-wide", false, false, false, false, false, Map.of()));
            expect(channelWide, QueueDeclareOk.class);
            send(channelWide, new BasicQos(1, 0, 1, true));
            expect(channelWide, BasicQosOk.class);
            send(channelWide, new BasicConsume(1, 0, "channel-wide", "c1", false, false, false, false, Map.of()));
            expect(channelWide, BasicConsumeOk.class);
            send(channelWide, new BasicConsume(1, 0, "channel-wide", "c2", false, false, false, false, Map.of()));
            expect(channelWide, BasicConsumeOk.class);
            publish(channelWide, "channel-wide", "one", basicHeader(3, new byte[]{0, 0}));
            publish(channelWide, "channel-wide", "two", basicHeader(3, new byte[]{0, 0}));
            BasicDeliver first = expect(channelWide, BasicDeliver.class);
            assertContent(channelWide, basicHeader(3, new byte[]{0, 0}), bytes("one"));
            assertNull(channelWide.readOutbound(), "global=true shares one outstanding window across both consumers");
            send(channelWide, new BasicAck(1, first.deliveryTag(), false));
            BasicDeliver second = expect(channelWide, BasicDeliver.class);
            assertContent(channelWide, basicHeader(3, new byte[]{0, 0}), bytes("two"));
            assertNull(channelWide.readOutbound());
            send(channelWide, new BasicAck(1, 0, true));
            assertTrue(channelWide.isActive());
        } finally {
            channelWide.finishAndReleaseAll();
        }
    }

    @Test
    void globalQosReleaseWakesConsumersOnOtherQueuesOfTheSameChannel() {
        withChannel(channel -> {
            send(channel, new QueueDeclare(
                    1, 0, "q1", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new QueueDeclare(
                    1, 0, "q2", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            publish(channel, "q1", "one", basicHeader(3, new byte[]{0, 0}));
            publish(channel, "q1", "another", basicHeader(7, new byte[]{0, 0}));
            publish(channel, "q2", "two", basicHeader(3, new byte[]{0, 0}));
            send(channel, new BasicQos(1, 0, 1, true));
            expect(channel, BasicQosOk.class);

            send(channel, new BasicConsume(1, 0, "q1", "c1", false, false, false, false, Map.of()));
            assertEquals(new BasicConsumeOk(1, "c1"), expect(channel, BasicConsumeOk.class));
            assertDelivery(channel, "c1", 1, false, "q1", bytes("one"));

            send(channel, new BasicConsume(1, 0, "q2", "c2", false, false, false, false, Map.of()));
            assertEquals(new BasicConsumeOk(1, "c2"), expect(channel, BasicConsumeOk.class));
            assertNull(channel.readOutbound(), "the channel-wide one-message window is already occupied");

            send(channel, new BasicAck(1, 1, false));
            assertDelivery(channel, "c2", 2, false, "q2", bytes("two"));
            send(channel, new BasicAck(1, 2, false));
            assertDelivery(channel, "c1", 3, false, "q1", bytes("another"));
            assertNull(channel.readOutbound());
            send(channel, new BasicAck(1, 3, false));
            assertTrue(channel.isActive());
        });
    }

    @Test
    void globalQosReleaseAfterNackAndRejectAlsoRotatesAcrossQueues() {
        withChannel(channel -> {
            send(channel, new QueueDeclare(
                    1, 0, "nack-a", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new QueueDeclare(
                    1, 0, "nack-b", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            publish(channel, "nack-a", "a", basicHeader(1, new byte[]{0, 0}));
            publish(channel, "nack-b", "b", basicHeader(1, new byte[]{0, 0}));
            send(channel, new BasicQos(1, 0, 1, true));
            expect(channel, BasicQosOk.class);
            send(channel, new BasicConsume(1, 0, "nack-a", "ca", false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            assertDelivery(channel, "ca", 1, false, "nack-a", bytes("a"));
            send(channel, new BasicConsume(1, 0, "nack-b", "cb", false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            assertNull(channel.readOutbound());
            send(channel, new BasicNack(1, 1, false, false));
            assertDelivery(channel, "cb", 2, false, "nack-b", bytes("b"));
            send(channel, new BasicAck(1, 2, false));
        });
        withChannel(channel -> {
            send(channel, new QueueDeclare(
                    1, 0, "reject-a", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new QueueDeclare(
                    1, 0, "reject-b", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            publish(channel, "reject-a", "a", basicHeader(1, new byte[]{0, 0}));
            publish(channel, "reject-b", "b", basicHeader(1, new byte[]{0, 0}));
            send(channel, new BasicQos(1, 0, 1, true));
            expect(channel, BasicQosOk.class);
            send(channel, new BasicConsume(1, 0, "reject-a", "ca", false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            assertDelivery(channel, "ca", 1, false, "reject-a", bytes("a"));
            send(channel, new BasicConsume(1, 0, "reject-b", "cb", false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            assertNull(channel.readOutbound());
            send(channel, new BasicReject(1, 1, false));
            assertDelivery(channel, "cb", 2, false, "reject-b", bytes("b"));
            send(channel, new BasicAck(1, 2, false));
        });
    }

    @Test
    void globalQosRotationContinuesAfterACanceledConsumersOldUnackedAreSettled() {
        withChannel(channel -> {
            for (String name : new String[]{"stale-qx", "fair-q1", "fair-q2"}) {
                send(channel, new QueueDeclare(
                        1, 0, name, false, false, false, false, false, Map.of()));
                expect(channel, QueueDeclareOk.class);
            }
            for (int index = 1; index <= 3; index++) {
                publish(channel, "stale-qx", "x" + index, basicHeader(2, new byte[]{0, 0}));
                publish(channel, "fair-q1", "a" + index, basicHeader(2, new byte[]{0, 0}));
            }
            publish(channel, "fair-q2", "b1", basicHeader(2, new byte[]{0, 0}));

            send(channel, new BasicQos(1, 0, 3, true));
            expect(channel, BasicQosOk.class);
            send(channel, new BasicConsume(1, 0, "stale-qx", "cX",
                    false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            for (int tag = 1; tag <= 3; tag++) {
                assertDelivery(channel, "cX", tag, false, "stale-qx",
                        bytes("x" + tag));
            }
            send(channel, new BasicConsume(1, 0, "fair-q1", "c1",
                    false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            send(channel, new BasicConsume(1, 0, "fair-q2", "c2",
                    false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            assertNull(channel.readOutbound(), "the old unacked deliveries keep the window full");

            send(channel, new BasicCancel(1, "cX", false));
            expect(channel, BasicCancelOk.class);
            send(channel, new BasicAck(1, 1, false));
            assertDelivery(channel, "c1", 4, false, "fair-q1", bytes("a1"));
            send(channel, new BasicAck(1, 2, false));
            assertDelivery(channel, "c2", 5, false, "fair-q2", bytes("b1"));
            send(channel, new BasicAck(1, 3, false));
            assertDelivery(channel, "c1", 6, false, "fair-q1", bytes("a2"));
            assertNull(channel.readOutbound());
        });
    }

    @Test
    void globalQosRotationContinuesAfterADeletedQueuesOldUnackedAreSettled() {
        withChannel(channel -> {
            for (String name : new String[]{"deleted-qx", "deleted-fair-q1", "deleted-fair-q2"}) {
                send(channel, new QueueDeclare(
                        1, 0, name, false, false, false, false, false, Map.of()));
                expect(channel, QueueDeclareOk.class);
            }
            for (int index = 1; index <= 3; index++) {
                publish(channel, "deleted-qx", "x" + index, basicHeader(2, new byte[]{0, 0}));
                publish(channel, "deleted-fair-q1", "a" + index, basicHeader(2, new byte[]{0, 0}));
            }
            publish(channel, "deleted-fair-q2", "b1", basicHeader(2, new byte[]{0, 0}));

            send(channel, new BasicQos(1, 0, 3, true));
            expect(channel, BasicQosOk.class);
            send(channel, new BasicConsume(1, 0, "deleted-qx", "cX",
                    false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            for (int tag = 1; tag <= 3; tag++) {
                assertDelivery(channel, "cX", tag, false, "deleted-qx",
                        bytes("x" + tag));
            }
            send(channel, new BasicConsume(1, 0, "deleted-fair-q1", "c1",
                    false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            send(channel, new BasicConsume(1, 0, "deleted-fair-q2", "c2",
                    false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            assertNull(channel.readOutbound(), "the old unacked deliveries keep the window full");

            send(channel, new QueueDelete(1, 0, "deleted-qx", false, false, false));
            assertEquals(new BasicCancel(1, "cX", true), expect(channel, BasicCancel.class));
            assertEquals(new QueueDeleteOk(1, 0), expect(channel, QueueDeleteOk.class));
            send(channel, new BasicAck(1, 1, false));
            assertDelivery(channel, "c1", 4, false, "deleted-fair-q1", bytes("a1"));
            send(channel, new BasicAck(1, 2, false));
            assertDelivery(channel, "c2", 5, false, "deleted-fair-q2", bytes("b1"));
            send(channel, new BasicAck(1, 3, false));
            assertDelivery(channel, "c1", 6, false, "deleted-fair-q1", bytes("a2"));
            assertNull(channel.readOutbound());
        });
    }

    @Test
    void noAckDeliveriesDoNotAdvanceTheSharedQosRotationCursor() {
        withChannel(channel -> {
            for (String name : new String[]{"manual-q1", "manual-q2", "noack-q"}) {
                send(channel, new QueueDeclare(
                        1, 0, name, false, false, false, false, false, Map.of()));
                expect(channel, QueueDeclareOk.class);
            }
            for (int index = 1; index <= 3; index++) {
                publish(channel, "manual-q1", "a" + index, basicHeader(2, new byte[]{0, 0}));
            }
            publish(channel, "manual-q2", "b1", basicHeader(2, new byte[]{0, 0}));

            send(channel, new BasicQos(1, 0, 1, true));
            expect(channel, BasicQosOk.class);
            send(channel, new BasicConsume(1, 0, "manual-q1", "c1",
                    false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            assertDelivery(channel, "c1", 1, false, "manual-q1", bytes("a1"));
            send(channel, new BasicConsume(1, 0, "manual-q2", "c2",
                    false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            send(channel, new BasicConsume(1, 0, "noack-q", "cN",
                    false, true, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            assertNull(channel.readOutbound(), "the global one-message window is already occupied");

            publish(channel, "noack-q", "n1", basicHeader(2, new byte[]{0, 0}));
            assertDelivery(channel, "cN", 2, false, "noack-q", bytes("n1"));
            send(channel, new BasicAck(1, 1, false));
            assertDelivery(channel, "c2", 3, false, "manual-q2", bytes("b1"));

            publish(channel, "noack-q", "n2", basicHeader(2, new byte[]{0, 0}));
            assertDelivery(channel, "cN", 4, false, "noack-q", bytes("n2"));
            send(channel, new BasicAck(1, 3, false));
            assertDelivery(channel, "c1", 5, false, "manual-q1", bytes("a2"));
            assertNull(channel.readOutbound());
        });
    }

    @Test
    void closingChannelAnswersASimultaneousPeerCloseWithCloseOk() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new BasicAck(1, 999, false));
            ChannelClose serverClose = expect(channel, ChannelClose.class);
            assertEquals(406, serverClose.replyCode(), "set up a server-initiated closing state");

            send(channel, new ChannelClose(1, 200, "OK", 0, 0));
            assertEquals(new ChannelCloseOk(1), expect(channel, ChannelCloseOk.class),
                    "after sending channel.close the peer's simultaneous close still requires close-ok");
            assertTrue(channel.isActive());

            send(channel, new ChannelCloseOk(1));
            assertNull(channel.readOutbound());
            reopenChannel(channel, 1);
            assertTrue(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void tuneOkUpdatesTheOutboundEncoderAndClosingStillEnforcesNegotiatedFrameMax() {
        AmqpServerProperties properties = defaultProperties();
        AmqpFrameEncoder encoder = new AmqpFrameEncoder(properties.getFrameMax());
        EmbeddedChannel pipeline = new EmbeddedChannel(encoder, new AmqpConnectionHandler(properties));
        try {
            pipeline.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
            send(pipeline, new ConnectionStartOk(Map.of(), "PLAIN", PLAIN_GUEST, "en_US"));
            assertEquals(properties.getFrameMax(), encoder.maxFrameSize());
            send(pipeline, new ConnectionTuneOk(2047, AmqpConstants.FRAME_MIN_SIZE, 60));
            assertEquals(AmqpConstants.FRAME_MIN_SIZE, encoder.maxFrameSize(),
                    "tune-ok must lower the actual pipeline encoder limit, not only the inbound check");
        } finally {
            pipeline.finishAndReleaseAll();
        }

        EmbeddedChannel closing = openConnection(defaultProperties(), AmqpConstants.FRAME_MIN_SIZE);
        try {
            send(closing, new ExchangeDeclare(
                    1, 0, "events", "direct", false, false, false, false, false, Map.of()));
            ConnectionClose close = expect(closing, ConnectionClose.class);
            assertEquals(540, close.replyCode());
            assertTrue(closing.isActive(), "the connection waits briefly for close-ok");

            // Wire size is 8 + 8185 = 8193 > negotiated 8192. The old CLOSING fast path
            // would decode/drop this frame instead of applying the negotiated limit.
            closing.writeInbound(new AmqpFrame(AmqpFrameType.METHOD, 0,
                    new byte[AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD + 1]));
            closing.runPendingTasks();
            assertNull(closing.readOutbound());
            assertFalse(closing.isActive(), "an over-limit frame while closing closes the socket");
        } finally {
            closing.finishAndReleaseAll();
        }
    }

    @Test
    void exclusiveConsumerConflictIsChannelScopedButDuplicateTagsAndUnsupportedQosAreConnectionErrors() {
        withChannel(channel -> {
            send(channel, new QueueDeclare(
                    1, 0, "consumer-rules", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new BasicConsume(1, 0, "consumer-rules", "first",
                    false, true, true, false, Map.of()));
            assertEquals(new BasicConsumeOk(1, "first"), expect(channel, BasicConsumeOk.class));

            send(channel, new BasicConsume(1, 0, "consumer-rules", "second",
                    false, true, false, false, Map.of()));
            expectChannelClose(channel, 403, "ACCESS-REFUSED", 1, AmqpMethod.BASIC_CONSUME);
            acceptChannelClose(channel, 1);
            reopenChannel(channel, 1);
            send(channel, new QueueDeclare(
                    1, 0, "consumer-rules", true, false, false, false, false, Map.of()));
            assertEquals(0, expect(channel, QueueDeclareOk.class).consumerCount(),
                    "a failed exclusive consume must not leak its consumer");

            send(channel, new BasicConsume(1, 0, "consumer-rules", "same",
                    false, true, false, false, Map.of()));
            assertEquals(new BasicConsumeOk(1, "same"), expect(channel, BasicConsumeOk.class));
            send(channel, new BasicConsume(1, 0, "consumer-rules", "same",
                    false, true, false, false, Map.of()));
            expectConnectionClose(channel, 530, "NOT-ALLOWED", AmqpMethod.BASIC_CONSUME);
            acceptConnectionClose(channel);
        });
        withChannel(channel -> {
            send(channel, new BasicQos(1, 100, 0, false));
            ConnectionClose unimplemented = expectConnectionClose(channel, 540, "NOT-IMPLEMENTED",
                    AmqpMethod.BASIC_QOS);
            assertTrue(unimplemented.replyText().contains("prefetch-size"), unimplemented.replyText());
            acceptConnectionClose(channel);
        });
    }

    @Test
    void connectionPendingContentBudgetRejectsOversubscriptionAndReleasesCompletedContent() {
        AmqpServerProperties properties = defaultProperties();
        properties.setMaxMessageSize(64);
        AmqpBroker broker = new AmqpBroker(properties);
        EmbeddedChannel channel = openConnection(properties, broker, properties.getFrameMax());
        try {
            byte[] header = basicHeader(64, new byte[]{0, 0});
            send(channel, new BasicPublish(1, 0, "", "not-finished", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, header));
            reopenChannel(channel, 2);
            send(channel, new BasicPublish(2, 0, "", "not-finished", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 2, header));
            assertNull(channel.readOutbound(), "two 64-byte in-flight bodies fit the 2x message budget");

            reopenChannel(channel, 3);
            send(channel, new BasicPublish(3, 0, "", "not-finished", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 3, header));
            ConnectionClose budget = expectConnectionClose(channel, 506, "RESOURCE-ERROR",
                    AmqpMethod.BASIC_PUBLISH);
            assertTrue(budget.replyText().contains("in-flight"), budget.replyText());
            acceptConnectionClose(channel);
        } finally {
            channel.finishAndReleaseAll();
        }

        EmbeddedChannel completing = openConnection(properties, broker, properties.getFrameMax());
        try {
            byte[] header = basicHeader(64, new byte[]{0, 0});
            send(completing, new BasicPublish(1, 0, "", "not-finished", false, false));
            send(completing, new AmqpFrame(AmqpFrameType.HEADER, 1, header));
            reopenChannel(completing, 2);
            send(completing, new BasicPublish(2, 0, "", "not-finished", false, false));
            send(completing, new AmqpFrame(AmqpFrameType.HEADER, 2, header));
            assertNull(completing.readOutbound(), "two 64-byte in-flight bodies fit the connection budget");

            send(completing, new AmqpFrame(AmqpFrameType.BODY, 1, new byte[64]));
            assertNull(completing.readOutbound(), "completing a message frees its reservation");
            reopenChannel(completing, 3);
            send(completing, new BasicPublish(3, 0, "", "not-finished", false, false));
            send(completing, new AmqpFrame(AmqpFrameType.HEADER, 3, header));
            assertNull(completing.readOutbound(), "released capacity can be reused");
            assertTrue(completing.isActive());
        } finally {
            completing.finishAndReleaseAll();
        }
    }

    @Test
    void closingConnectionReleasesAllInFlightBudgetEntries() throws Exception {
        AmqpServerProperties properties = defaultProperties();
        properties.setMaxMessageSize(64);
        AmqpBroker broker = new AmqpBroker(properties);
        EmbeddedChannel channel = openConnection(properties, broker, properties.getFrameMax());
        try {
            byte[] header = basicHeader(64, new byte[]{0, 0});
            send(channel, new BasicPublish(1, 0, "", "not-finished", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, header));
            reopenChannel(channel, 2);
            send(channel, new BasicPublish(2, 0, "", "not-finished", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 2, header));
            Map<?, ?> budget = (Map<?, ?>) readField(broker, "pendingByConnection");
            assertEquals(1, budget.size(), "one aggregate entry per connection");

            send(channel, new ConnectionClose(200, "OK", 0, 0));
            assertEquals(new ConnectionCloseOk(), expect(channel, ConnectionCloseOk.class));
            channel.runPendingTasks();
            assertFalse(channel.isActive());
            assertTrue(budget.isEmpty(), "connection cleanup must release every in-flight reservation");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void retainedHeaderPayloadBytesAreChargedToConnectionBudget() {
        AmqpServerProperties properties = defaultProperties();
        AmqpBroker broker = new AmqpBroker(properties);
        EmbeddedChannel channel = openConnection(properties, broker, properties.getFrameMax());
        try {
            byte[] maximalHeader = headerWithLargeTable(131_046);
            assertEquals(131_064, maximalHeader.length, "maximal header payload fits frame-max-8");

            send(channel, new BasicPublish(1, 0, "", "not-finished", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, maximalHeader));
            assertNull(channel.readOutbound());
            reopenChannel(channel, 2);
            send(channel, new BasicPublish(2, 0, "", "not-finished", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 2, maximalHeader));
            assertNull(channel.readOutbound(), "two maximal headers fit the header budget");

            reopenChannel(channel, 3);
            send(channel, new BasicPublish(3, 0, "", "not-finished", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 3, maximalHeader));
            ConnectionClose budget = expectConnectionClose(channel, 506, "RESOURCE-ERROR",
                    AmqpMethod.BASIC_PUBLISH);
            assertTrue(budget.replyText().contains("header"), budget.replyText());
            acceptConnectionClose(channel);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void oneByteBodyFramesAreCoalescedIntoBoundedBlocks() throws Exception {
        AmqpServerProperties properties = defaultProperties();
        AmqpBroker broker = new AmqpBroker(properties);
        EmbeddedChannel channel = openConnection(properties, broker, properties.getFrameMax());
        try {
            int bodySize = 16_384;
            send(channel, new QueueDeclare(
                    1, 0, "chunked", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            send(channel, new BasicPublish(1, 0, "", "chunked", false, false));
            send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1,
                    basicHeader(bodySize, new byte[]{0, 0})));

            byte[] expected = new byte[bodySize];
            for (int i = 0; i < expected.length - 1; i++) {
                expected[i] = (byte) (i % 251);
                send(channel, new AmqpFrame(AmqpFrameType.BODY, 1, new byte[]{expected[i]}));
            }
            int retainedBlocks = retainedBodyContainerSize(broker, 1);
            assertTrue(retainedBlocks <= 2,
                    "one-byte BODY frames must be coalesced; retained blocks=" + retainedBlocks);

            expected[bodySize - 1] = (byte) ((bodySize - 1) % 251);
            send(channel, new AmqpFrame(AmqpFrameType.BODY, 1, new byte[]{expected[bodySize - 1]}));
            send(channel, new BasicGet(1, 0, "chunked", true));
            assertEquals(1, expect(channel, BasicGetOk.class).deliveryTag());
            assertContent(channel, basicHeader(bodySize, new byte[]{0, 0}), expected);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void unknownAckChannelErrorReleasesAndRequeuesTheChannelsOutstandingDeliveries() {
        EmbeddedChannel channel = openConnection();
        try {
            send(channel, new QueueDeclare(
                    1, 0, "error-requeue", false, false, false, false, false, Map.of()));
            expect(channel, QueueDeclareOk.class);
            publish(channel, "error-requeue", "a", basicHeader(1, new byte[]{0, 0}));
            publish(channel, "error-requeue", "b", basicHeader(1, new byte[]{0, 0}));
            send(channel, new BasicConsume(1, 0, "error-requeue", "worker",
                    false, false, false, false, Map.of()));
            expect(channel, BasicConsumeOk.class);
            assertDelivery(channel, "worker", 1, false, "error-requeue", bytes("a"));
            assertDelivery(channel, "worker", 2, false, "error-requeue", bytes("b"));

            send(channel, new BasicAck(1, 999, false));
            expectChannelClose(channel, 406, "PRECONDITION-FAILED", 1, AmqpMethod.BASIC_ACK);
            acceptChannelClose(channel, 1);

            reopenChannel(channel, 1);
            send(channel, new QueueDeclare(
                    1, 0, "error-requeue", true, false, false, false, false, Map.of()));
            QueueDeclareOk stats = expect(channel, QueueDeclareOk.class);
            assertEquals(2, stats.messageCount(),
                    "respondChannelError must requeue both unacked deliveries before close-ok");
            assertEquals(0, stats.consumerCount());
            send(channel, new BasicGet(1, 0, "error-requeue", false));
            BasicGetOk redelivered = expect(channel, BasicGetOk.class);
            assertTrue(redelivered.redelivered());
            assertContent(channel, basicHeader(1, new byte[]{0, 0}), bytes("a"));
            assertTrue(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void oversizedHeaderIsNotPushedToSmallFrameConsumerAndRemainsAvailableToCapableOne() {
        AmqpServerProperties properties = defaultProperties();
        AmqpBroker broker = new AmqpBroker(properties);
        EmbeddedChannel publisher = openConnection(properties, broker, properties.getFrameMax());
        EmbeddedChannel small = openConnection(properties, broker, AmqpConstants.FRAME_MIN_SIZE);
        EmbeddedChannel capable = openConnection(properties, broker, properties.getFrameMax());
        try {
            send(publisher, new QueueDeclare(
                    1, 0, "wide-header", false, false, false, false, false, Map.of()));
            expect(publisher, QueueDeclareOk.class);
            byte[] largeHeader = headerWithLargeTable(9_000);
            assertTrue(largeHeader.length + 8 > AmqpConstants.FRAME_MIN_SIZE);
            publish(publisher, "wide-header", "small-body", largeHeader);

            send(small, new BasicConsume(1, 0, "wide-header", "small-window",
                    false, false, false, false, Map.of()));
            expect(small, BasicConsumeOk.class);
            assertNull(small.readOutbound(),
                    "a consumer that negotiated 8192 cannot receive a header whose wire size is larger");
            send(small, new BasicGet(1, 0, "wide-header", true));
            expectConnectionClose(small, 501, "FRAME-ERROR", AmqpMethod.BASIC_GET);
            acceptConnectionClose(small);

            send(capable, new BasicConsume(1, 0, "wide-header", "large-window",
                    false, false, false, false, Map.of()));
            expect(capable, BasicConsumeOk.class);
            BasicDeliver delivery = expect(capable, BasicDeliver.class);
            assertEquals("large-window", delivery.consumerTag());
            assertContent(capable, largeHeader, bytes("small-body"));
            System.out.println("T03 mixed frame-max: small consumer did not get oversized header;"
                    + " large-frame consumer received it intact");
        } finally {
            publisher.finishAndReleaseAll();
            small.finishAndReleaseAll();
            capable.finishAndReleaseAll();
        }
    }

    @Test
    void basicGetUnblocksConsumerBehindAnOversizedHeader() {
        AmqpServerProperties properties = defaultProperties();
        AmqpBroker broker = new AmqpBroker(properties);
        EmbeddedChannel publisher = openConnection(properties, broker, properties.getFrameMax());
        EmbeddedChannel small = openConnection(properties, broker, AmqpConstants.FRAME_MIN_SIZE);
        EmbeddedChannel capable = openConnection(properties, broker, properties.getFrameMax());
        try {
            send(publisher, new QueueDeclare(
                    1, 0, "wide-header-get", false, false, false, false, false, Map.of()));
            expect(publisher, QueueDeclareOk.class);
            byte[] largeHeader = headerWithLargeTable(9_000);
            publish(publisher, "wide-header-get", "0123456789", largeHeader);
            publish(publisher, "wide-header-get", "second", basicHeader(6, new byte[]{0, 0}));

            send(small, new BasicConsume(1, 0, "wide-header-get", "small-window",
                    false, false, false, false, Map.of()));
            expect(small, BasicConsumeOk.class);
            assertNull(small.readOutbound(),
                    "the oversized first header must not be pushed to the small-frame consumer");

            send(capable, new BasicGet(1, 0, "wide-header-get", false));
            assertEquals(1, expect(capable, BasicGetOk.class).deliveryTag());
            assertContent(capable, largeHeader, bytes("0123456789"));

            BasicDeliver delivery = expect(small, BasicDeliver.class);
            assertEquals("small-window", delivery.consumerTag());
            assertContent(small, basicHeader(6, new byte[]{0, 0}), bytes("second"));
        } finally {
            publisher.finishAndReleaseAll();
            small.finishAndReleaseAll();
            capable.finishAndReleaseAll();
        }
    }

    private interface ChannelScenario {
        void run(EmbeddedChannel channel);
    }

    private static void withChannel(ChannelScenario scenario) {
        withChannel(defaultProperties(), scenario);
    }

    private static void withChannel(AmqpServerProperties properties, ChannelScenario scenario) {
        EmbeddedChannel channel = openConnection(properties, properties.getFrameMax());
        try {
            scenario.run(channel);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static EmbeddedChannel openConnection() {
        return openConnection(defaultProperties(), AmqpConstants.DEFAULT_FRAME_MAX);
    }

    private static EmbeddedChannel openConnection(int negotiatedFrameMax) {
        return openConnection(defaultProperties(), negotiatedFrameMax);
    }

    private static EmbeddedChannel openConnection(AmqpServerProperties properties, int negotiatedFrameMax) {
        return openConnection(properties, new AmqpBroker(properties), negotiatedFrameMax);
    }

    private static EmbeddedChannel openConnection(AmqpServerProperties properties, AmqpBroker broker,
                                                  int negotiatedFrameMax) {
        EmbeddedChannel channel = new EmbeddedChannel(new AmqpConnectionHandler(properties, System::nanoTime, broker));
        channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
        expect(channel, AmqpCommand.ConnectionStart.class);
        send(channel, new ConnectionStartOk(Map.of(), "PLAIN", PLAIN_GUEST, "en_US"));
        expect(channel, AmqpCommand.ConnectionTune.class);
        send(channel, new ConnectionTuneOk(properties.getChannelMax(), negotiatedFrameMax, 60));
        send(channel, new ConnectionOpen("/", "", false));
        expect(channel, AmqpCommand.ConnectionOpenOk.class);
        send(channel, new ChannelOpen(1, ""));
        assertEquals(new ChannelOpenOk(1, ""), expect(channel, ChannelOpenOk.class));
        return channel;
    }

    private static AmqpServerProperties defaultProperties() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHost("127.0.0.1");
        properties.setPort(0);
        properties.setChannelMax(2047);
        properties.setFrameMax(131_072);
        properties.setHeartbeat(60);
        properties.setMaxMessageSize(1_048_576);
        return properties;
    }

    private static void reopenChannel(EmbeddedChannel channel, int number) {
        send(channel, new ChannelOpen(number, ""));
        assertEquals(new ChannelOpenOk(number, ""), expect(channel, ChannelOpenOk.class));
    }

    private static void publish(EmbeddedChannel channel, String routingKey, String body, byte[] header) {
        send(channel, new BasicPublish(1, 0, "", routingKey, false, false));
        send(channel, new AmqpFrame(AmqpFrameType.HEADER, 1, header));
        if (!body.isEmpty()) {
            send(channel, new AmqpFrame(AmqpFrameType.BODY, 1, bytes(body)));
        }
    }

    private static void assertDelivery(EmbeddedChannel channel, String consumerTag, long deliveryTag,
                                       boolean redelivered, String routingKey, byte[] body) {
        BasicDeliver delivery = expect(channel, BasicDeliver.class);
        assertEquals(consumerTag, delivery.consumerTag());
        assertEquals(deliveryTag, delivery.deliveryTag());
        assertEquals(redelivered, delivery.redelivered());
        assertEquals("", delivery.exchange());
        assertEquals(routingKey, delivery.routingKey());
        assertContent(channel, basicHeader(body.length, new byte[]{0, 0}), body);
    }

    private static void assertContent(EmbeddedChannel channel, byte[] header, byte[] body) {
        AmqpFrame headerFrame = readFrame(channel);
        assertEquals(AmqpFrameType.HEADER, headerFrame.type());
        assertArrayEquals(header, headerFrame.payload(), "content header bytes must be preserved");
        ByteArrayOutputStream actual = new ByteArrayOutputStream();
        while (actual.size() < body.length) {
            AmqpFrame part = readFrame(channel);
            assertEquals(AmqpFrameType.BODY, part.type());
            actual.writeBytes(part.payload());
        }
        assertArrayEquals(body, actual.toByteArray());
        if (body.length == 0) {
            assertNull(channel.readOutbound(), "zero-length content has no BODY frame");
        }
    }

    private static ConnectionClose assertFrameError(EmbeddedChannel channel) {
        AmqpFrame frame = readFrame(channel);
        ConnectionClose close = assertInstanceOf(ConnectionClose.class, AmqpCommandCodec.decode(frame));
        assertEquals(AmqpConstants.REPLY_FRAME_ERROR, close.replyCode());
        assertFalse(close.replyText().isBlank());
        assertFalse(channel.isActive(), "FRAME-ERROR is fatal and the server closes the socket");
        return close;
    }

    private static AmqpFrame readFrame(EmbeddedChannel channel) {
        Object outbound = channel.readOutbound();
        assertNotNull(outbound, "expected an outbound AMQP frame");
        return assertInstanceOf(AmqpFrame.class, outbound);
    }

    private static <T extends AmqpCommand> T expect(EmbeddedChannel channel, Class<T> type) {
        AmqpCommand command = AmqpCommandCodec.decode(readFrame(channel));
        return type.cast(command);
    }

    private static ChannelClose expectChannelClose(EmbeddedChannel channel, int code, String name,
                                                   int channelNumber, AmqpMethod offendingMethod) {
        ChannelClose close = expect(channel, ChannelClose.class);
        assertEquals(channelNumber, close.channel());
        assertEquals(code, close.replyCode());
        assertTrue(close.replyText().startsWith(name + " - "), close.replyText());
        assertEquals(offendingMethod.classId(), close.classId());
        assertEquals(offendingMethod.methodId(), close.methodId());
        return close;
    }

    private static ConnectionClose expectConnectionClose(EmbeddedChannel channel, int code, String name,
                                                         AmqpMethod offendingMethod) {
        ConnectionClose close = expect(channel, ConnectionClose.class);
        assertEquals(code, close.replyCode());
        assertTrue(close.replyText().startsWith(name + " - "), close.replyText());
        assertEquals(offendingMethod.classId(), close.classId());
        assertEquals(offendingMethod.methodId(), close.methodId());
        return close;
    }

    private static void acceptConnectionClose(EmbeddedChannel channel) {
        send(channel, new ConnectionCloseOk());
        channel.runPendingTasks();
        assertFalse(channel.isActive(), "hard error must close the whole connection");
    }

    private static int retainedBodyContainerSize(AmqpBroker broker, int channel) throws Exception {
        Object session = null;
        var groups = (java.util.Map<?, ?>) readField(broker, "channelsByConnection");
        for (Object group : groups.values()) {
            for (Object candidate : (Iterable<?>) group) {
                if (((Number) readField(candidate, "channel")).intValue() == channel) {
                    session = candidate;
                    break;
                }
            }
            if (session != null) break;
        }
        assertNotNull(session, "opened session must be present");
        Object pending = readField(session, "pending");
        Field container = pending.getClass().getDeclaredField("bodyBlocks");
        container.setAccessible(true);
        return ((List<?>) container.get(pending)).size();
    }

    private static Object readField(Object target, String name) throws ReflectiveOperationException {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static void acceptChannelClose(EmbeddedChannel channel, int number) {
        send(channel, new ChannelCloseOk(number));
        assertNull(channel.readOutbound(), "channel.close-ok has no reply");
        assertTrue(channel.isActive(), "closing one channel leaves the connection open");
    }

    private static void send(EmbeddedChannel channel, AmqpCommand command) {
        channel.writeInbound(AmqpCommandCodec.encode(command));
    }

    private static void send(EmbeddedChannel channel, AmqpFrame frame) {
        channel.writeInbound(frame);
    }

    private static byte[] basicHeader(long bodySize, byte[] propertyBytes) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeShort(out, 60);
        writeShort(out, 0);
        writeLong(out, bodySize);
        out.writeBytes(propertyBytes);
        return out.toByteArray();
    }

    private static byte[] rawHeader(int classId, int weight, long bodySize, int flags) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeShort(out, classId);
        writeShort(out, weight);
        writeLong(out, bodySize);
        writeShort(out, flags);
        return out.toByteArray();
    }

    /** Property flags plus content-type=text/plain and delivery-mode=2. */
    private static byte[] properties(String contentType) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeShort(out, 0x9000);
        out.write(contentType.length());
        out.writeBytes(contentType.getBytes(StandardCharsets.UTF_8));
        out.write(2);
        return out.toByteArray();
    }

    private static byte[] headerWithLargeTable(int tableBytes) {
        // One valid string entry: shortstr key "x" (2 B), tag 'S' (1 B), uint32 length (4 B),
        // then the remaining bytes as the string value.
        int stringBytes = tableBytes - 7;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeShort(out, 0x2000); // only the headers field is present
        out.write((tableBytes >>> 24) & 0xFF);
        out.write((tableBytes >>> 16) & 0xFF);
        out.write((tableBytes >>> 8) & 0xFF);
        out.write(tableBytes & 0xFF);
        out.write(1);
        out.write('x');
        out.write('S');
        out.write((stringBytes >>> 24) & 0xFF);
        out.write((stringBytes >>> 16) & 0xFF);
        out.write((stringBytes >>> 8) & 0xFF);
        out.write(stringBytes & 0xFF);
        out.writeBytes(new byte[stringBytes]);
        return basicHeader(10, out.toByteArray());
    }

    private static void writeShort(ByteArrayOutputStream out, int value) {
        out.write((value >>> 8) & 0xFF);
        out.write(value & 0xFF);
    }

    private static void writeLong(ByteArrayOutputStream out, long value) {
        for (int shift = 56; shift >= 0; shift -= 8) {
            out.write((int) ((value >>> shift) & 0xFF));
        }
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
