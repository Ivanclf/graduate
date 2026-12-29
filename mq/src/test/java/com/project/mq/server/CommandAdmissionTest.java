package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpProtocolHeader;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.stream.ChunkedWriteHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class CommandAdmissionTest {
    @Test
    void concurrentGuardsShareOneByteLimitAndReplayEveryDeferredFrame() throws Exception {
        var properties = new AmqpServerProperties();
        properties.setFrameMax(1 << 20);
        var admission = new CommandAdmission(properties);
        var body = new AmqpFrame(AmqpFrameType.BODY, 1,
                new byte[(1 << 20) - AmqpConstants.FRAME_OVERHEAD]);
        var channels = new java.util.ArrayList<EmbeddedChannel>();
        var start = new java.util.concurrent.CyclicBarrier(8);
        try (var workers = java.util.concurrent.Executors.newFixedThreadPool(8)) {
            var futures = new java.util.ArrayList<java.util.concurrent.Future<?>>();
            for (int i = 0; i < 8; i++) {
                var channel = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
                channels.add(channel);
                futures.add(workers.submit(() -> {
                    for (int j = 0; j < 12; j++) {
                        start.await(5, TimeUnit.SECONDS);
                        channel.writeInbound(body);
                    }
                    return null;
                }));
            }
            for (var future : futures) future.get(10, TimeUnit.SECONDS);
            int admitted = channels.stream().mapToInt(ch -> ch.inboundMessages().size()).sum();
            assertEquals(64, admitted, "the global window is 64 MiB including frame overhead");
            int total = 0;
            for (var channel : channels) total += releaseAll(channel);
            for (var channel : channels) {
                channel.runPendingTasks();
                total += releaseAll(channel);
            }
            assertEquals(96, total);
        } finally {
            for (var channel : channels) channel.finishAndReleaseAll();
        }
    }

    @Test
    void trackingAndReleasingRequestsNeverHashesTheirPayload() {
        var channel = new EmbeddedChannel(new CommandAdmission().guard(
                new AmqpConnectionHandler(new AmqpServerProperties())));
        Object payload = new Object() {
            @Override public int hashCode() {
                throw new AssertionError("request tracking traversed payload");
            }
        };
        try {
            channel.writeInbound(payload, payload);
            assertEquals(2, releaseAll(channel));
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static EmbeddedChannel open(AmqpServerProperties properties, AmqpBroker broker,
                                        ChannelOutboundHandlerAdapter outbound) {
        var handler = new AmqpConnectionHandler(properties, System::nanoTime, broker);
        var channel = new EmbeddedChannel(outbound, new ChunkedWriteHandler(),
                new CommandAdmission().guard(handler), handler);
        channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
        send(channel, new AmqpCommand.ConnectionStartOk(Map.of(), "PLAIN",
                "\0guest\0guest".getBytes(StandardCharsets.UTF_8), "en_US"));
        send(channel, new AmqpCommand.ConnectionTuneOk(properties.getChannelMax(), properties.getFrameMax(), 0));
        send(channel, new AmqpCommand.ConnectionOpen("/", "", false));
        send(channel, new AmqpCommand.ChannelOpen(1, ""));
        send(channel, new AmqpCommand.ConfirmSelect(1, false));
        for (int i = 0; i < 5; i++) assertNotNull(channel.readOutbound());
        return channel;
    }

    private static void send(EmbeddedChannel channel, AmqpCommand command) {
        channel.writeInbound(AmqpCommandCodec.encode(command));
    }

    private static void publish(EmbeddedChannel channel, String queue, int size, boolean mandatory) {
        send(channel, new AmqpCommand.BasicPublish(1, 0, "", queue, mandatory, false));
        byte[] header = ByteBuffer.allocate(14).putShort((short) 60).putShort((short) 0)
                .putLong(size).putShort((short) 0).array();
        channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 1, header));
        channel.writeInbound(new AmqpFrame(AmqpFrameType.BODY, 1, new byte[size]));
    }

    private static AmqpCommand read(EmbeddedChannel channel) {
        return AmqpCommandCodec.decode(assertInstanceOf(AmqpFrame.class, channel.readOutbound()));
    }

    @ParameterizedTest
    @EnumSource(value = AmqpFrameType.class, names = {"METHOD", "HEADER", "BODY"})
    void failedMandatoryReturnNeverConfirms(AmqpFrameType part) {
        var p = new AmqpServerProperties();
        var channel = open(p, new AmqpBroker(p), new ChannelOutboundHandlerAdapter() {
            @Override public void write(ChannelHandlerContext ctx, Object message, ChannelPromise promise) {
                if (message instanceof AmqpFrame frame && frame.type() == part &&
                        (part != AmqpFrameType.METHOD || AmqpCommandCodec.decode(frame) instanceof AmqpCommand.BasicReturn)) {
                    if (part == AmqpFrameType.BODY) promise.cancel(false);
                    else promise.setFailure(new java.io.IOException("return failed"));
                } else ctx.write(message, promise);
            }
        });
        try {
            publish(channel, "absent", 16, true);
            channel.runPendingTasks();
            assertFalse(channel.isActive());
            AmqpFrame frame;
            while ((frame = channel.readOutbound()) != null) {
                if (frame.type() == AmqpFrameType.METHOD) {
                    assertFalse(AmqpCommandCodec.decode(frame) instanceof AmqpCommand.BasicAck);
                }
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void lateReturnCompletionFencesLaterPublishesAndReleasesReads() {
        var p = new AmqpServerProperties();
        var delay = new ChannelOutboundHandlerAdapter() {
            ChannelPromise pending;
            @Override public void write(ChannelHandlerContext ctx, Object message, ChannelPromise promise) {
                if (message instanceof AmqpFrame frame && frame.type() == AmqpFrameType.BODY) {
                    pending = promise;
                    ctx.write(message);
                } else ctx.write(message, promise);
            }
        };
        var channel = open(p, new AmqpBroker(p), delay);
        try {
            publish(channel, "absent", 16, true);
            assertInstanceOf(AmqpCommand.BasicReturn.class, read(channel));
            assertEquals(AmqpFrameType.HEADER, ((AmqpFrame) channel.readOutbound()).type());
            assertEquals(AmqpFrameType.BODY, ((AmqpFrame) channel.readOutbound()).type());
            publish(channel, "absent", 16, false);
            assertNull(channel.readOutbound());
            delay.pending.setSuccess();
            channel.runPendingTasks();
            assertEquals(new AmqpCommand.BasicAck(1, 1, false), read(channel));
            assertEquals(new AmqpCommand.BasicAck(1, 2, false), read(channel));
            assertTrue(channel.config().isAutoRead());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void delayedReturnOnOneChannelDoesNotBlockAnotherChannel() {
        var p = new AmqpServerProperties();
        var delay = new ChannelOutboundHandlerAdapter() {
            ChannelPromise pending;
            boolean holdBody;

            @Override
            public void write(ChannelHandlerContext ctx, Object message, ChannelPromise promise) {
                if (holdBody && message instanceof AmqpFrame frame && frame.type() == AmqpFrameType.BODY) {
                    pending = promise;
                    ctx.write(message);
                } else {
                    ctx.write(message, promise);
                }
            }
        };
        var channel = open(p, new AmqpBroker(p), delay);
        try {
            send(channel, new AmqpCommand.ChannelOpen(2, ""));
            assertEquals(new AmqpCommand.ChannelOpenOk(2, ""), read(channel));
            delay.holdBody = true;
            publish(channel, "absent", 16, true);
            assertInstanceOf(AmqpCommand.BasicReturn.class, read(channel));
            assertEquals(AmqpFrameType.HEADER, ((AmqpFrame) channel.readOutbound()).type());
            assertEquals(AmqpFrameType.BODY, ((AmqpFrame) channel.readOutbound()).type());

            send(channel, new AmqpCommand.QueueDeclare(
                    1, 0, "blocked-channel", false, false, false, false, false, Map.of()));
            send(channel, new AmqpCommand.QueueDeclare(
                    2, 0, "free-channel", false, false, false, false, false, Map.of()));
            AmqpCommand.QueueDeclareOk free = assertInstanceOf(AmqpCommand.QueueDeclareOk.class,
                    read(channel));
            assertEquals(2, free.channel());
            assertEquals("free-channel", free.queue());

            delay.pending.setSuccess();
            channel.runPendingTasks();
            assertEquals(new AmqpCommand.BasicAck(1, 1, false), read(channel));
            AmqpCommand.QueueDeclareOk blocked = assertInstanceOf(AmqpCommand.QueueDeclareOk.class,
                    read(channel));
            assertEquals(1, blocked.channel());
            assertEquals("blocked-channel", blocked.queue());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void pressureReadsStopAtFirstPublishAndResumeItsCompleteContentInOrder() {
        var p = new AmqpServerProperties();
        p.setMemoryHighWatermarkBytes(1024);
        p.setMemoryLowWatermarkBytes(512);
        var broker = new AmqpBroker(p);
        var reads = new ChannelOutboundHandlerAdapter() {
            int manual;
            @Override public void read(ChannelHandlerContext ctx) {
                if (!ctx.channel().config().isAutoRead()) manual++;
                ctx.read();
            }
        };
        var publisher = open(p, broker, reads);
        var consumer = open(p, broker, new ChannelOutboundHandlerAdapter());
        try {
            send(publisher, new AmqpCommand.QueueDeclare(1, 0, "q", false, false, false, false, false, Map.of()));
            assertInstanceOf(AmqpCommand.QueueDeclareOk.class, read(publisher));
            publish(publisher, "q", 1000, false);
            assertEquals(new AmqpCommand.BasicAck(1, 1, false), read(publisher));
            assertTrue(reads.manual > 0);
            int before = reads.manual;
            publish(publisher, "q", 32, false);
            publish(publisher, "q", 64, false);
            assertNull(publisher.readOutbound());
            assertEquals(before, reads.manual);
            assertEquals(1, broker.resourceSnapshot().retainedMessages());
            send(consumer, new AmqpCommand.QueuePurge(1, 0, "q", false));
            assertInstanceOf(AmqpCommand.QueuePurgeOk.class, read(consumer));
            publisher.runPendingTasks();
            assertEquals(new AmqpCommand.BasicAck(1, 2, false), read(publisher));
            assertEquals(new AmqpCommand.BasicAck(1, 3, false), read(publisher));
            assertEquals(2, broker.resourceSnapshot().retainedMessages());
            assertEquals(0, broker.resourceSnapshot().assemblingBytes());
        } finally {
            publisher.finishAndReleaseAll();
            consumer.finishAndReleaseAll();
        }
    }

    @Test
    void ownerCanDrainExclusiveQueueAfterCrossingHighMark() {
        var p = new AmqpServerProperties();
        p.setMemoryHighWatermarkBytes(1024);
        p.setMemoryLowWatermarkBytes(512);
        p.setMaxReadPause(java.time.Duration.ofSeconds(2));
        var broker = new AmqpBroker(p);
        var channel = open(p, broker, new ChannelOutboundHandlerAdapter());
        try {
            send(channel, new AmqpCommand.QueueDeclare(1, 0, "q", false, false, true, false, false, Map.of()));
            assertInstanceOf(AmqpCommand.QueueDeclareOk.class, read(channel));
            publish(channel, "q", 1000, false);
            assertEquals(new AmqpCommand.BasicAck(1, 1, false), read(channel));
            assertTrue(broker.resourceSnapshot().backpressured());
            assertFalse(channel.config().isAutoRead());
            send(channel, new AmqpCommand.BasicGet(1, 0, "q", false));
            assertInstanceOf(AmqpCommand.BasicGetOk.class, read(channel));
            assertNotNull(channel.readOutbound());
            assertNotNull(channel.readOutbound());
            send(channel, new AmqpCommand.BasicAck(1, 1, false));
            channel.advanceTimeBy(3, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();
            assertTrue(channel.isActive() && channel.config().isAutoRead());
            assertEquals(0, broker.resourceSnapshot().retainedMessages());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void saturatedDataQueuesLeaveControlHeadroomForOtherConnectionsSettlements() {
        var admission = new CommandAdmission();
        var properties = new AmqpServerProperties();
        var first = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var second = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var consumer = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var frame = new AmqpFrame(AmqpFrameType.BODY, 1, new byte[8]);
        long minPayload = AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
        int maxMessageFrames = (int) (((16L << 20) + minPayload - 1) / minPayload) + 2;
        int localDataHigh = Math.max(2048, maxMessageFrames + 256);
        try {
            for (int i = 0; i < localDataHigh; i++) {
                first.writeInbound(frame);
                second.writeInbound(frame);
            }
            assertTrue(first.isActive() && second.isActive());
            first.writeInbound(frame);
            second.writeInbound(frame);
            var ack = AmqpCommandCodec.encode(new AmqpCommand.BasicAck(1, 5, false));
            consumer.writeInbound(ack, AmqpFrame.heartbeat());
            assertTrue(consumer.isActive());
            CommandAdmission.Request request = consumer.readInbound();
            assertEquals(ack, request.message());
            request.release().run();
            CommandAdmission.Request heartbeat = consumer.readInbound();
            assertEquals(AmqpFrame.heartbeat(), heartbeat.message());
            heartbeat.release().run();
            assertEquals(localDataHigh, releaseAll(first),
                    "data beyond the global high watermark is held, not dropped");
            assertEquals(localDataHigh, releaseAll(second));
        } finally {
            for (var channel : java.util.List.of(first, second, consumer)) {
                CommandAdmission.Request request;
                while ((request = channel.readInbound()) != null) request.release().run();
                channel.finishAndReleaseAll();
            }
        }
    }

    @Test
    void controlFrameBypassesDeferredDataOnTheSameConnection() {
        var admission = new CommandAdmission();
        var properties = new AmqpServerProperties();
        var first = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var second = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var consumer = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var frame = new AmqpFrame(AmqpFrameType.BODY, 1, new byte[8]);
        long minPayload = AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
        int maxMessageFrames = (int) (((16L << 20) + minPayload - 1) / minPayload) + 2;
        int localDataHigh = Math.max(2048, maxMessageFrames + 256);
        try {
            for (int i = 0; i < localDataHigh; i++) {
                first.writeInbound(frame);
                second.writeInbound(frame);
            }
            first.writeInbound(frame);
            second.writeInbound(frame);

            var data = AmqpCommandCodec.encode(new AmqpCommand.BasicQos(1, 0, 0, false));
            var ack = AmqpCommandCodec.encode(new AmqpCommand.BasicAck(1, 5, false));
            consumer.writeInbound(data);
            consumer.writeInbound(ack);
            CommandAdmission.Request forwarded = consumer.readInbound();
            assertNotNull(forwarded,
                    "an acknowledgement must not be stranded behind a deferred non-control frame");
            assertEquals(ack, forwarded.message());
            forwarded.release().run();
            assertNull(consumer.readInbound());
        } finally {
            assertEquals(localDataHigh, releaseAll(first));
            assertEquals(localDataHigh, releaseAll(second));
            for (var channel : java.util.List.of(first, second, consumer)) {
                CommandAdmission.Request request;
                while ((request = channel.readInbound()) != null) request.release().run();
                channel.finishAndReleaseAll();
            }
        }
    }

    @Test
    void controlFrameStaysBehindDeferredContentOnItsOwnChannel() {
        var admission = new CommandAdmission();
        var properties = new AmqpServerProperties();
        var channel = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var frame = new AmqpFrame(AmqpFrameType.BODY, 1, new byte[8]);
        long minPayload = AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
        int maxMessageFrames = (int) (((16L << 20) + minPayload - 1) / minPayload) + 2;
        int localDataHigh = Math.max(2048, maxMessageFrames + 256);
        try {
            for (int i = 0; i < localDataHigh; i++) {
                channel.writeInbound(frame);
            }
            AmqpFrame deferredBody = new AmqpFrame(AmqpFrameType.BODY, 1, new byte[4]);
            AmqpFrame ack = AmqpCommandCodec.encode(new AmqpCommand.BasicAck(1, 5, false));
            channel.writeInbound(deferredBody);
            channel.writeInbound(ack);

            var forwarded = new java.util.ArrayList<CommandAdmission.Request>();
            CommandAdmission.Request request;
            while ((request = channel.readInbound()) != null) {
                forwarded.add(request);
            }
            assertEquals(localDataHigh, forwarded.size(),
                    "the deferred BODY and the same-channel acknowledgement must wait until credit returns");
            for (CommandAdmission.Request released : forwarded) {
                released.release().run();
            }
            channel.runPendingTasks();

            CommandAdmission.Request content = channel.readInbound();
            assertNotNull(content);
            assertEquals(deferredBody, content.message(),
                    "deferred content must be released before later frames on the same channel");
            content.release().run();
            CommandAdmission.Request settlement = channel.readInbound();
            assertNotNull(settlement);
            assertEquals(ack, settlement.message(),
                    "the acknowledgement must follow the deferred content on the same channel");
            settlement.release().run();
            assertNull(channel.readInbound());
        } finally {
            CommandAdmission.Request request;
            while ((request = channel.readInbound()) != null) request.release().run();
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void dataFrameDoesNotOvertakeAnEarlierDeferredControlFrame() {
        var admission = new CommandAdmission();
        var properties = new AmqpServerProperties();
        var first = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var second = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var consumer = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var frame = new AmqpFrame(AmqpFrameType.BODY, 1, new byte[8]);
        long minPayload = AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
        int maxMessageFrames = (int) (((16L << 20) + minPayload - 1) / minPayload) + 2;
        int localDataHigh = Math.max(2048, maxMessageFrames + 256);
        try {
            for (int i = 0; i < localDataHigh; i++) {
                first.writeInbound(frame);
                second.writeInbound(frame);
            }
            var forwarded = new java.util.ArrayList<CommandAdmission.Request>();
            var ack = AmqpCommandCodec.encode(new AmqpCommand.BasicAck(1, 5, false));
            for (int i = 0; i < 256; i++) {
                consumer.writeInbound(ack);
                CommandAdmission.Request request = consumer.readInbound();
                assertNotNull(request);
                assertEquals(ack, request.message());
                forwarded.add(request);
            }
            consumer.writeInbound(ack);
            assertNull(consumer.readInbound(), "the 257th control frame exceeds the control headroom and waits");

            for (int i = 0; i < 300; i++) {
                CommandAdmission.Request released = first.readInbound();
                assertNotNull(released);
                released.release().run();
            }
            var data = AmqpCommandCodec.encode(new AmqpCommand.BasicQos(1, 0, 1, false));
            consumer.writeInbound(data);

            assertNull(consumer.readInbound(),
                    "a data frame must not overtake an earlier same-channel control frame held in deferredControl");
            for (CommandAdmission.Request request : forwarded) request.release().run();
        } finally {
            for (var channel : java.util.List.of(first, second, consumer)) {
                CommandAdmission.Request request;
                while ((request = channel.readInbound()) != null) request.release().run();
                channel.finishAndReleaseAll();
            }
        }
    }

    private static int releaseAll(EmbeddedChannel channel) {
        int count = 0;
        CommandAdmission.Request request;
        while ((request = channel.readInbound()) != null) {
            request.release().run();
            count++;
        }
        return count;
    }

    @Test
    void globalLowBroadcastSurvivesTrafficThatReturnsToTheDeadBandBeforeRecheck() throws Exception {
        var admission = new CommandAdmission();
        var properties = new AmqpServerProperties();
        var paused = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var releaser = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var intruder = new EmbeddedChannel(admission.guard(new AmqpConnectionHandler(properties)));
        var frame = new AmqpFrame(AmqpFrameType.BODY, 1, new byte[8]);
        try {
            long minPayload = AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
            int maxMessageFrames = (int) (((16L << 20) + minPayload - 1) / minPayload) + 2;
            int localDataHigh = Math.max(2048, maxMessageFrames + 256);
            for (int i = 0; i < localDataHigh; i++) {
                paused.writeInbound(frame);
                releaser.writeInbound(frame);
            }
            assertTrue(isPaused(paused));
            // Releasing all of the first connection's frames lowers global usage to its
            // low watermark and queues a recheck for both paused guards.
            assertEquals(localDataHigh, releaseAll(paused));
            assertTrue(isPaused(paused), "still paused until its queued recheck runs");

            // Before the queued recheck runs, another connection raises global usage into
            // the (low, high) dead band without reaching the high watermark itself.
            int deadBandFrames = localDataHigh * 3 / 5;
            for (int i = 0; i < deadBandFrames; i++) {
                intruder.writeInbound(frame);
            }
            paused.runPendingTasks();
            assertTrue(isPaused(paused), "a recheck while global usage is above low must keep the guard paused");

            // Falling back to the low watermark must broadcast again even though the first
            // wake already happened.
            assertEquals(deadBandFrames, releaseAll(intruder));
            paused.runPendingTasks();
            assertFalse(isPaused(paused),
                    "the guard must resume when global usage subsequently returns to the low watermark");
        } finally {
            for (var channel : java.util.List.of(paused, releaser, intruder)) {
                CommandAdmission.Request request;
                while ((request = channel.readInbound()) != null) request.release().run();
                channel.finishAndReleaseAll();
            }
        }
    }

    private static boolean isPaused(EmbeddedChannel channel) throws Exception {
        Object guard = channel.pipeline().first();
        var field = guard.getClass().getDeclaredField("paused");
        field.setAccessible(true);
        return field.getBoolean(guard);
    }

    @Test
    void resumeSupersedesQueuedPauseAndCancelsTimeout() throws Exception {
        var properties = new AmqpServerProperties();
        properties.setMaxReadPause(java.time.Duration.ofSeconds(1));
        var handler = new AmqpConnectionHandler(properties);
        var channel = new EmbeddedChannel(handler);
        var context = channel.pipeline().context(handler);
        try {
            Thread other = Thread.startVirtualThread(() -> handler.requestReadPause(context, true));
            other.join();
            handler.requestReadPause(context, false);
            channel.runPendingTasks();
            assertTrue(channel.config().isAutoRead());
            handler.requestReadPause(context, true);
            channel.runPendingTasks();
            assertFalse(channel.config().isAutoRead());
            handler.requestReadPause(context, false);
            channel.runPendingTasks();
            channel.advanceTimeBy(2, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();
            assertTrue(channel.config().isAutoRead() && channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void admissionGuardStartsHandshakeDeadlineWhenHandlerActiveEventIsNotDelivered() {
        var properties = new AmqpServerProperties();
        properties.setHandshakeTimeout(java.time.Duration.ofSeconds(1));
        var handler = new AmqpConnectionHandler(properties);
        var channel = new EmbeddedChannel(new CommandAdmission().guard(handler));
        try {
            assertTrue(channel.isActive());
            channel.advanceTimeBy(1, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();
            assertFalse(channel.isActive(),
                    "an undelivered handler channelActive must not leave an unauthenticated socket open forever");
        } finally {
            channel.finishAndReleaseAll();
        }
    }
}
