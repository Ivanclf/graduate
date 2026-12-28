package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.ChannelClose;
import com.project.mq.protocol.AmqpCommand.ChannelCloseOk;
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
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameEncoder;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpMethod;
import com.project.mq.protocol.AmqpProtocolException;
import com.project.mq.protocol.AmqpProtocolHeader;
import com.project.mq.protocol.FrameProtocolException;
import io.netty.buffer.ByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.DecoderException;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AmqpConnectionHandlerTest {

    private static final byte[] PLAIN_GUEST = new byte[]{
            0x00, 'g', 'u', 'e', 's', 't', 0x00, 'g', 'u', 'e', 's', 't'
    };

    @Test
    void serverHandshakeAndChannelLifecycleFollowTheDocumentedSequence() {
        FakeClock clock = new FakeClock();
        EmbeddedChannel channel = newChannel(defaultProperties(), clock);
        List<AmqpMethod> sent = new ArrayList<>();
        try {
            channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);

            ConnectionStart start = expect(channel, ConnectionStart.class);
            sent.add(start.method());
            assertEquals(AmqpMethod.CONNECTION_START, start.method());
            assertEquals(0, start.channel());
            assertEquals(0, start.versionMajor());
            assertEquals(9, start.versionMinor());
            assertEquals("PLAIN", start.mechanisms());
            assertEquals("en_US", start.locales());
            assertEquals("mq", start.serverProperties().get("product"));
            assertInstanceOf(Map.class, start.serverProperties().get("capabilities"));
            assertNull(channel.readOutbound());

            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                    Map.of("product", "test-standard-client"), "PLAIN", PLAIN_GUEST, "en_US")));
            ConnectionTune tune = expect(channel, ConnectionTune.class);
            sent.add(tune.method());
            assertEquals(2047, tune.channelMax());
            assertEquals(131_072L, tune.frameMax());
            assertEquals(60, tune.heartbeat());
            assertEquals(0, tune.channel());

            channel.writeInbound(AmqpCommandCodec.encode(
                    new ConnectionTuneOk(2047, 131_072L, 60)));
            assertNull(channel.readOutbound(), "connection.tune-ok has no direct reply");

            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
            ConnectionOpenOk openOk = expect(channel, ConnectionOpenOk.class);
            sent.add(openOk.method());
            assertEquals("", openOk.knownHosts());
            assertEquals(0, openOk.channel());

            channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
            ChannelOpenOk firstChannel = expect(channel, ChannelOpenOk.class);
            sent.add(firstChannel.method());
            assertEquals(1, firstChannel.channel());
            assertEquals("", firstChannel.channelId());

            channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(3, "")));
            ChannelOpenOk thirdChannel = expect(channel, ChannelOpenOk.class);
            sent.add(thirdChannel.method());
            assertEquals(3, thirdChannel.channel());
            assertNull(channel.readOutbound());

            channel.writeInbound(AmqpCommandCodec.encode(new ChannelClose(1, 200, "OK", 0, 0)));
            ChannelCloseOk firstClosed = expect(channel, ChannelCloseOk.class);
            sent.add(firstClosed.method());
            assertEquals(1, firstClosed.channel());
            assertNull(channel.readOutbound(), "closing one channel must leave channel 3 untouched");

            channel.writeInbound(AmqpCommandCodec.encode(new ChannelClose(3, 200, "OK", 0, 0)));
            ChannelCloseOk thirdClosed = expect(channel, ChannelCloseOk.class);
            sent.add(thirdClosed.method());
            assertEquals(3, thirdClosed.channel());

            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionClose(200, "OK", 0, 0)));
            ConnectionCloseOk connectionClosed = expect(channel, ConnectionCloseOk.class);
            sent.add(connectionClosed.method());
            assertEquals(0, connectionClosed.channel());
            assertNull(channel.readOutbound());
            channel.runPendingTasks();
            assertFalse(channel.isActive(), "connection.close-ok is flushed before the socket closes");

            assertEquals(List.of(
                    AmqpMethod.CONNECTION_START,
                    AmqpMethod.CONNECTION_TUNE,
                    AmqpMethod.CONNECTION_OPEN_OK,
                    AmqpMethod.CHANNEL_OPEN_OK,
                    AmqpMethod.CHANNEL_OPEN_OK,
                    AmqpMethod.CHANNEL_CLOSE_OK,
                    AmqpMethod.CHANNEL_CLOSE_OK,
                    AmqpMethod.CONNECTION_CLOSE_OK), sent);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void unsupportedProtocolGreetingIsAnsweredWithSupportedHeaderAndClose() {
        byte[] wrong = {'A', 'M', 'Q', 'P', 0x00, 0x00, 0x09, 0x02};
        EmbeddedChannel channel = newChannel(defaultProperties(), new FakeClock());
        try {
            channel.writeInbound(new AmqpProtocolHeader(wrong));
            channel.runPendingTasks();

            ByteBuf reply = channel.readOutbound();
            assertNotNull(reply);
            try {
                byte[] actual = new byte[reply.readableBytes()];
                reply.readBytes(actual);
                assertArrayEquals(AmqpProtocolHeader.AMQP_0_9_1.wireBytes(), actual);
            } finally {
                reply.release();
            }
            assertFalse(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void authenticationFailuresReturnAccessRefused403ForStartOk() {
        List<ConnectionStartOk> badCredentials = List.of(
                new ConnectionStartOk(Map.of(), "AMQPLAIN", PLAIN_GUEST, "en_US"),
                new ConnectionStartOk(Map.of(), "PLAIN", plain("guest", "wrong"), "en_US"),
                new ConnectionStartOk(Map.of(), "PLAIN", plain("nobody", "guest"), "en_US"),
                new ConnectionStartOk(Map.of(), "PLAIN", new byte[]{0x00, 'g'}, "en_US")
        );

        for (ConnectionStartOk startOk : badCredentials) {
            EmbeddedChannel channel = newChannel(defaultProperties(), new FakeClock());
            try {
                channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
                expect(channel, ConnectionStart.class);
                channel.writeInbound(AmqpCommandCodec.encode(startOk));

                assertCloseThenAcceptCloseOk(channel, 403, "ACCESS-REFUSED",
                        AmqpMethod.CONNECTION_START_OK.classId(),
                        AmqpMethod.CONNECTION_START_OK.methodId());
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    @Test
    void unexpectedMethodOrderIsACommandInvalidConnectionError() {
        EmbeddedChannel channel = newChannel(defaultProperties(), new FakeClock());
        try {
            channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
            expect(channel, ConnectionStart.class);

            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
            assertCloseThenAcceptCloseOk(channel, 503, "COMMAND-INVALID",
                    AmqpMethod.CONNECTION_OPEN.classId(), AmqpMethod.CONNECTION_OPEN.methodId());
        } finally {
            channel.finishAndReleaseAll();
        }

        EmbeddedChannel beforeOpen = completeHandshakeUntilOpenMayArrive(defaultProperties());
        try {
            beforeOpen.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
            assertCloseThenAcceptCloseOk(beforeOpen, 503, "COMMAND-INVALID",
                    AmqpMethod.CHANNEL_OPEN.classId(), AmqpMethod.CHANNEL_OPEN.methodId());
        } finally {
            beforeOpen.finishAndReleaseAll();
        }
    }

    @Test
    void unknownMethodIsRejectedWithNotImplemented540() {
        EmbeddedChannel channel = newChannel(defaultProperties(), new FakeClock());
        try {
            channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
            expect(channel, ConnectionStart.class);
            channel.writeInbound(new AmqpFrame(AmqpFrameType.METHOD, 0,
                    new byte[]{0x00, 0x63, 0x00, 0x01}));

            assertCloseThenAcceptCloseOk(channel, 540, "NOT-IMPLEMENTED", 0x63, 0x01);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void contentFrameOutsidePublishIsAnUnexpectedFrame505() {
        EmbeddedChannel channel = newChannel(defaultProperties(), new FakeClock());
        try {
            channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
            expect(channel, ConnectionStart.class);
            channel.writeInbound(new AmqpFrame(AmqpFrameType.HEADER, 0, new byte[0]));

            ConnectionClose close = assertCloseThenAcceptCloseOk(channel, 505, "UNEXPECTED-FRAME", 0, 0);
            assertEquals(0, close.channel());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void deeplyNestedClientPropertiesAreARejectedSyntaxError502NotInternalError() {
        EmbeddedChannel channel = newChannel(defaultProperties(), new FakeClock());
        try {
            channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
            expect(channel, ConnectionStart.class);

            channel.writeInbound(new AmqpFrame(AmqpFrameType.METHOD, 0, startOkWithNestedProperties(33)));

            ConnectionClose close = assertCloseThenAcceptCloseOk(channel, 502, "SYNTAX-ERROR",
                    AmqpMethod.CONNECTION_START_OK.classId(), AmqpMethod.CONNECTION_START_OK.methodId());
            assertTrue(close.replyText().contains("nesting"), close.replyText());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void frameDecoderFailureIsReturnedOnTheWireAsFrameError501AndCloses() {
        EmbeddedChannel channel = newChannel(defaultProperties(), new FakeClock());
        try {
            channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
            expect(channel, ConnectionStart.class);

            channel.pipeline().fireExceptionCaught(
                    new DecoderException(FrameProtocolException.frameError("bad frame-end octet")));
            channel.runPendingTasks();

            Object outbound = channel.readOutbound();
            assertNotNull(outbound, "the frame error must produce a connection.close 501 response frame");
            assertInstanceOf(AmqpFrame.class, outbound);
            ConnectionClose close = (ConnectionClose) AmqpCommandCodec.decode((AmqpFrame) outbound);
            assertEquals(0, close.channel());
            assertEquals(AmqpConstants.REPLY_FRAME_ERROR, close.replyCode());
            assertTrue(close.replyText().contains("bad frame-end octet"), close.replyText());
            assertEquals(0, close.classId());
            assertEquals(0, close.methodId());
            assertFalse(channel.isActive());
            assertNull(channel.readOutbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void tuneOkCannotRaiseChannelOrFrameLimitsAndBelowMinimumIsRejected() {
        for (ConnectionTuneOk bad : List.of(
                new ConnectionTuneOk(2048, 131_072L, 60),
                new ConnectionTuneOk(2047, 131_073L, 60),
                new ConnectionTuneOk(2047, 8_191L, 60))) {
            EmbeddedChannel channel = completeHandshakeUntilOpenMayArrive(defaultProperties());
            try {
                channel.writeInbound(AmqpCommandCodec.encode(bad));
                assertCloseThenAcceptCloseOk(channel, 503, "COMMAND-INVALID",
                        AmqpMethod.CONNECTION_TUNE_OK.classId(),
                        AmqpMethod.CONNECTION_TUNE_OK.methodId());
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    @Test
    void tuneOkZeroDefersToTheServerProposalInsteadOfBeingRejected() {
        for (ConnectionTuneOk zero : List.of(
                new ConnectionTuneOk(0, 131_072L, 60),
                new ConnectionTuneOk(2047, 0L, 60),
                new ConnectionTuneOk(0, 0L, 60))) {
            AmqpServerProperties properties = defaultProperties();
            EmbeddedChannel channel = completeHandshakeUntilOpenMayArrive(properties);
            try {
                AmqpFrameEncoder encoder = new AmqpFrameEncoder(AmqpConstants.FRAME_MIN_SIZE);
                channel.pipeline().addFirst(encoder);
                channel.writeInbound(AmqpCommandCodec.encode(zero));
                assertEquals(properties.getFrameMax(), encoder.maxFrameSize(),
                        "frame-max=0 must use the server proposal: " + zero);
                channel.pipeline().remove(encoder);

                channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
                expect(channel, ConnectionOpenOk.class);
                channel.writeInbound(AmqpCommandCodec.encode(
                        new ChannelOpen(properties.getChannelMax(), "")));
                assertEquals(properties.getChannelMax(),
                        expect(channel, ChannelOpenOk.class).channel(),
                        "channel-max=0 must use the server proposal: " + zero);
                assertTrue(channel.isActive());
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    @Test
    void heartbeatZeroVetoesTheServerProposalAndDisablesHeartbeatTimers() {
        AmqpServerProperties properties = defaultProperties();
        FakeClock clock = new FakeClock();
        EmbeddedChannel channel = completeHandshakeUntilOpenMayArrive(properties, clock);
        try {
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(2047, 131_072L, 0)));
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
            expect(channel, ConnectionOpenOk.class);
            drain(channel);

            advance(channel, clock, 121);

            assertTrue(channel.isActive(), "client heartbeat=0 must disable both sending and expiry");
            assertNull(channel.readOutbound(), "heartbeat=0 must not send after any idle period");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void clientMayChooseAnyHeartbeatFinalValueIncludingAboveTheServerProposal() {
        for (int chosen : new int[]{61, 120}) {
            AmqpServerProperties properties = defaultProperties();
            FakeClock clock = new FakeClock();
            EmbeddedChannel channel = completeHandshakeUntilOpenMayArrive(properties, clock);
            try {
                channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(2047, 131_072L, chosen)));
                channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
                expect(channel, ConnectionOpenOk.class);
                drain(channel);

                advance(channel, clock, 30);
                assertNull(channel.readOutbound(),
                        "the negotiated value must be used instead of the server's 60 second proposal");

                advance(channel, clock, 31);
                assertEquals(AmqpFrame.heartbeat(), channel.readOutbound(), "chosen heartbeat=" + chosen);
                assertTrue(channel.isActive(), "chosen heartbeat=" + chosen);
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    @Test
    void negotiatedFrameMaxIsEnforcedBelowTheDecodersInitialLimit() {
        EmbeddedChannel channel = completeHandshakeUntilOpenMayArrive(defaultProperties());
        try {
            channel.writeInbound(AmqpCommandCodec.encode(
                    new ConnectionTuneOk(2047, AmqpConstants.FRAME_MIN_SIZE, 60)));
            // total on-wire size = 8-byte overhead + 8185-byte payload = 8193 > negotiated 8192
            channel.writeInbound(new AmqpFrame(
                    AmqpFrameType.METHOD, 0, new byte[AmqpConstants.FRAME_MIN_SIZE - 7]));
            channel.runPendingTasks();

            AmqpFrame frame = assertInstanceOf(AmqpFrame.class, channel.readOutbound());
            ConnectionClose close = (ConnectionClose) AmqpCommandCodec.decode(frame);
            assertEquals(501, close.replyCode());
            assertTrue(close.replyText().contains("negotiated frame-max 8192"), close.replyText());
            assertFalse(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void negotiatedChannelMaxRejectsOpeningAHigherChannelNumber() {
        EmbeddedChannel channel = completeHandshakeUntilOpenMayArrive(defaultProperties());
        try {
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(1, 131_072L, 60)));
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
            expect(channel, ConnectionOpenOk.class);
            channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(1, "")));
            expect(channel, ChannelOpenOk.class);

            channel.writeInbound(AmqpCommandCodec.encode(new ChannelOpen(2, "")));
            assertCloseThenAcceptCloseOk(channel, 504, "CHANNEL-ERROR",
                    AmqpMethod.CHANNEL_OPEN.classId(), AmqpMethod.CHANNEL_OPEN.methodId());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void wrongVirtualHostIsNotAllowed530() {
        EmbeddedChannel channel = completeHandshakeUntilOpenMayArrive(defaultProperties());
        try {
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(2047, 131_072L, 60)));
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/other", "", false)));

            assertCloseThenAcceptCloseOk(channel, 530, "NOT-ALLOWED",
                    AmqpMethod.CONNECTION_OPEN.classId(), AmqpMethod.CONNECTION_OPEN.methodId());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void serverSendsHalfPeriodHeartbeatsAndSurvivesActivityInBothDirections() {
        AmqpServerProperties properties = defaultProperties();
        properties.setHeartbeat(4);
        FakeClock clock = new FakeClock();
        EmbeddedChannel channel = channelThroughOpen(properties, clock, 4);
        try {
            drain(channel);
            advance(channel, clock, 1);
            assertNull(channel.readOutbound(), "no heartbeat before half of the negotiated period");
            assertTrue(channel.isActive());

            advance(channel, clock, 1);
            AmqpFrame heartbeat = assertInstanceOf(AmqpFrame.class, channel.readOutbound());
            assertEquals(AmqpFrame.heartbeat(), heartbeat);
            assertNull(channel.readOutbound());

            channel.writeInbound(AmqpFrame.heartbeat());
            advance(channel, clock, 1); // t=3s: last outbound was at t=2s, so no next outbound yet
            assertNull(channel.readOutbound());
            advance(channel, clock, 1); // t=4s: another server heartbeat is due
            assertEquals(AmqpFrame.heartbeat(), assertInstanceOf(AmqpFrame.class, channel.readOutbound()));

            // Inbound activity at t=2s moved liveness expiry to t=10s, not the original t=8s.
            for (int second = 5; second <= 9; second++) {
                advance(channel, clock, 1);
                drain(channel);
                assertTrue(channel.isActive(), "connection was closed too early at t=" + second + "s");
            }
            advance(channel, clock, 1); // t=10s, no inbound for 8s
            channel.runPendingTasks();
            assertFalse(channel.isActive(), "two heartbeat periods without inbound traffic expire the connection");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void heartbeatSchedulingKeepsHalfPeriodCadenceWhenOpenOkLandsJustAfterTune() {
        AmqpServerProperties properties = defaultProperties();
        properties.setHeartbeat(2);
        FakeClock clock = new FakeClock();
        EmbeddedChannel channel = newChannel(properties, clock);
        try {
            channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
            expect(channel, ConnectionStart.class);
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                    Map.of(), "PLAIN", PLAIN_GUEST, "en_US")));
            expect(channel, ConnectionTune.class);
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(2047, 131_072L, 2)));

            // A real peer sends open a few milliseconds after tune-ok. The first deadline was
            // fixed when tune-ok arrived, so a periodic check aligned only to that instant can
            // miss the half-period threshold and slip a whole period.
            clock.advance(6, TimeUnit.MILLISECONDS);
            channel.advanceTimeBy(6, TimeUnit.MILLISECONDS);
            channel.runPendingTasks();
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
            expect(channel, ConnectionOpenOk.class);

            advanceMillis(channel, clock, 494);
            assertNull(channel.readOutbound(), "500 ms after tune-ok is not yet half a period");
            advanceMillis(channel, clock, 500);
            assertNull(channel.readOutbound(), "exactly 1 s after tune-ok is still 6 ms short");
            advanceMillis(channel, clock, 6);
            assertEquals(AmqpFrame.heartbeat(),
                    assertInstanceOf(AmqpFrame.class, channel.readOutbound()),
                    "heartbeat must be due at open-ok + heartbeat/2, not a later polling tick");
            assertTrue(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void heartbeatZeroDisablesBothSendingAndIdleExpiry() {
        AmqpServerProperties properties = defaultProperties();
        properties.setHeartbeat(0);
        FakeClock clock = new FakeClock();
        EmbeddedChannel channel = channelThroughOpen(properties, clock, 0);
        try {
            drain(channel);
            for (int i = 0; i < 20; i++) {
                advance(channel, clock, 1);
                assertNull(channel.readOutbound());
            }
            assertTrue(channel.isActive());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void handshakeDeadlineClosesAnIdleConnectionWithoutSendingConnectionClose() {
        AmqpServerProperties properties = defaultProperties();
        properties.setHandshakeTimeout(Duration.ofSeconds(3));
        FakeClock clock = new FakeClock();
        EmbeddedChannel channel = newChannel(properties, clock);
        try {
            advanceMillis(channel, clock, 2_999);
            assertTrue(channel.isActive(), "the connection must stay open until the configured deadline");
            assertNull(channel.readOutbound());

            advanceMillis(channel, clock, 1);

            assertFalse(channel.isActive(), "an idle unauthenticated connection must be closed at the deadline");
            assertNull(channel.readOutbound(), "a handshake timeout closes the socket without a close handshake");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void handshakeDeadlineAlsoCoversAwaitOpenDespiteInboundHeartbeatActivity() {
        AmqpServerProperties properties = defaultProperties();
        properties.setHeartbeat(2);
        properties.setHandshakeTimeout(Duration.ofSeconds(3));
        FakeClock clock = new FakeClock();
        EmbeddedChannel channel = completeHandshakeUntilOpenMayArrive(properties, clock);
        try {
            channel.writeInbound(AmqpCommandCodec.encode(new ConnectionTuneOk(2047, 131_072L, 2)));

            for (int second = 1; second <= 2; second++) {
                advance(channel, clock, 1);
                assertTrue(channel.isActive(), "handshake must still be pending at t=" + second + "s");
                channel.writeInbound(AmqpFrame.heartbeat());
                drain(channel);
            }
            advance(channel, clock, 1);

            assertFalse(channel.isActive(),
                    "heartbeats cannot extend the handshake deadline while connection.open is missing");
            assertNull(channel.readOutbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void handshakeTimeoutIsCancelledAfterConnectionOpen() {
        AmqpServerProperties properties = defaultProperties();
        properties.setHandshakeTimeout(Duration.ofSeconds(1));
        FakeClock clock = new FakeClock();
        EmbeddedChannel channel = channelThroughOpen(properties, clock, 60);
        try {
            drain(channel);
            advance(channel, clock, 2);

            assertTrue(channel.isActive(), "the handshake deadline must not apply after OPEN");
            assertNull(channel.readOutbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static EmbeddedChannel newChannel(AmqpServerProperties properties, FakeClock clock) {
        return new EmbeddedChannel(new AmqpConnectionHandler(properties, clock));
    }

    private static AmqpServerProperties defaultProperties() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHost("127.0.0.1");
        properties.setPort(0);
        properties.setChannelMax(2047);
        properties.setFrameMax(131_072);
        properties.setHeartbeat(60);
        properties.setUsername("guest");
        properties.setPassword("guest");
        properties.setVirtualHost("/");
        return properties;
    }

    /**
     * Sends protocol header, valid start-ok and reads the tune reply, but does not send tune-ok.
     */
    private static EmbeddedChannel completeHandshakeUntilOpenMayArrive(AmqpServerProperties properties) {
        return completeHandshakeUntilOpenMayArrive(properties, new FakeClock());
    }

    private static EmbeddedChannel completeHandshakeUntilOpenMayArrive(AmqpServerProperties properties,
                                                                         FakeClock clock) {
        EmbeddedChannel channel = newChannel(properties, clock);
        channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
        expect(channel, ConnectionStart.class);
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                Map.of(), "PLAIN", PLAIN_GUEST, "en_US")));
        expect(channel, ConnectionTune.class);
        return channel;
    }

    private static EmbeddedChannel channelThroughOpen(AmqpServerProperties properties,
                                                      FakeClock clock, int heartbeat) {
        EmbeddedChannel channel = newChannel(properties, clock);
        channel.writeInbound(AmqpProtocolHeader.AMQP_0_9_1);
        expect(channel, ConnectionStart.class);
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionStartOk(
                Map.of(), "PLAIN", PLAIN_GUEST, "en_US")));
        expect(channel, ConnectionTune.class);
        channel.writeInbound(AmqpCommandCodec.encode(
                new ConnectionTuneOk(properties.getChannelMax(), properties.getFrameMax(), heartbeat)));
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionOpen("/", "", false)));
        expect(channel, ConnectionOpenOk.class);
        return channel;
    }

    private static void advance(EmbeddedChannel channel, FakeClock clock, long seconds) {
        clock.advance(seconds, TimeUnit.SECONDS);
        channel.advanceTimeBy(seconds, TimeUnit.SECONDS);
        channel.runPendingTasks();
    }

    private static void advanceMillis(EmbeddedChannel channel, FakeClock clock, long milliseconds) {
        clock.advance(milliseconds, TimeUnit.MILLISECONDS);
        channel.advanceTimeBy(milliseconds, TimeUnit.MILLISECONDS);
        channel.runPendingTasks();
    }

    private static void drain(EmbeddedChannel channel) {
        Object outbound;
        while ((outbound = channel.readOutbound()) != null) {
            if (outbound instanceof ByteBuf buffer) {
                buffer.release();
            }
        }
    }

    private static ConnectionClose assertCloseThenAcceptCloseOk(EmbeddedChannel channel,
                                                                int replyCode,
                                                                String replyName,
                                                                int offendingClassId,
                                                                int offendingMethodId) {
        ConnectionClose close = expect(channel, ConnectionClose.class);
        assertEquals(0, close.channel());
        assertEquals(replyCode, close.replyCode());
        assertTrue(close.replyText().startsWith(replyName + " - "), close.replyText());
        assertEquals(offendingClassId, close.classId());
        assertEquals(offendingMethodId, close.methodId());
        channel.writeInbound(AmqpCommandCodec.encode(new ConnectionCloseOk()));
        channel.runPendingTasks();
        assertFalse(channel.isActive(), "the server must close after close-ok");
        return close;
    }

    private static <T extends AmqpCommand> T expect(EmbeddedChannel channel, Class<T> expected) {
        Object outbound = channel.readOutbound();
        assertNotNull(outbound, "expected outbound " + expected.getSimpleName() + " but none was written");
        AmqpFrame frame = assertInstanceOf(AmqpFrame.class, outbound);
        AmqpCommand decoded = AmqpCommandCodec.decode(frame);
        return expected.cast(decoded);
    }

    private static byte[] plain(String username, String password) {
        return ("\u0000" + username + "\u0000" + password).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] startOkWithNestedProperties(int depth) {
        byte[] table = {0, 0, 0, 0};
        for (int level = 0; level < depth; level++) {
            ByteArrayOutputStream parent = new ByteArrayOutputStream();
            writeUnsignedInt(parent, table.length + 3);
            parent.write(1);
            parent.write('a');
            parent.write('F');
            parent.write(table, 0, table.length);
            table = parent.toByteArray();
        }
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        payload.write(0);
        payload.write(10);
        payload.write(0);
        payload.write(11);
        payload.write(table, 0, table.length);
        byte[] tail = {5, 'P', 'L', 'A', 'I', 'N',
                0, 0, 0, 12, 0, 'g', 'u', 'e', 's', 't', 0, 'g', 'u', 'e', 's', 't',
                5, 'e', 'n', '_', 'U', 'S'};
        payload.write(tail, 0, tail.length);
        return payload.toByteArray();
    }

    private static void writeUnsignedInt(ByteArrayOutputStream out, int value) {
        out.write((value >>> 24) & 0xFF);
        out.write((value >>> 16) & 0xFF);
        out.write((value >>> 8) & 0xFF);
        out.write(value & 0xFF);
    }

    private static final class FakeClock implements LongSupplier {
        private final AtomicLong nanos = new AtomicLong();

        @Override
        public long getAsLong() {
            return nanos.get();
        }

        void advance(long amount, TimeUnit unit) {
            nanos.addAndGet(unit.toNanos(amount));
        }
    }
}
