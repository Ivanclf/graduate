package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommand.BasicPublish;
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
import com.project.mq.protocol.AmqpCommand.QueueDeclare;
import com.project.mq.protocol.AmqpCommand.QueueDeclareOk;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameEncoder;
import com.project.mq.protocol.AmqpMethod;
import com.project.mq.protocol.AmqpProtocolHeader;
import com.project.mq.storage.LogConfig;
import com.project.mq.storage.LogStore;
import com.project.mq.storage.QueueLog;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises the real Netty bind, pipeline and TCP byte stream without depending on any client
 * library. The Spring AMQP interoperability acceptance lives in the separate {@code client}
 * module.
 */
class AmqpServerIntegrationTest {

    private static final byte[] PLAIN_GUEST = new byte[]{
            0x00, 'g', 'u', 'e', 's', 't', 0x00, 'g', 'u', 'e', 's', 't'
    };

    private AmqpServer server;
    private int port;

    @TempDir
    Path tempDir;

    @BeforeEach
    void startServer() {
        AmqpServerProperties properties = new AmqpServerProperties();
        properties.setHost("127.0.0.1");
        properties.setPort(0);
        properties.setChannelMax(2047);
        properties.setFrameMax(131_072);
        properties.setHeartbeat(1);
        properties.setUsername("guest");
        properties.setPassword("guest");
        properties.setVirtualHost("/");
        server = new AmqpServer(properties);
        server.start();
        port = server.boundPort();
        assertTrue(port > 0);
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop();
        }
    }

    @Test
    void realServerUsesNativeEpollWhenLinuxProvidesItOtherwiseNio() {
        String expected = Epoll.isAvailable() ? "EpollServerSocketChannel" : "NioServerSocketChannel";
        assertTrue(server.transportName().endsWith(expected),
                () -> "expected " + expected + " but got " + server.transportName());
        assertTrue(server.isRunning());
    }

    @Test
    void unsupportedProtocolGreetingReceivesTheSupportedHeaderThenEof() throws Exception {
        byte[] wrong = {'A', 'M', 'Q', 'P', 0x00, 0x00, 0x09, 0x02};
        try (Socket socket = connect()) {
            socket.getOutputStream().write(wrong);
            socket.getOutputStream().flush();

            byte[] reply = socket.getInputStream().readNBytes(8);
            assertTrue(java.util.Arrays.equals(AmqpProtocolHeader.AMQP_0_9_1.wireBytes(), reply),
                    "server must advertise exactly AMQP\\0\\0\\x09\\x01");
            assertEquals(-1, socket.getInputStream().read(), "server closes after advertising its version");
        }
    }

    @Test
    void rawTcpClientCompletesHandshakeChannelsHeartbeatAndGracefulClose() throws Exception {
        try (Socket socket = connect()) {
            OutputStream out = socket.getOutputStream();
            InputStream in = socket.getInputStream();

            byte[] header = AmqpProtocolHeader.AMQP_0_9_1.wireBytes();
            out.write(header, 0, 3);
            out.flush();
            assertThrows(SocketTimeoutException.class, () -> readWireFrame(in, 250),
                    "partial protocol header must not produce a response");
            out.write(header, 3, 5);
            out.flush();

            ConnectionStart start = (ConnectionStart) decode(readWireFrame(in, 2_000));
            assertEquals(AmqpMethod.CONNECTION_START, start.method());
            assertInstanceOf(Map.class, start.serverProperties().get("capabilities"));

            send(out, new ConnectionStartOk(
                    Map.of("product", "raw-wire-test"), "PLAIN", PLAIN_GUEST, "en_US"));
            ConnectionTune tune = (ConnectionTune) decode(readWireFrame(in, 2_000));
            assertEquals(1, tune.heartbeat());

            send(out, new ConnectionTuneOk(tune.channelMax(), tune.frameMax(), tune.heartbeat()));
            send(out, new ConnectionOpen("/", "", false));
            assertEquals(new ConnectionOpenOk(""), decode(readWireFrame(in, 2_000)));

            send(out, new ChannelOpen(1, ""));
            assertEquals(new ChannelOpenOk(1, ""), decode(readWireFrame(in, 2_000)));

            long heartbeatDeadline = System.nanoTime() + 2_000_000_000L;
            WireFrame wire;
            do {
                wire = readWireFrame(in, 2_000);
            } while (wire.type() != AmqpConstants.FRAME_HEARTBEAT && System.nanoTime() < heartbeatDeadline);
            assertEquals(AmqpConstants.FRAME_HEARTBEAT, wire.type());
            assertEquals(0, wire.channel());
            assertEquals(0, wire.payload().length);
            assertEquals(AmqpConstants.FRAME_END, wire.end());
            System.out.println("INTEGRATION server_heartbeat_received=true negotiated_heartbeat_s="
                    + tune.heartbeat());

            out.write(wire(AmqpFrame.heartbeat()));
            out.flush();
            send(out, new ChannelClose(1, 200, "OK", 0, 0));
            assertEquals(new ChannelCloseOk(1), decode(readWireFrame(in, 2_000)));

            send(out, new ConnectionClose(200, "OK", 0, 0));
            assertEquals(new ConnectionCloseOk(), decode(readWireFrame(in, 2_000)));
            assertEquals(-1, in.read(), "graceful close-ok is followed by EOF");
        }
    }

    @Test
    void malformedFrameOnRealSocketGetsConnectionClose501ThenEof() throws Exception {
        try (Socket socket = connect()) {
            OutputStream out = socket.getOutputStream();
            InputStream in = socket.getInputStream();
            out.write(AmqpProtocolHeader.AMQP_0_9_1.wireBytes());
            out.flush();
            assertEquals(ConnectionStart.class, decode(readWireFrame(in, 2_000)).getClass());

            // Unknown frame type 0x09: T01 decoder must reject as soon as its 7-byte header exists.
            out.write(new byte[]{0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00});
            out.flush();

            ConnectionClose close = (ConnectionClose) decode(readWireFrame(in, 2_000));
            assertEquals(0, close.channel());
            assertEquals(AmqpConstants.REPLY_FRAME_ERROR, close.replyCode());
            assertTrue(close.replyText().contains("Unknown frame type 9"), close.replyText());
            assertEquals(0, close.classId());
            assertEquals(0, close.methodId());
            assertEquals(-1, in.read());
        }
    }

    @Test
    void maximumConnectionCountRejectsExcessAndReleasesCapacityOnDisconnect() throws Exception {
        AmqpServerProperties limitedProperties = new AmqpServerProperties();
        limitedProperties.setPort(0);
        limitedProperties.setMaxConnections(1);
        AmqpServer limited = new AmqpServer(limitedProperties);
        limited.start();
        int limitedPort = limited.boundPort();
        Socket first = null;
        try {
            first = new Socket("127.0.0.1", limitedPort);
            first.setSoTimeout(2_000);
            awaitCondition(() -> limited.activeConnections() == 1,
                    "first connection was not admitted");

            try (Socket rejected = new Socket("127.0.0.1", limitedPort)) {
                rejected.setSoTimeout(2_000);
                int response;
                try {
                    response = rejected.getInputStream().read();
                } catch (SocketException expectedReset) {
                    response = -1;
                }
                assertEquals(-1, response,
                        "a connection over the hard limit must be closed without an AMQP response");
            }
            awaitCondition(() -> limited.activeConnections() == 1,
                    "rejected connection must not consume capacity");

            first.getOutputStream().write(AmqpProtocolHeader.AMQP_0_9_1.wireBytes());
            first.getOutputStream().flush();
            assertEquals(ConnectionStart.class, decode(readWireFrame(first.getInputStream(), 2_000)).getClass(),
                    "the admitted connection must remain usable while another is rejected");
            assertEquals(1, limited.activeConnections());

            first.close();
            awaitCondition(() -> limited.activeConnections() == 0,
                    "closing the admitted connection must release its capacity slot");

            try (Socket replacement = new Socket("127.0.0.1", limitedPort)) {
                replacement.setSoTimeout(2_000);
                replacement.getOutputStream().write(AmqpProtocolHeader.AMQP_0_9_1.wireBytes());
                replacement.getOutputStream().flush();
                assertEquals(ConnectionStart.class,
                        decode(readWireFrame(replacement.getInputStream(), 2_000)).getClass(),
                        "a new connection must be admitted after the previous slot was released");
            }
        } finally {
            if (first != null) {
                first.close();
            }
            limited.stop();
            assertEquals(0, limited.activeConnections(),
                    "all accepted connections must be accounted for after stop");
        }
    }

    @Test
    void realSocketPersistentPublishSurvivesServerStopAndCanBeReadByAFreshLogAfterRestart() throws Exception {
        Path storage = tempDir.resolve("t05-durable-log");
        AmqpServerProperties durableProperties = new AmqpServerProperties();
        durableProperties.setHost("127.0.0.1");
        durableProperties.setPort(0);
        durableProperties.setChannelMax(2047);
        durableProperties.setFrameMax(AmqpConstants.DEFAULT_FRAME_MAX);
        durableProperties.setHeartbeat(0);
        durableProperties.setStorageDirectory(storage);
        byte[] header = persistentHeader(73);
        byte[] body = new byte[73];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) (i * 61 + 11);
        }
        byte[] firstChunk = java.util.Arrays.copyOfRange(body, 0, 19);
        byte[] secondChunk = java.util.Arrays.copyOfRange(body, 19, body.length);

        AmqpServer durableServer = new AmqpServer(durableProperties);
        durableServer.start();
        try (Socket socket = new Socket("127.0.0.1", durableServer.boundPort())) {
            socket.setSoTimeout(2_000);
            socket.setTcpNoDelay(true);
            OutputStream out = socket.getOutputStream();
            InputStream in = socket.getInputStream();
            out.write(AmqpProtocolHeader.AMQP_0_9_1.wireBytes());
            out.flush();
            assertInstanceOf(ConnectionStart.class, decode(readWireFrame(in, 2_000)));
            send(out, new ConnectionStartOk(Map.of("product", "t05-raw-wire-test"), "PLAIN",
                    PLAIN_GUEST, "en_US"));
            ConnectionTune tune = assertInstanceOf(ConnectionTune.class, decode(readWireFrame(in, 2_000)));
            send(out, new ConnectionTuneOk(tune.channelMax(), tune.frameMax(), tune.heartbeat()));
            send(out, new ConnectionOpen("/", "", false));
            assertEquals(new ConnectionOpenOk(""), decode(readWireFrame(in, 2_000)));
            send(out, new ChannelOpen(1, ""));
            assertEquals(new ChannelOpenOk(1, ""), decode(readWireFrame(in, 2_000)));
            send(out, new QueueDeclare(1, 0, "t05.orders", false, true, false, false, false, Map.of()));
            assertEquals("t05.orders", assertInstanceOf(QueueDeclareOk.class,
                    decode(readWireFrame(in, 2_000))).queue());
            send(out, new BasicPublish(1, 0, "", "t05.orders", false, false));
            out.write(wire(new AmqpFrame(com.project.mq.protocol.AmqpFrameType.HEADER, 1, header)));
            out.write(wire(new AmqpFrame(com.project.mq.protocol.AmqpFrameType.BODY, 1, firstChunk)));
            out.write(wire(new AmqpFrame(com.project.mq.protocol.AmqpFrameType.BODY, 1, secondChunk)));
            out.flush();
            send(out, new ChannelClose(1, 200, "OK", 0, 0));
            assertEquals(new ChannelCloseOk(1), decode(readWireFrame(in, 2_000)));
            send(out, new ConnectionClose(200, "OK", 0, 0));
            assertEquals(new ConnectionCloseOk(), decode(readWireFrame(in, 2_000)));
        } finally {
            durableServer.stop();
        }

        try (LogStore reopened = new LogStore(storage, LogConfig.defaults())) {
            QueueLog log = reopened.openQueue("t05.orders");
            assertEquals(1, log.nextSequence());
            assertEquals(1, log.recoveryReport().messages());
            assertEquals(0, log.recoveryReport().discardedTailBytes());
            var stored = log.read(0).orElseThrow();
            assertArrayEquals(header, stored.content().headerPayload());
            assertArrayEquals(firstChunk, stored.content().bodyFrames().get(0).payload());
            assertArrayEquals(secondChunk, stored.content().bodyFrames().get(1).payload());
            assertArrayEquals(body, stored.content().body());
            assertEquals(3, stored.content().frames().size(), "HEADER plus the original two BODY chunks");
        }

        AmqpServer restarted = new AmqpServer(durableProperties);
        restarted.start();
        restarted.stop();
        try (LogStore reopenedAgain = new LogStore(storage, LogConfig.defaults())) {
            QueueLog log = reopenedAgain.openQueue("t05.orders");
            assertEquals(1, log.recoveryReport().messages());
            assertEquals(73, log.read(0).orElseThrow().content().body().length);
        }
        System.out.println("T05 ACCEPTANCE socket_publish=1 restart_read=1 body_bytes=73 frames=3");
    }

    private static byte[] persistentHeader(int bodySize) {
        return ByteBuffer.allocate(15)
                .putShort((short) 60)
                .putShort((short) 0)
                .putLong(bodySize)
                .putShort((short) 0x1000)
                .put((byte) 2)
                .array();
    }

    private Socket connect() throws IOException {
        Socket socket = new Socket("127.0.0.1", port);
        socket.setSoTimeout(2_000);
        socket.setTcpNoDelay(true);
        return socket;
    }

    private static void awaitCondition(BooleanSupplier condition, String message) throws InterruptedException {
        long deadline = System.nanoTime() + 3_000_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError(message);
            }
            Thread.sleep(10);
        }
    }

    private static void send(OutputStream out, AmqpCommand command) throws IOException {
        out.write(wire(AmqpCommandCodec.encode(command)));
        out.flush();
    }

    private static AmqpCommand decode(WireFrame frame) {
        assertEquals(AmqpConstants.FRAME_METHOD, frame.type());
        assertEquals(AmqpConstants.FRAME_END, frame.end());
        return AmqpCommandCodec.decode(
                new AmqpFrame(com.project.mq.protocol.AmqpFrameType.METHOD, frame.channel(), frame.payload()));
    }

    private static byte[] wire(AmqpFrame frame) {
        EmbeddedChannel encoder = new EmbeddedChannel(new AmqpFrameEncoder());
        try {
            encoder.writeOutbound(frame);
            io.netty.buffer.ByteBuf encoded = encoder.readOutbound();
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

    private static WireFrame readWireFrame(InputStream in, int timeoutMillis) throws IOException {
        // The socket itself has a 2 s SO_TIMEOUT; the shorter deadline is checked between reads.
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        byte[] header = new byte[7];
        int read = 0;
        while (read < 7) {
            if (System.nanoTime() > deadline) {
                throw new SocketTimeoutException("timed out waiting for AMQP frame header");
            }
            int next = in.read();
            if (next < 0) {
                throw new IOException("unexpected EOF after " + read + " header bytes");
            }
            header[read++] = (byte) next;
        }
        ByteBuffer fields = ByteBuffer.wrap(header);
        int type = fields.get() & 0xFF;
        int channel = fields.getShort() & 0xFFFF;
        long size = Integer.toUnsignedLong(fields.getInt());
        assertTrue(size <= AmqpConstants.DEFAULT_FRAME_MAX - 8, "test frame size out of range");
        byte[] payload = new byte[(int) size];
        read = 0;
        while (read < payload.length) {
            if (System.nanoTime() > deadline) {
                throw new SocketTimeoutException("timed out waiting for AMQP frame payload");
            }
            int got = in.read(payload, read, payload.length - read);
            if (got < 0) {
                throw new IOException("unexpected EOF in AMQP payload");
            }
            read += got;
        }
        if (System.nanoTime() > deadline) {
            throw new SocketTimeoutException("timed out waiting for AMQP frame-end");
        }
        return new WireFrame(type, channel, payload, in.read());
    }

    private record WireFrame(int type, int channel, byte[] payload, int end) {
    }
}
