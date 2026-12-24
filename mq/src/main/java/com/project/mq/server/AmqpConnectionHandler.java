package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpChannelException;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpContentHeader;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameDecoder;
import com.project.mq.protocol.AmqpFrameEncoder;
import com.project.mq.protocol.AmqpFrameType;
import com.project.mq.protocol.AmqpMethod;
import com.project.mq.protocol.AmqpProtocolException;
import com.project.mq.protocol.AmqpProtocolHeader;
import com.project.mq.protocol.FrameProtocolException;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Connection-scoped AMQP 0-9-1 state for the T03 subset.
 *
 * <p>Each TCP connection gets one handler instance. It drives the documented
 * start/start-ok/tune/tune-ok/open/open-ok exchange, accepts channel.open/close on
 * nonzero logical channels, checks negotiated limits, exchanges heartbeats at half the
 * negotiated period, and delegates queue/delivery state to the server-wide
 * {@link AmqpBroker}. Fatal protocol errors become {@code connection.close}; soft
 * queue/basic errors become {@code channel.close} without killing other channels.</p>
 */
final class AmqpConnectionHandler extends SimpleChannelInboundHandler<Object> {

    private static final Logger LOG = LoggerFactory.getLogger(AmqpConnectionHandler.class);
    private static final AtomicLong NEXT_CONNECTION_ID = new AtomicLong();
    private static final String MECHANISM = "PLAIN";
    private static final String LOCALE = "en_US";
    private static final long CLOSE_OK_TIMEOUT_SECONDS = 5;
    private static final Map<String, Object> SERVER_PROPERTIES = serverProperties();

    private final long connectionId = NEXT_CONNECTION_ID.incrementAndGet();
    private final AmqpServerProperties properties;
    private final LongSupplier clock;
    private final AmqpBroker broker;
    private final Map<Integer, AmqpBroker.ChannelSession> channels = new LinkedHashMap<>();

    private State state = State.AWAIT_PROTOCOL_HEADER;
    private int negotiatedChannelMax;
    private volatile int negotiatedFrameMax;
    private int heartbeatSeconds;
    private volatile long lastInboundNanos;
    private volatile long lastOutboundNanos;
    private ScheduledFuture<?> heartbeatTask;
    private ScheduledFuture<?> closeOkTimeout;
    private ScheduledFuture<?> handshakeTimeoutTask;
    private ScheduledFuture<?> readPauseTimeout;

    AmqpConnectionHandler(AmqpServerProperties properties) {
        this(properties, System::nanoTime, new AmqpBroker(properties));
    }

    AmqpConnectionHandler(AmqpServerProperties properties, LongSupplier clock) {
        this(properties, clock, new AmqpBroker(properties));
    }

    AmqpConnectionHandler(AmqpServerProperties properties, LongSupplier clock, AmqpBroker broker) {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.broker = Objects.requireNonNull(broker, "broker");
        this.negotiatedChannelMax = properties.getChannelMax();
        this.negotiatedFrameMax = properties.getFrameMax();
        long now = clock.getAsLong();
        this.lastInboundNanos = now;
        this.lastOutboundNanos = now;
    }

    @Override
    public void channelActive(ChannelHandlerContext context) {
        long now = clock.getAsLong();
        lastInboundNanos = now;
        lastOutboundNanos = now;
        LOG.debug("connection={} active remote={}", connectionId, context.channel().remoteAddress());
        startHandshakeTimeout(context);
        context.fireChannelActive();
    }

    @Override
    public void channelInactive(ChannelHandlerContext context) {
        releaseConnection(State.CLOSED);
        LOG.debug("connection={} inactive", connectionId);
        context.fireChannelInactive();
    }

    /** Common terminal cleanup; callers decide whether to send close-ok or schedule a timeout. */
    private void releaseConnection(State nextState) {
        cancelHeartbeat();
        cancelHandshakeTimeout();
        cancelCloseOkTimeout();
        cancelReadPauseTimeout();
        state = nextState;
        channels.clear();
        try {
            broker.connectionClosed(connectionId);
        } catch (RuntimeException failure) {
            LOG.warn("connection={} cleanup failed; terminal transport state is preserved", connectionId,
                    failure);
        }
    }

    @Override
    protected void channelRead0(ChannelHandlerContext context, Object message) {
        try {
            if (message instanceof AmqpProtocolHeader header) {
                onProtocolHeader(context, header);
            } else if (message instanceof AmqpFrame frame) {
                onFrame(context, frame);
            } else {
                throw new IllegalStateException("Unexpected inbound message "
                        + message.getClass().getName());
            }
        } catch (AmqpChannelException channelError) {
            respondChannelError(context, channelError);
        } catch (AmqpProtocolException protocolError) {
            respondProtocolError(context, protocolError);
        } catch (FrameProtocolException frameError) {
            respondFrameError(context, frameError);
        }
    }

    private void onProtocolHeader(ChannelHandlerContext context, AmqpProtocolHeader header) {
        lastInboundNanos = clock.getAsLong();
        LOG.debug("connection={} RECV protocol-header {} supported={}",
                connectionId, header, header.isSupported());
        if (state != State.AWAIT_PROTOCOL_HEADER) {
            return;
        }
        if (!header.isSupported()) {
            state = State.CLOSED;
            cancelHandshakeTimeout();
            lastOutboundNanos = clock.getAsLong();
            LOG.debug("connection={} SEND protocol-header AMQP 0-9-1 (advertised after unsupported greeting)",
                    connectionId);
            context.writeAndFlush(Unpooled.wrappedBuffer(AmqpProtocolHeader.AMQP_0_9_1.wireBytes()))
                    .addListener(ChannelFutureListener.CLOSE);
            return;
        }
        state = State.AWAIT_START_OK;
        send(context, new AmqpCommand.ConnectionStart(
                0, 9, SERVER_PROPERTIES, MECHANISM, LOCALE));
    }

    private void onFrame(ChannelHandlerContext context, AmqpFrame frame) {
        lastInboundNanos = clock.getAsLong();
        if (state == State.CLOSED) {
            return;
        }
        if (frame.wireSize() > negotiatedFrameMax) {
            throw FrameProtocolException.frameError("Inbound frame size " + frame.wireSize()
                    + " exceeds negotiated frame-max " + negotiatedFrameMax);
        }
        if (frame.type() == AmqpFrameType.HEARTBEAT) {
            LOG.debug("connection={} RECV heartbeat channel=0", connectionId);
            return;
        }
        if (state == State.CLOSING) {
            handleAwaitingCloseOk(context, frame);
            return;
        }
        if (state == State.AWAIT_PROTOCOL_HEADER) {
            throw AmqpProtocolException.commandInvalid(
                    "An AMQP frame arrived before the protocol header", 0, 0);
        }
        if (frame.type() != AmqpFrameType.METHOD) {
            if (state != State.OPEN || frame.channel() == 0) {
                throw AmqpProtocolException.unexpectedFrame(
                        "Unexpected " + frame.type() + " frame in state " + state, 0, 0);
            }
            handleContentFrame(frame);
            return;
        }

        AmqpCommand command = AmqpCommandCodec.decode(frame);
        LOG.debug("connection={} RECV {} channel={}", connectionId,
                command.method().amqpName(), command.channel());
        AmqpBroker.ChannelSession session = command.channel() == 0
                ? null : channels.get(command.channel());
        if (session != null && session.isClosing()) {
            if (command instanceof AmqpCommand.ChannelCloseOk closeOk) {
                finishChannelClose(session, closeOk);
            } else if (command instanceof AmqpCommand.ChannelClose close) {
                // Both sides may send channel.close concurrently. Each must answer the
                // peer's close with close-ok; the channel stays closing until our own
                // close is acknowledged.
                LOG.debug("connection={} channel={} RECV simultaneous channel.close",
                        connectionId, close.channel());
                send(context, new AmqpCommand.ChannelCloseOk(close.channel()));
            } else {
                LOG.debug("connection={} DROP {} on closing channel={}", connectionId,
                        command.method().amqpName(), command.channel());
            }
            return;
        }
        if (session != null && session.isAwaitingContent()) {
            throw AmqpProtocolException.unexpectedFrame(
                    "Expected content HEADER/BODY on channel " + session.number()
                            + " but received " + command.method().amqpName(),
                    command.method().classId(), command.method().methodId());
        }
        if (command instanceof AmqpCommand.ConnectionClose close) {
            handleConnectionClose(context, close);
            return;
        }
        if (command instanceof AmqpCommand.ChannelCloseOk closeOk) {
            finishChannelClose(session, closeOk);
            return;
        }
        switch (command) {
            case AmqpCommand.ConnectionStartOk startOk -> handleStartOk(context, startOk);
            case AmqpCommand.ConnectionTuneOk tuneOk -> handleTuneOk(context, tuneOk);
            case AmqpCommand.ConnectionOpen open -> handleOpen(context, open);
            case AmqpCommand.ChannelOpen channelOpen -> handleChannelOpen(context, channelOpen);
            case AmqpCommand.ChannelClose channelClose -> handleChannelClose(context, channelClose);
            case AmqpCommand.QueueDeclare declare -> handleQueueDeclare(context, declare);
            case AmqpCommand.QueuePurge purge -> handleQueuePurge(context, purge);
            case AmqpCommand.QueueDelete delete -> handleQueueDelete(context, delete);
            case AmqpCommand.BasicQos qos -> handleQos(context, qos);
            case AmqpCommand.BasicConsume consume -> handleConsume(context, consume);
            case AmqpCommand.BasicCancel cancel -> handleCancel(context, cancel);
            case AmqpCommand.BasicPublish publish -> handlePublish(context, publish);
            case AmqpCommand.BasicGet get -> handleGet(context, get);
            case AmqpCommand.BasicAck ack -> handleAck(context, ack);
            case AmqpCommand.BasicReject reject -> handleReject(context, reject);
            case AmqpCommand.BasicNack nack -> handleNack(context, nack);
            case AmqpCommand.ConfirmSelect confirmSelect -> handleConfirmSelect(context, confirmSelect);
            case AmqpCommand.ExchangeDeclare exchangeDeclare -> throw AmqpProtocolException.notImplemented(
                    "exchange.declare is not supported by the T03 default-exchange prototype",
                    exchangeDeclare.method().classId(), exchangeDeclare.method().methodId());
            default -> throw commandInvalid("Unexpected " + command.method().amqpName()
                    + " from client in state " + state, command.method());
        }
    }

    private void handleContentFrame(AmqpFrame frame) {
        AmqpBroker.ChannelSession session = channels.get(frame.channel());
        if (session == null) {
            throw AmqpProtocolException.unexpectedFrame(
                    "Unexpected " + frame.type() + " frame on unopened channel " + frame.channel(), 0, 0);
        }
        if (session.isClosing()) {
            LOG.debug("connection={} DROP {} on closing channel={}", connectionId,
                    frame.type(), frame.channel());
            return;
        }
        if (frame.type() == AmqpFrameType.HEADER) {
            if (!session.isAwaitingContent() || session.hasContentHeader()) {
                throw AmqpProtocolException.unexpectedFrame(
                        "Unexpected content HEADER on channel " + frame.channel(), 0, 0);
            }
            AmqpContentHeader header = AmqpContentHeader.decode(frame);
            LOG.debug("connection={} RECV content-header channel={} payloadSize={} bodySize={}",
                    connectionId, frame.channel(), frame.payloadSize(), header.bodySize());
            broker.receiveHeader(session, header);
            return;
        }
        if (frame.type() == AmqpFrameType.BODY) {
            if (!session.isAwaitingContent() || !session.hasContentHeader()) {
                throw AmqpProtocolException.unexpectedFrame(
                        "BODY arrived before a content HEADER on channel " + frame.channel(), 0, 0);
            }
            LOG.debug("connection={} RECV content-body channel={} payloadSize={}",
                    connectionId, frame.channel(), frame.payloadSize());
            broker.receiveBody(session, frame.payload());
            return;
        }
        throw AmqpProtocolException.unexpectedFrame(
                "Unexpected " + frame.type() + " frame in state " + state, 0, 0);
    }

    private void handleStartOk(ChannelHandlerContext context, AmqpCommand.ConnectionStartOk startOk) {
        requireState(State.AWAIT_START_OK, startOk.method());
        if (!MECHANISM.equals(startOk.mechanism())) {
            throw AmqpProtocolException.accessRefused(
                    "authentication mechanism '" + startOk.mechanism() + "' is not offered; use PLAIN",
                    AmqpMethod.CONNECTION_START_OK.classId(), AmqpMethod.CONNECTION_START_OK.methodId());
        }
        if (!validPlainCredentials(startOk.response())) {
            throw AmqpProtocolException.accessRefused("authentication failed using PLAIN",
                    AmqpMethod.CONNECTION_START_OK.classId(), AmqpMethod.CONNECTION_START_OK.methodId());
        }
        if (!LOCALE.equals(startOk.locale())) {
            throw AmqpProtocolException.notAllowed("unsupported locale '" + startOk.locale()
                            + "'; offered locale is " + LOCALE,
                    AmqpMethod.CONNECTION_START_OK.classId(), AmqpMethod.CONNECTION_START_OK.methodId());
        }
        state = State.AWAIT_TUNE_OK;
        send(context, new AmqpCommand.ConnectionTune(
                properties.getChannelMax(), properties.getFrameMax(), properties.getHeartbeat()));
    }

    private void handleTuneOk(ChannelHandlerContext context, AmqpCommand.ConnectionTuneOk tuneOk) {
        requireState(State.AWAIT_TUNE_OK, tuneOk.method());
        if (tuneOk.channelMax() > properties.getChannelMax()) {
            throw tuneInvalid("channel-max " + tuneOk.channelMax()
                    + " exceeds server proposal " + properties.getChannelMax());
        }
        if (tuneOk.frameMax() != 0
                && (tuneOk.frameMax() < AmqpConstants.FRAME_MIN_SIZE
                || tuneOk.frameMax() > properties.getFrameMax())) {
            throw tuneInvalid("frame-max " + tuneOk.frameMax() + " is outside server proposal "
                    + AmqpConstants.FRAME_MIN_SIZE + ".." + properties.getFrameMax());
        }
        negotiatedChannelMax = tuneOk.channelMax() == 0
                ? properties.getChannelMax() : tuneOk.channelMax();
        negotiatedFrameMax = tuneOk.frameMax() == 0
                ? properties.getFrameMax() : (int) tuneOk.frameMax();
        AmqpFrameEncoder encoder = context.pipeline().get(AmqpFrameEncoder.class);
        if (encoder != null) {
            encoder.setMaxFrameSize(negotiatedFrameMax);
        }
        AmqpFrameDecoder decoder = context.pipeline().get(AmqpFrameDecoder.class);
        if (decoder != null) {
            decoder.setMaxFrameSize(negotiatedFrameMax);
        }
        state = State.AWAIT_OPEN;
        LOG.debug("connection={} negotiated channel-max={} frame-max={} heartbeat={}s",
                connectionId, negotiatedChannelMax, negotiatedFrameMax, tuneOk.heartbeat());
        startHeartbeat(context, tuneOk.heartbeat());
    }

    private static AmqpProtocolException tuneInvalid(String detail) {
        return AmqpProtocolException.commandInvalid(
                "connection.tune-ok " + detail,
                AmqpMethod.CONNECTION_TUNE_OK.classId(), AmqpMethod.CONNECTION_TUNE_OK.methodId());
    }

    private void handleOpen(ChannelHandlerContext context, AmqpCommand.ConnectionOpen open) {
        requireState(State.AWAIT_OPEN, open.method());
        if (!properties.getVirtualHost().equals(open.virtualHost())) {
            throw AmqpProtocolException.notAllowed("virtual host '" + open.virtualHost()
                            + "' is not configured on this server",
                    AmqpMethod.CONNECTION_OPEN.classId(), AmqpMethod.CONNECTION_OPEN.methodId());
        }
        state = State.OPEN;
        cancelHandshakeTimeout();
        send(context, new AmqpCommand.ConnectionOpenOk(""));
    }

    private void handleChannelOpen(ChannelHandlerContext context, AmqpCommand.ChannelOpen open) {
        requireState(State.OPEN, open.method());
        if (open.channel() > negotiatedChannelMax) {
            throw AmqpProtocolException.channelError("channel " + open.channel()
                            + " exceeds negotiated channel-max " + negotiatedChannelMax,
                    AmqpMethod.CHANNEL_OPEN.classId(), AmqpMethod.CHANNEL_OPEN.methodId());
        }
        if (channels.containsKey(open.channel())) {
            throw AmqpProtocolException.channelError("channel " + open.channel() + " is already open",
                    AmqpMethod.CHANNEL_OPEN.classId(), AmqpMethod.CHANNEL_OPEN.methodId());
        }
        AmqpBroker.ChannelSession session = broker.openChannel(connectionId, open.channel(),
                new ChannelSink(context, open.channel()));
        channels.put(open.channel(), session);
        send(context, new AmqpCommand.ChannelOpenOk(open.channel(), ""));
    }

    private void handleChannelClose(ChannelHandlerContext context, AmqpCommand.ChannelClose close) {
        requireState(State.OPEN, close.method());
        AmqpBroker.ChannelSession session = channels.remove(close.channel());
        if (session == null) {
            throw AmqpProtocolException.channelError("channel " + close.channel() + " is not open",
                    AmqpMethod.CHANNEL_CLOSE.classId(), AmqpMethod.CHANNEL_CLOSE.methodId());
        }
        broker.releaseChannel(session);
        broker.forgetChannel(session);
        send(context, new AmqpCommand.ChannelCloseOk(close.channel()));
    }

    private void finishChannelClose(AmqpBroker.ChannelSession session, AmqpCommand.ChannelCloseOk closeOk) {
        if (session == null || !session.isClosing()) {
            throw AmqpProtocolException.commandInvalid(
                    "Unexpected channel.close-ok for channel " + closeOk.channel(),
                    closeOk.method().classId(), closeOk.method().methodId());
        }
        channels.remove(closeOk.channel());
        broker.forgetChannel(session);
        LOG.debug("connection={} channel={} closed after channel.close-ok", connectionId,
                closeOk.channel());
    }

    private AmqpBroker.ChannelSession requireOpenSession(int channel, AmqpMethod method) {
        requireState(State.OPEN, method);
        AmqpBroker.ChannelSession session = channels.get(channel);
        if (session == null || session.isClosing()) {
            throw AmqpProtocolException.channelError("channel " + channel + " is not open",
                    method.classId(), method.methodId());
        }
        return session;
    }

    private void handleQueueDeclare(ChannelHandlerContext context, AmqpCommand.QueueDeclare command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        AmqpBroker.Declaration declaration = broker.declare(session, command);
        if (!command.noWait()) {
            send(context, new AmqpCommand.QueueDeclareOk(command.channel(), declaration.queue(),
                    declaration.messageCount(), declaration.consumerCount()));
        }
    }

    private void handleQueuePurge(ChannelHandlerContext context, AmqpCommand.QueuePurge command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        long count = broker.purge(session, command);
        if (!command.noWait()) {
            send(context, new AmqpCommand.QueuePurgeOk(command.channel(), count));
        }
    }

    private void handleQueueDelete(ChannelHandlerContext context, AmqpCommand.QueueDelete command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        long count = broker.delete(session, command);
        if (!command.noWait()) {
            send(context, new AmqpCommand.QueueDeleteOk(command.channel(), count));
        }
    }

    private void handleQos(ChannelHandlerContext context, AmqpCommand.BasicQos command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        broker.qos(session, command);
    }

    private void handleConsume(ChannelHandlerContext context, AmqpCommand.BasicConsume command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        broker.consume(session, command);
    }

    private void handleCancel(ChannelHandlerContext context, AmqpCommand.BasicCancel command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        broker.cancel(session, command);
    }

    private void handlePublish(ChannelHandlerContext context, AmqpCommand.BasicPublish command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        broker.publishStart(session, command);
    }

    private void handleGet(ChannelHandlerContext context, AmqpCommand.BasicGet command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        broker.basicGet(session, command);
    }

    private void handleAck(ChannelHandlerContext context, AmqpCommand.BasicAck command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        broker.ack(session, command);
    }

    private void handleReject(ChannelHandlerContext context, AmqpCommand.BasicReject command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        broker.reject(session, command);
    }

    private void handleNack(ChannelHandlerContext context, AmqpCommand.BasicNack command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        broker.nack(session, command);
    }

    private void handleConfirmSelect(ChannelHandlerContext context, AmqpCommand.ConfirmSelect command) {
        AmqpBroker.ChannelSession session = requireOpenSession(command.channel(), command.method());
        broker.confirmSelect(session, command);
    }

    private void handleConnectionClose(ChannelHandlerContext context, AmqpCommand.ConnectionClose close) {
        LOG.debug("connection={} RECV connection.close reply-code={} reply-text=\"{}\"",
                connectionId, close.replyCode(), close.replyText());
        releaseConnection(State.CLOSED);
        send(context, new AmqpCommand.ConnectionCloseOk()).addListener(ChannelFutureListener.CLOSE);
    }

    /**
     * Once this server has sent connection.close, only close/close-ok are acted on.
     * Frames such as client methods, content and heartbeats are dropped as required by
     * the close handshake in doc/amqp.md.
     */
    private void handleAwaitingCloseOk(ChannelHandlerContext context, AmqpFrame frame) {
        if (frame.type() != AmqpFrameType.METHOD) {
            LOG.debug("connection={} DROP {} frame while awaiting connection.close-ok",
                    connectionId, frame.type());
            return;
        }
        AmqpCommand command;
        try {
            command = AmqpCommandCodec.decode(frame);
        } catch (RuntimeException invalidWhileClosing) {
            LOG.debug("connection={} DROP malformed or unsupported method while closing",
                    connectionId);
            return;
        }
        if (command instanceof AmqpCommand.ConnectionCloseOk) {
            LOG.debug("connection={} RECV connection.close-ok channel=0", connectionId);
            cancelCloseOkTimeout();
            state = State.CLOSED;
            context.close();
        } else if (command instanceof AmqpCommand.ConnectionClose close) {
            LOG.debug("connection={} RECV connection.close (simultaneous) reply-code={}",
                    connectionId, close.replyCode());
            cancelCloseOkTimeout();
            state = State.CLOSED;
            send(context, new AmqpCommand.ConnectionCloseOk()).addListener(ChannelFutureListener.CLOSE);
        } else {
            LOG.debug("connection={} DROP {} while awaiting connection.close-ok",
                    connectionId, command.method().amqpName());
        }
    }

    private void requireState(State expected, AmqpMethod method) {
        if (state != expected) {
            throw AmqpProtocolException.commandInvalid("Unexpected " + method.amqpName()
                    + " in state " + state, method.classId(), method.methodId());
        }
    }

    private static AmqpProtocolException commandInvalid(String detail, AmqpMethod method) {
        return AmqpProtocolException.commandInvalid(detail, method.classId(), method.methodId());
    }

    private ChannelFuture send(ChannelHandlerContext context, AmqpCommand command) {
        LOG.debug("connection={} SEND {} channel={}", connectionId,
                command.method().amqpName(), command.channel());
        return writeFrame(context, AmqpCommandCodec.encode(command));
    }

    private ChannelFuture writeFrame(ChannelHandlerContext context, AmqpFrame frame) {
        lastOutboundNanos = clock.getAsLong();
        return context.writeAndFlush(frame);
    }

    private void sendContent(ChannelHandlerContext context, int channel, byte[] headerPayload,
                             byte[] body) {
        writeContent(context, channel, headerPayload, body);
    }

    private List<ChannelFuture> writeContent(ChannelHandlerContext context, int channel,
                                             byte[] headerPayload, byte[] body) {
        if ((long) headerPayload.length + AmqpConstants.FRAME_OVERHEAD > negotiatedFrameMax) {
            throw new IllegalStateException("Outbound content header wire size "
                    + ((long) headerPayload.length + AmqpConstants.FRAME_OVERHEAD)
                    + " exceeds negotiated frame-max " + negotiatedFrameMax);
        }
        LOG.debug("connection={} SEND content-header channel={} payloadSize={} bodySize={}",
                connectionId, channel, headerPayload.length, body.length);
        List<ChannelFuture> writes = new ArrayList<>(1 + (body.length + 1023) / 1024);
        writes.add(writeFrame(context, new AmqpFrame(AmqpFrameType.HEADER, channel, headerPayload)));
        int maxPayload = negotiatedFrameMax - AmqpConstants.FRAME_OVERHEAD;
        for (int offset = 0; offset < body.length; offset += maxPayload) {
            int length = Math.min(maxPayload, body.length - offset);
            byte[] fragment = Arrays.copyOfRange(body, offset, offset + length);
            LOG.debug("connection={} SEND content-body channel={} payloadSize={}", connectionId,
                    channel, fragment.length);
            writes.add(writeFrame(context, new AmqpFrame(AmqpFrameType.BODY, channel, fragment)));
        }
        return writes;
    }

    private final class ChannelSink implements AmqpBroker.Sink {
        private final ChannelHandlerContext context;
        private final int channel;

        private ChannelSink(ChannelHandlerContext context, int channel) {
            this.context = context;
            this.channel = channel;
        }

        @Override
        public void send(AmqpCommand command) {
            if (command.channel() != channel) {
                throw new IllegalArgumentException("Broker command for channel " + command.channel()
                        + " sent through channel " + channel);
            }
            AmqpConnectionHandler.this.send(context, command);
        }

        @Override
        public void sendContent(byte[] headerPayload, byte[] body) {
            AmqpConnectionHandler.this.sendContent(context, channel, headerPayload, body);
        }

        @Override
        public AmqpBroker.WriteFence sendTracked(AmqpCommand command) {
            if (command.channel() != channel) {
                throw new IllegalArgumentException("Broker command for channel " + command.channel()
                        + " sent through channel " + channel);
            }
            return fence(List.of(AmqpConnectionHandler.this.send(context, command)));
        }

        @Override
        public AmqpBroker.WriteFence sendContentTracked(byte[] headerPayload, byte[] body) {
            return fence(writeContent(context, channel, headerPayload, body));
        }

        @Override
        public boolean isActive() {
            return context.channel().isActive();
        }

        @Override
        public int maxFrameSize() {
            return negotiatedFrameMax;
        }

        @Override
        public void fail(Throwable cause) {
            LOG.warn("connection={} closing after an outbound delivery failed: {}",
                    connectionId, cause == null ? "unknown failure" : cause.getMessage());
            context.close();
        }

        @Override
        public void setReadsPaused(boolean paused) {
            io.netty.channel.Channel channel = context.channel();
            if (!channel.isActive() || channel.config().isAutoRead() == !paused) {
                return;
            }
            channel.config().setAutoRead(!paused);
            if (paused) {
                cancelReadPauseTimeout();
                readPauseTimeout = context.executor().schedule(() -> {
                    readPauseTimeout = null;
                    if (channel.isActive() && !channel.config().isAutoRead()) {
                        LOG.warn("connection={} remained read-paused for {} ms; closing to release "
                                        + "transport resources", connectionId,
                                properties.getMaxReadPause().toMillis());
                        channel.close();
                    }
                }, properties.getMaxReadPause().toNanos(), TimeUnit.NANOSECONDS);
            } else {
                cancelReadPauseTimeout();
                // Time spent intentionally not reading must not count as a missed client
                // heartbeat as soon as the connection is allowed to make progress again.
                lastInboundNanos = clock.getAsLong();
                channel.read();
            }
        }

        private AmqpBroker.WriteFence fence(List<ChannelFuture> writes) {
            if (writes.isEmpty()) {
                return AmqpBroker.WriteFence.completed();
            }
            return (success, failure) -> {
                AtomicInteger remaining = new AtomicInteger(writes.size());
                AtomicReference<Throwable> firstFailure = new AtomicReference<>();
                for (ChannelFuture future : writes) {
                    future.addListener(completed -> {
                        if (!completed.isSuccess()) {
                            firstFailure.compareAndSet(null, completed.cause());
                        }
                        if (remaining.decrementAndGet() == 0) {
                            try {
                                Throwable error = firstFailure.get();
                                if (error == null) {
                                    success.run();
                                } else {
                                    failure.accept(error);
                                }
                            } catch (RuntimeException callbackFailure) {
                                LOG.warn("connection={} outbound completion callback failed",
                                        connectionId, callbackFailure);
                            }
                        }
                    });
                }
            };
        }
    }

    private void respondChannelError(ChannelHandlerContext context, AmqpChannelException error) {
        if (state != State.OPEN) {
            LOG.debug("connection={} suppressed channel error {} in state {}", connectionId,
                    error.replyName(), state);
            return;
        }
        AmqpBroker.ChannelSession session = channels.get(error.channel());
        if (session == null || session.isClosing()) {
            LOG.debug("connection={} suppressed channel error {} for unavailable channel {}",
                    connectionId, error.replyName(), error.channel());
            return;
        }
        LOG.warn("connection={} channel={} error {} ({}): {}", connectionId, error.channel(),
                error.replyName(), error.replyCode(), error.getMessage());
        broker.releaseChannel(session);
        send(context, new AmqpCommand.ChannelClose(error.channel(), error.replyCode(),
                error.replyText(), error.classId(), error.methodId()));
    }

    private void respondProtocolError(ChannelHandlerContext context, AmqpProtocolException error) {
        if (state == State.CLOSING || state == State.CLOSED) {
            LOG.debug("connection={} suppressed additional error {} while {}", connectionId,
                    error.replyName(), state);
            return;
        }
        LOG.warn("connection={} protocol error {} ({}): {}", connectionId,
                error.replyName(), error.replyCode(), error.getMessage());
        releaseConnection(State.CLOSING);
        send(context, new AmqpCommand.ConnectionClose(
                error.replyCode(), error.replyText(), error.classId(), error.methodId()));
        closeOkTimeout = context.executor().schedule(() -> {
            LOG.debug("connection={} no connection.close-ok within {}s; closing socket",
                    connectionId, CLOSE_OK_TIMEOUT_SECONDS);
            context.close();
        }, CLOSE_OK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private void respondFrameError(ChannelHandlerContext context, FrameProtocolException error) {
        if (state == State.CLOSED) {
            return;
        }
        LOG.warn("connection={} frame protocol error: {}", connectionId, error.getMessage());
        State previous = state;
        releaseConnection(State.CLOSED);
        if (previous == State.CLOSING) {
            context.close();
            return;
        }
        lastOutboundNanos = clock.getAsLong();
        LOG.debug("connection={} SEND connection.close channel=0 reply-code={} reply-name={}",
                connectionId, error.replyCode(), error.replyName());
        context.writeAndFlush(error.toConnectionCloseFrame()).addListener(ChannelFutureListener.CLOSE);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
        FrameProtocolException frameError = null;
        AmqpProtocolException protocolError = null;
        for (Throwable current = cause; current != null; current = current.getCause()) {
            if (current instanceof FrameProtocolException found) {
                frameError = found;
                break;
            }
            if (current instanceof AmqpProtocolException found) {
                protocolError = found;
                break;
            }
            if (current.getCause() == current) {
                break;
            }
        }
        if (frameError != null) {
            respondFrameError(context, frameError);
            return;
        }
        if (protocolError != null) {
            respondProtocolError(context, protocolError);
            return;
        }
        if (cause instanceof IOException || cause.getCause() instanceof IOException) {
            LOG.debug("connection={} I/O closed: {}", connectionId, cause.getMessage());
            context.close();
            return;
        }
        LOG.error("connection={} unexpected failure", connectionId, cause);
        respondProtocolError(context, AmqpProtocolException.internalError("unexpected server failure"));
    }

    private boolean validPlainCredentials(byte[] response) {
        int firstNul = indexOfZero(response, 0);
        if (firstNul < 0) {
            return false;
        }
        int secondNul = indexOfZero(response, firstNul + 1);
        if (secondNul < 0 || indexOfZero(response, secondNul + 1) >= 0) {
            return false;
        }
        String authzid = new String(response, 0, firstNul, StandardCharsets.UTF_8);
        byte[] username = slice(response, firstNul + 1, secondNul);
        byte[] password = slice(response, secondNul + 1, response.length);
        boolean authzidMatches = authzid.isEmpty() || authzid.equals(properties.getUsername());
        boolean usernameMatches = MessageDigest.isEqual(
                properties.getUsername().getBytes(StandardCharsets.UTF_8), username);
        boolean passwordMatches = MessageDigest.isEqual(
                properties.getPassword().getBytes(StandardCharsets.UTF_8), password);
        return authzidMatches & usernameMatches & passwordMatches;
    }

    private static int indexOfZero(byte[] bytes, int from) {
        for (int i = from; i < bytes.length; i++) {
            if (bytes[i] == 0) {
                return i;
            }
        }
        return -1;
    }

    private static byte[] slice(byte[] bytes, int from, int to) {
        byte[] result = new byte[to - from];
        System.arraycopy(bytes, from, result, 0, result.length);
        return result;
    }

    private void startHeartbeat(ChannelHandlerContext context, int seconds) {
        cancelHeartbeat();
        heartbeatSeconds = seconds;
        if (seconds == 0) {
            return;
        }
        long halfPeriodNanos = TimeUnit.SECONDS.toNanos(seconds) / 2;
        heartbeatTask = context.executor().schedule(
                () -> heartbeatTick(context), halfPeriodNanos, TimeUnit.NANOSECONDS);
    }

    private void startHandshakeTimeout(ChannelHandlerContext context) {
        cancelHandshakeTimeout();
        Duration timeout = properties.getHandshakeTimeout();
        handshakeTimeoutTask = context.executor().schedule(() -> {
            handshakeTimeoutTask = null;
            if (state == State.AWAIT_PROTOCOL_HEADER || state == State.AWAIT_START_OK
                    || state == State.AWAIT_TUNE_OK || state == State.AWAIT_OPEN) {
                LOG.warn("connection={} handshake did not complete within {} ms; closing",
                        connectionId, timeout.toMillis());
                state = State.CLOSED;
                cancelHeartbeat();
                context.close();
            }
        }, timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    private void cancelHandshakeTimeout() {
        ScheduledFuture<?> task = handshakeTimeoutTask;
        handshakeTimeoutTask = null;
        if (task != null) {
            task.cancel(false);
        }
    }

    private void heartbeatTick(ChannelHandlerContext context) {
        heartbeatTask = null;
        if (state == State.CLOSED || state == State.CLOSING || !context.channel().isActive()) {
            return;
        }
        long now = clock.getAsLong();
        if (!context.channel().config().isAutoRead()) {
            // Backpressure intentionally stopped reads. The peer's heartbeats are queued
            // in the socket, not lost; do not expire the connection for our own pause.
            lastInboundNanos = now;
        }
        long expiryNanos = TimeUnit.SECONDS.toNanos((long) heartbeatSeconds * 2);
        long expiresAt = lastInboundNanos + expiryNanos;
        if (now >= expiresAt) {
            LOG.warn("connection={} missed heartbeat window: no inbound frame for {}s; closing",
                    connectionId, heartbeatSeconds * 2);
            state = State.CLOSED;
            cancelHandshakeTimeout();
            context.close();
            return;
        }
        long halfPeriodNanos = TimeUnit.SECONDS.toNanos(heartbeatSeconds) / 2;
        long sendAt = lastOutboundNanos + halfPeriodNanos;
        if (now >= sendAt) {
            lastOutboundNanos = now;
            LOG.debug("connection={} SEND heartbeat channel=0", connectionId);
            context.writeAndFlush(AmqpFrame.heartbeat());
            sendAt = now + halfPeriodNanos;
        }
        long nextWakeup = Math.min(expiresAt, sendAt) - now;
        heartbeatTask = context.executor().schedule(
                () -> heartbeatTick(context), nextWakeup, TimeUnit.NANOSECONDS);
    }

    private void cancelHeartbeat() {
        ScheduledFuture<?> task = heartbeatTask;
        heartbeatTask = null;
        if (task != null) {
            task.cancel(false);
        }
    }

    private void cancelCloseOkTimeout() {
        ScheduledFuture<?> task = closeOkTimeout;
        closeOkTimeout = null;
        if (task != null) {
            task.cancel(false);
        }
    }

    private void cancelReadPauseTimeout() {
        ScheduledFuture<?> task = readPauseTimeout;
        readPauseTimeout = null;
        if (task != null) {
            task.cancel(false);
        }
    }

    private static Map<String, Object> serverProperties() {
        Map<String, Object> capabilities = Collections.emptyMap();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("product", "mq");
        result.put("version", "0.0.1-SNAPSHOT");
        result.put("platform", "Java");
        result.put("information", "T02 AMQP handshake and channel-control prototype");
        result.put("capabilities", capabilities);
        return Collections.unmodifiableMap(result);
    }

    private enum State {
        AWAIT_PROTOCOL_HEADER,
        AWAIT_START_OK,
        AWAIT_TUNE_OK,
        AWAIT_OPEN,
        OPEN,
        CLOSING,
        CLOSED
    }
}
