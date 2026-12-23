package com.project.mq.server;

import com.project.mq.protocol.AmqpCommand;
import com.project.mq.protocol.AmqpCommandCodec;
import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpFrame;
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
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Connection-scoped AMQP 0-9-1 state for the T02 subset.
 *
 * <p>Each TCP connection gets one handler instance. It drives the documented
 * start/start-ok/tune/tune-ok/open/open-ok exchange, accepts channel.open/close on
 * nonzero logical channels, checks negotiated limits, and exchanges heartbeats at
 * half the negotiated period. Fatal protocol errors become standard
 * {@code connection.close} method frames.</p>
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
    private final Set<Integer> openChannels = new HashSet<>();

    private State state = State.AWAIT_PROTOCOL_HEADER;
    private int negotiatedChannelMax;
    private int negotiatedFrameMax;
    private int heartbeatSeconds;
    private long lastInboundNanos;
    private long lastOutboundNanos;
    private ScheduledFuture<?> heartbeatTask;
    private ScheduledFuture<?> closeOkTimeout;
    private ScheduledFuture<?> handshakeTimeoutTask;

    AmqpConnectionHandler(AmqpServerProperties properties) {
        this(properties, System::nanoTime);
    }

    AmqpConnectionHandler(AmqpServerProperties properties, LongSupplier clock) {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.clock = Objects.requireNonNull(clock, "clock");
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
        cancelHeartbeat();
        cancelHandshakeTimeout();
        cancelCloseOkTimeout();
        openChannels.clear();
        state = State.CLOSED;
        LOG.debug("connection={} inactive", connectionId);
        context.fireChannelInactive();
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
        if (frame.type() == AmqpFrameType.HEARTBEAT) {
            LOG.debug("connection={} RECV heartbeat channel=0", connectionId);
            return;
        }
        if (state == State.CLOSED) {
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
        if (frame.wireSize() > negotiatedFrameMax) {
            throw FrameProtocolException.frameError("Inbound frame size " + frame.wireSize()
                    + " exceeds negotiated frame-max " + negotiatedFrameMax);
        }
        if (frame.type() != AmqpFrameType.METHOD) {
            throw AmqpProtocolException.unexpectedFrame(
                    "Unexpected " + frame.type() + " frame in state " + state, 0, 0);
        }

        AmqpCommand command = AmqpCommandCodec.decode(frame);
        LOG.debug("connection={} RECV {} channel={}", connectionId,
                command.method().amqpName(), command.channel());
        if (command instanceof AmqpCommand.ConnectionClose close) {
            handleConnectionClose(context, close);
            return;
        }
        switch (command) {
            case AmqpCommand.ConnectionStartOk startOk -> handleStartOk(context, startOk);
            case AmqpCommand.ConnectionTuneOk tuneOk -> handleTuneOk(context, tuneOk);
            case AmqpCommand.ConnectionOpen open -> handleOpen(context, open);
            case AmqpCommand.ChannelOpen channelOpen -> handleChannelOpen(context, channelOpen);
            case AmqpCommand.ChannelClose channelClose -> handleChannelClose(context, channelClose);
            default -> throw commandInvalid("Unexpected " + command.method().amqpName()
                    + " from client in state " + state, command.method());
        }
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
        if (tuneOk.channelMax() == 0 || tuneOk.channelMax() > properties.getChannelMax()) {
            throw tuneInvalid("channel-max " + tuneOk.channelMax()
                    + " is outside server proposal 1.." + properties.getChannelMax());
        }
        if (tuneOk.frameMax() < AmqpConstants.FRAME_MIN_SIZE
                || tuneOk.frameMax() > properties.getFrameMax()) {
            throw tuneInvalid("frame-max " + tuneOk.frameMax() + " is outside server proposal "
                    + AmqpConstants.FRAME_MIN_SIZE + ".." + properties.getFrameMax());
        }
        negotiatedChannelMax = tuneOk.channelMax();
        negotiatedFrameMax = (int) tuneOk.frameMax();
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
        if (!openChannels.add(open.channel())) {
            throw AmqpProtocolException.channelError("channel " + open.channel() + " is already open",
                    AmqpMethod.CHANNEL_OPEN.classId(), AmqpMethod.CHANNEL_OPEN.methodId());
        }
        send(context, new AmqpCommand.ChannelOpenOk(open.channel(), ""));
    }

    private void handleChannelClose(ChannelHandlerContext context, AmqpCommand.ChannelClose close) {
        requireState(State.OPEN, close.method());
        if (!openChannels.remove(close.channel())) {
            throw AmqpProtocolException.channelError("channel " + close.channel() + " is not open",
                    AmqpMethod.CHANNEL_CLOSE.classId(), AmqpMethod.CHANNEL_CLOSE.methodId());
        }
        send(context, new AmqpCommand.ChannelCloseOk(close.channel()));
    }

    private void handleConnectionClose(ChannelHandlerContext context, AmqpCommand.ConnectionClose close) {
        LOG.debug("connection={} RECV connection.close reply-code={} reply-text=\"{}\"",
                connectionId, close.replyCode(), close.replyText());
        cancelHeartbeat();
        cancelHandshakeTimeout();
        cancelCloseOkTimeout();
        openChannels.clear();
        state = State.CLOSED;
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
        lastOutboundNanos = clock.getAsLong();
        LOG.debug("connection={} SEND {} channel={}", connectionId,
                command.method().amqpName(), command.channel());
        return context.writeAndFlush(AmqpCommandCodec.encode(command));
    }

    private void respondProtocolError(ChannelHandlerContext context, AmqpProtocolException error) {
        if (state == State.CLOSING || state == State.CLOSED) {
            LOG.debug("connection={} suppressed additional error {} while {}", connectionId,
                    error.replyName(), state);
            return;
        }
        LOG.warn("connection={} protocol error {} ({}): {}", connectionId,
                error.replyName(), error.replyCode(), error.getMessage());
        cancelHeartbeat();
        cancelHandshakeTimeout();
        cancelCloseOkTimeout();
        state = State.CLOSING;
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
        cancelHeartbeat();
        cancelHandshakeTimeout();
        cancelCloseOkTimeout();
        State previous = state;
        state = State.CLOSED;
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
