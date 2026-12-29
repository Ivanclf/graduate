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
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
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
    private final long contentClockOrigin;
    private final AmqpBroker broker;
    private final java.util.concurrent.Executor cleanupExecutor;
    private final Map<Integer, AmqpBroker.ChannelSession> channels = new LinkedHashMap<>();

    private volatile State state = State.AWAIT_PROTOCOL_HEADER;
    private int negotiatedChannelMax;
    private volatile int negotiatedFrameMax;
    private int heartbeatSeconds;
    private volatile long lastInboundNanos;
    private volatile long lastOutboundNanos;
    private volatile ScheduledFuture<?> heartbeatTask;
    private volatile ScheduledFuture<?> closeOkTimeout;
    private volatile ScheduledFuture<?> handshakeTimeoutTask;
    private volatile ScheduledFuture<?> readPauseTimeout;
    private volatile boolean pauseRequested;
    private volatile boolean admissionPaused;
    private volatile boolean transportClosed;
    private volatile ChannelHandlerContext handlerContext;
    // Channels with an unresolved mandatory return write. AMQP return/confirm order
    // is per channel, so only that channel's later frames must wait behind the return;
    // other channels on the same TCP connection keep making progress.
    private final java.util.Set<Integer> returningChannels =
            java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final java.util.concurrent.ConcurrentLinkedDeque<CommandAdmission.Request> pausedFrames =
            new java.util.concurrent.ConcurrentLinkedDeque<>();
    private final AtomicLong pendingOutput = new AtomicLong();
    private static final long OUTPUT_LIMIT = 256L << 10;
    private static final long OUTPUT_LOW_WATERMARK = OUTPUT_LIMIT / 2;
    private final AtomicBoolean outputPaused = new AtomicBoolean();
    private final Object outputStateLock = new Object();
    private ScheduledFuture<?> groupTimer;
    private AmqpBroker.ChannelSession grouped;
    private AmqpBroker.GroupTimer timerKey;
    private final Object outboundLock = new Object();
    private final AtomicBoolean outboundFailure = new AtomicBoolean();
    private final Object readStateLock = new Object();
    private final Map<Integer, ContentDeadline> contentDeadlines = new HashMap<>();
    private volatile ScheduledFuture<?> contentTimeoutTask;
    private volatile long contentTimeoutDueNanos = Long.MAX_VALUE;
    private volatile boolean contentClockPaused;
    private volatile long contentPausedAtNanos;

    AmqpConnectionHandler(AmqpServerProperties properties) {
        this(properties, System::nanoTime, new AmqpBroker(properties), Runnable::run);
    }

    AmqpConnectionHandler(AmqpServerProperties properties, LongSupplier clock) {
        this(properties, clock, new AmqpBroker(properties), Runnable::run);
    }

    AmqpConnectionHandler(AmqpServerProperties properties, LongSupplier clock, AmqpBroker broker) {
        this(properties, clock, broker, Runnable::run);
    }

    AmqpConnectionHandler(AmqpServerProperties properties, LongSupplier clock, AmqpBroker broker,
                          java.util.concurrent.Executor cleanupExecutor) {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.broker = Objects.requireNonNull(broker, "broker");
        this.cleanupExecutor = Objects.requireNonNull(cleanupExecutor, "cleanupExecutor");
        this.negotiatedChannelMax = properties.getChannelMax();
        this.negotiatedFrameMax = properties.getFrameMax();
        long now = clock.getAsLong();
        this.contentClockOrigin = now;
        this.lastInboundNanos = now;
        this.lastOutboundNanos = now;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext context) {
        handlerContext = context;
        // The command executor can reject channelInactive under saturation/shutdown. The
        // close future fires on the I/O thread independently of that executor, so it is the
        // reliable place to release broker sessions and admission credits exactly once
        // (connectionClosed and request.release are idempotent with channelInactive).
        context.channel().closeFuture().addListener(ignored -> {
            // Only non-blocking, idempotent cleanup may run on the shared I/O thread.
            // Broker cleanup can wait for the state lock held during an fsync, so hand it
            // to the cleanup executor while marking the transport closed immediately.
            transportClosed = true;
            if (state != State.CLOSED) {
                state = State.CLOSED;
            }
            CommandAdmission.Request pending;
            while ((pending = pausedFrames.pollFirst()) != null) {
                pending.release().run();
            }
            runCleanup(() -> {
                try {
                    broker.connectionClosed(connectionId);
                } catch (RuntimeException failure) {
                    LOG.warn("connection={} close-listener cleanup failed", connectionId, failure);
                }
            });
        });
        if (admissionPaused) scheduleReadState(context);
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

    void ensureHandshakeTimeout(ChannelHandlerContext context) {
        startHandshakeTimeout(context);
    }

    void requestWritabilityResume() {
        ChannelHandlerContext context = handlerContext;
        if (context != null) {
            executeConnectionTask(context, () -> resumeOutput(context));
        }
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
        cancelContentTimeout();
        contentDeadlines.clear();
        contentClockPaused = false;
        pauseRequested = false;
        returningChannels.clear();
        CommandAdmission.Request pending;
        while ((pending = pausedFrames.pollFirst()) != null) {
            pending.release().run();
        }
        state = nextState;
        cancelGroupTimer();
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
        if (outboundFailure.get() || transportClosed || state == State.CLOSED) {
            if (message instanceof CommandAdmission.Request request) {
                request.release().run();
            } else {
                io.netty.util.ReferenceCountUtil.release(message);
            }
            return;
        }
        if (message instanceof CommandAdmission.Request request) {
            if (mustQueueInbound(request.message())) {
                pausedFrames.addLast(request);
                return;
            }
            try {
                if (context.channel().isActive()) dispatch(context, request.message());
            } finally {
                request.release().run();
            }
        } else if (mustQueueInbound(message)) {
            pausedFrames.addLast(new CommandAdmission.Request(message, () -> {}));
        } else {
            dispatch(context, message);
        }
    }

    /**
     * A return-write fence is per channel. Only connection-level holds (outbound pressure
     * or a broker-paused publish and its suffix) require every later frame to queue;
     * otherwise frames for another channel may pass a return-blocked channel.
     */
    private boolean mustQueueInbound(Object message) {
        if (outputPaused.get() || isReturning(message)) {
            return true;
        }
        if (pauseRequested && isPublish(message)) {
            return true;
        }
        if (pausedFrames.isEmpty()) {
            return false;
        }
        for (CommandAdmission.Request queued : pausedFrames) {
            if (!isReturning(queued.message())) {
                return true;
            }
        }
        return false;
    }

    private boolean hasHeldPublish() {
        for (CommandAdmission.Request queued : pausedFrames) {
            if (isPublish(queued.message())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isPublish(Object message) {
        if (!(message instanceof AmqpFrame frame) || frame.type() != AmqpFrameType.METHOD
                || frame.payloadSize() < 4) return false;
        return frame.payloadUnsignedByte(0) == 0
                && frame.payloadUnsignedByte(1) == AmqpMethod.BASIC_PUBLISH.classId()
                && frame.payloadUnsignedByte(2) == 0
                && frame.payloadUnsignedByte(3) == AmqpMethod.BASIC_PUBLISH.methodId();
    }

    private boolean isReturning(Object message) {
        return message instanceof AmqpFrame frame && returningChannels.contains(frame.channel());
    }

    @Override
    public void channelReadComplete(ChannelHandlerContext context) {
        readUntilPublish(context);
        context.fireChannelReadComplete();
    }

    // Auto-read is off under pressure. Permit one bounded read at a time until
    // the first publish, then hold that method and its suffix in original order.
    private void readUntilPublish(ChannelHandlerContext context) {
        if (pauseRequested && !outputPaused.get() && !admissionPaused
                && !hasHeldPublish() && state == State.OPEN
                && context.channel().isActive() && !context.channel().config().isAutoRead()) {
            context.read();
        }
    }

    void requestReadPause(ChannelHandlerContext context, boolean paused) {
        // Broker serializes requests. Even a task queued before a later resume
        // reads the latest desired state on the same connection executor.
        pauseRequested = paused;
        if (paused) pauseAutoReadImmediately(context);
        executeConnectionTask(context, () -> applyReadState(context));
    }

    /**
     * The admission guard owns command-count/byte pressure and replays its own held
     * frames. This flag participates in the same read gate as broker backpressure and
     * outbound backpressure so one pause cannot accidentally undo another.
     */
    void requestAdmissionPause(boolean paused) {
        admissionPaused = paused;
        ChannelHandlerContext context = handlerContext;
        if (context != null) {
            // Admission frames are already being read on the I/O thread. Stop socket
            // reads immediately instead of waiting behind a busy command executor.
            if (paused) pauseAutoReadImmediately(context);
            scheduleReadState(context);
        }
    }

    private void applyReadState(ChannelHandlerContext context) {
        io.netty.channel.Channel channel = context.channel();
        if (!channel.isActive()) return;
        boolean paused;
        boolean autoReadChanged;
        synchronized (readStateLock) {
            paused = readsPaused();
            autoReadChanged = channel.config().isAutoRead() != !paused;
            if (autoReadChanged) {
                channel.config().setAutoRead(!paused);
            }
        }
        AmqpFrameDecoder decoder = context.pipeline().get(AmqpFrameDecoder.class);
        if (decoder != null) {
            decoder.setReadPaused(paused);
        }
        if (paused) {
            pauseContentClock();
            drainPaused(context);
            readUntilPublish(context);
            if (readPauseTimeout == null) scheduleReadPauseTimeout(context);
        } else {
            // Resume the content clock before draining held frames. A basic.publish that
            // was held during the pause creates its deadline when dispatched; resuming the
            // clock afterwards would add the completed pause duration to that brand-new
            // deadline a second time.
            resumeContentClock(context);
            cancelReadPauseTimeout();
            if (autoReadChanged) {
                // Time spent intentionally not reading must not count as a missed client
                // heartbeat as soon as the connection is allowed to make progress again.
                lastInboundNanos = clock.getAsLong();
                channel.read();
            }
            drainPaused(context);
        }
    }

    private boolean readsPaused() {
        // Once a connection is closing, its only required inbound frame is close-ok (or a
        // simultaneous close). Server-imposed read pauses must not hide that handshake.
        if (state == State.CLOSING || state == State.CLOSED) return false;
        return pauseRequested || outputPaused.get() || admissionPaused;
    }

    /**
     * Pause socket reads immediately from whichever thread observed pressure. All
     * auto-read mutations share this lock, so a resume task computed from stale flags
     * cannot race past an already-registered pause.
     */
    private void pauseAutoReadImmediately(ChannelHandlerContext context) {
        synchronized (readStateLock) {
            if (context.channel().isActive() && readsPaused()) {
                context.channel().config().setAutoRead(false);
            }
        }
    }

    private void scheduleReadPauseTimeout(ChannelHandlerContext context) {
        io.netty.channel.Channel channel = context.channel();
        readPauseTimeout = context.executor().schedule(() -> {
            readPauseTimeout = null;
            if (channel.isActive() && !channel.config().isAutoRead()) {
                // autoRead is cleared only while reads are server-paused; if it is still
                // off after the deadline, a resume was lost and the slot must be released.
                LOG.warn("connection={} remained read-paused for {} ms; closing to release "
                                + "transport resources", connectionId,
                        properties.getMaxReadPause().toMillis());
                channel.close();
            }
        }, properties.getMaxReadPause().toNanos(), TimeUnit.NANOSECONDS);
    }

    private void drainPaused(ChannelHandlerContext context) {
        while (!outputPaused.get()) {
            CommandAdmission.Request request = null;
            for (CommandAdmission.Request queued : pausedFrames) {
                if (pauseRequested && isPublish(queued.message())) return;
                if (isReturning(queued.message())) continue;
                request = queued;
                break;
            }
            if (request == null) return;
            if (!pausedFrames.removeFirstOccurrence(request)) continue;
            try {
                if (context.channel().isActive()) dispatch(context, request.message());
            } finally {
                request.release().run();
            }
        }
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext context) {
        resumeOutput(context);
        context.fireChannelWritabilityChanged();
    }

    private void resumeOutput(ChannelHandlerContext context) {
        if (context.channel().isWritable() && pendingOutput.get() < OUTPUT_LIMIT
                && !outputPaused.get()) {
            for (var session : List.copyOf(channels.values())) broker.writable(session);
        }
    }

    void noteInbound() {
        lastInboundNanos = clock.getAsLong();
    }

    private void dispatch(ChannelHandlerContext context, Object message) {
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
            scheduleForcedClose(context, "protocol negotiation response did not complete");
            lastOutboundNanos = clock.getAsLong();
            LOG.debug("connection={} SEND protocol-header AMQP 0-9-1 (advertised after unsupported greeting)",
                    connectionId);
            byte[] response = AmqpProtocolHeader.AMQP_0_9_1.wireBytes();
            ChannelFuture written = accountOutput(context,
                    context.writeAndFlush(Unpooled.wrappedBuffer(response)), response.length);
            written.addListener(ChannelFutureListener.CLOSE);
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
            if (grouped != null && grouped.number() != frame.channel()) flushGroup();
            handleContentFrame(context, frame);
            if (properties.getConfirmBatchCount() > 1) updateGroupTimer(context, channels.get(frame.channel()));
            return;
        }

        AmqpCommand command = AmqpCommandCodec.decode(frame);
        if (grouped != null && (!(command instanceof AmqpCommand.BasicPublish publish)
                || grouped.number() != command.channel() || !timerKey.route().equals(publish.routingKey())
                || System.nanoTime() - timerKey.deadline() >= 0)) flushGroup();
        LOG.debug("connection={} RECV {} channel={}", connectionId,
                command.method().amqpName(), command.channel());
        AmqpBroker.ChannelSession session = command.channel() == 0
                ? null : channels.get(command.channel());
        if (session != null && session.isClosing()) {
            if (command instanceof AmqpCommand.ChannelCloseOk closeOk) {
                finishChannelClose(context, session, closeOk);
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
            finishChannelClose(context, session, closeOk);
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

    private void cancelGroupTimer() {
        ScheduledFuture<?> task = groupTimer;
        groupTimer = null;
        cancelFuture(task);
        grouped = null;
        timerKey = null;
    }

    private void flushGroup() {
        var session = grouped;
        cancelGroupTimer();
        if (session != null) broker.flushGroup(session);
    }

    private void updateGroupTimer(ChannelHandlerContext context, AmqpBroker.ChannelSession session) {
        var key = session.groupTimer();
        if (grouped == session && timerKey == key) return;
        cancelGroupTimer();
        if (key == null) return;
        grouped = session;
        timerKey = key;
        groupTimer = context.executor().schedule(() -> {
            try {
                flushGroup();
            } catch (RuntimeException error) {
                exceptionCaught(context, error);
            }
        }, Math.max(0, key.deadline() - System.nanoTime()), TimeUnit.NANOSECONDS);
    }

    private void handleContentFrame(ChannelHandlerContext context, AmqpFrame frame) {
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
            if (header.hasDeliveryMode() && header.deliveryMode() != 1 && header.deliveryMode() != 2) {
                throw AmqpChannelException.preconditionFailed(
                        "basic.publish delivery-mode must be 1 (transient) or 2 (persistent), got "
                                + header.deliveryMode(),
                        frame.channel(), AmqpMethod.BASIC_PUBLISH);
            }
            LOG.debug("connection={} RECV content-header channel={} payloadSize={} bodySize={}",
                    connectionId, frame.channel(), frame.payloadSize(), header.bodySize());
            broker.receiveHeader(session, header);
            noteContentProgress(context, session);
            return;
        }
        if (frame.type() == AmqpFrameType.BODY) {
            if (!session.isAwaitingContent() || !session.hasContentHeader()) {
                throw AmqpProtocolException.unexpectedFrame(
                        "BODY arrived before a content HEADER on channel " + frame.channel(), 0, 0);
            }
            LOG.debug("connection={} RECV content-body channel={} payloadSize={}",
                    connectionId, frame.channel(), frame.payloadSize());
            if (properties.isReuseInboundBody() || session.retainsInboundFrames()) {
                broker.receiveBodyFrame(session, frame);
            } else {
                // frame.payload() already produced a private copy; transfer its ownership
                // to the broker instead of cloning it a second time in a new AmqpFrame.
                broker.receiveBodyFrame(session,
                        AmqpFrame.fromOwnedPayload(AmqpFrameType.BODY, frame.channel(), frame.payload()));
            }
            if (frame.payloadSize() > 0) {
                noteContentProgress(context, session);
            }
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
        if (open.channel() == 0) {
            throw AmqpProtocolException.channelError("channel.open must use a nonzero channel",
                    AmqpMethod.CHANNEL_OPEN.classId(), AmqpMethod.CHANNEL_OPEN.methodId());
        }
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
        if (outboundFailure.get() || transportClosed || state != State.OPEN) {
            // A concurrent outbound failure may have closed the connection while the broker
            // lock was being acquired; never publish a channel that cleanup already missed.
            broker.releaseChannel(session);
            broker.forgetChannel(session);
            return;
        }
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
        forgetContentDeadline(context, close.channel());
        broker.releaseChannel(session);
        broker.forgetChannel(session);
        send(context, new AmqpCommand.ChannelCloseOk(close.channel()));
    }

    private void finishChannelClose(ChannelHandlerContext context, AmqpBroker.ChannelSession session,
                                    AmqpCommand.ChannelCloseOk closeOk) {
        if (session == null || !session.isClosing()) {
            throw AmqpProtocolException.commandInvalid(
                    "Unexpected channel.close-ok for channel " + closeOk.channel(),
                    closeOk.method().classId(), closeOk.method().methodId());
        }
        channels.remove(closeOk.channel());
        forgetContentDeadline(context, closeOk.channel());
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
        noteContentProgress(context, session);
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
        scheduleForcedClose(context, "connection.close-ok did not complete");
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
            scheduleForcedClose(context, "simultaneous connection.close-ok did not complete");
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
        synchronized (outboundLock) {
            return writeFrameLocked(context, AmqpCommandCodec.encode(command), true);
        }
    }

    /** Account every outbound frame, rather than only content, against this connection's window. */
    private ChannelFuture writeFrameLocked(ChannelHandlerContext context, AmqpFrame frame, boolean flush) {
        lastOutboundNanos = clock.getAsLong();
        ChannelFuture future = flush ? context.writeAndFlush(frame) : context.write(frame);
        accountOutput(context, future, frame.wireSize());
        // Standalone replies and heartbeats have no delivery fence to observe failure.
        if (flush) {
            future.addListener(done -> {
                if (!done.isSuccess()) outboundFailed(context, done.cause());
            });
        }
        return future;
    }

    private ChannelFuture accountOutput(ChannelHandlerContext context, ChannelFuture future, long bytes) {
        transitionOutput(context, bytes);
        future.addListener(done -> transitionOutput(context, -bytes));
        return future;
    }

    private void transitionOutput(ChannelHandlerContext context, long delta) {
        boolean pause = false;
        boolean resume = false;
        synchronized (outputStateLock) {
            long remaining = pendingOutput.addAndGet(delta);
            if (remaining >= OUTPUT_LIMIT && outputPaused.compareAndSet(false, true)) {
                pause = true;
            } else if (remaining <= OUTPUT_LOW_WATERMARK && outputPaused.compareAndSet(true, false)) {
                resume = true;
            }
        }
        if (pause) {
            pauseAutoReadImmediately(context);
            scheduleReadState(context);
        }
        if (resume) scheduleOutputDrained(context);
    }

    private void scheduleReadState(ChannelHandlerContext context) {
        executeConnectionTask(context, () -> applyReadState(context));
    }

    /**
     * Runs transport bookkeeping on the connection executor. A rejection means the
     * executor is saturated or shutting down; silently dropping the task could leave a
     * connection permanently read-paused or leak delivery credits, so the transport is
     * failed instead. Unexpected failures are routed through the normal error handler
     * rather than disappearing inside an executor thread.
     */
    private void executeConnectionTask(ChannelHandlerContext context, Runnable task) {
        try {
            context.executor().execute(() -> {
                try {
                    task.run();
                } catch (RuntimeException failure) {
                    exceptionCaught(context, failure);
                }
            });
        } catch (java.util.concurrent.RejectedExecutionException rejected) {
            outboundFailed(context, rejected);
        }
    }

    /**
     * Runs terminal cleanup on a small dedicated executor so broker session release and
     * admission-credit release still happen when the bounded command executor rejects the
     * channelInactive task. Falls back inline only when even the cleanup executor is shut
     * down (server stopping).
     */
    private void runCleanup(Runnable task) {
        try {
            cleanupExecutor.execute(task);
        } catch (java.util.concurrent.RejectedExecutionException stopping) {
            task.run();
        }
    }

    private void scheduleOutputDrained(ChannelHandlerContext context) {
        executeConnectionTask(context, () -> {
            applyReadState(context);
            resumeOutput(context);
        });
    }

    private void sendContent(ChannelHandlerContext context, int channel, byte[] headerPayload,
                             byte[] body) {
        writeContent(context, channel, headerPayload, body);
    }

    private List<ChannelFuture> writeContent(ChannelHandlerContext context, int channel,
                                             byte[] headerPayload, byte[] body) {
        synchronized (outboundLock) {
            return writeContentLocked(context, channel, headerPayload, body);
        }
    }

    private List<ChannelFuture> writeContentLocked(ChannelHandlerContext context, int channel,
                                                   byte[] headerPayload, byte[] body) {
        if ((long) headerPayload.length + AmqpConstants.FRAME_OVERHEAD > negotiatedFrameMax) {
            throw new IllegalStateException("Outbound content header wire size "
                    + ((long) headerPayload.length + AmqpConstants.FRAME_OVERHEAD)
                    + " exceeds negotiated frame-max " + negotiatedFrameMax);
        }
        LOG.debug("connection={} SEND content-header channel={} payloadSize={} bodySize={}",
                connectionId, channel, headerPayload.length, body.length);
        int maxPayload = negotiatedFrameMax - AmqpConstants.FRAME_OVERHEAD;
        int fragments = body.length == 0 ? 0 : 1 + (body.length - 1) / maxPayload;
        List<ChannelFuture> writes = new ArrayList<>(2);
        lastOutboundNanos = clock.getAsLong();
        try {
            writes.add(context.write(new AmqpFrame(AmqpFrameType.HEADER, channel, headerPayload)));
            if (body.length > 0) {
                var chunks = new BodyChunks(channel, body, negotiatedFrameMax, properties.isDirectBodyEncoding());
                if (fragments > 1 && context.pipeline().get(io.netty.handler.stream.ChunkedWriteHandler.class) != null) {
                    // Netty resumes at the next writable edge. Later methods stay behind this entire body.
                    writes.add(context.write(chunks));
                } else {
                    while (!chunks.isEndOfInput()) writes.add(context.write(chunks.readChunk(context.alloc())));
                }
            }
        } finally {
            context.flush();
        }
        long bytes = (long) headerPayload.length + body.length + (1L + fragments) * AmqpConstants.FRAME_OVERHEAD;
        accountOutput(context, writes.getLast(), bytes);
        return writes;
    }

    private static final class BodyChunks implements io.netty.handler.stream.ChunkedInput<Object> {
        private final int channel;
        private final byte[] body;
        private final int frameMax;
        private final boolean direct;
        private int offset;

        BodyChunks(int channel, byte[] body, int frameMax, boolean direct) {
            this.channel = channel;
            this.body = body;
            this.frameMax = frameMax;
            this.direct = direct;
        }

        @Override public long length() { return body.length; }
        @Override public long progress() { return offset; }
        @Override public boolean isEndOfInput() { return offset == body.length; }
        @Override public void close() { }

        @Override
        public Object readChunk(ChannelHandlerContext context) {
            return readChunk(context.alloc());
        }

        @Override
        public Object readChunk(io.netty.buffer.ByteBufAllocator allocator) {
            if (isEndOfInput()) return null;
            int length = Math.min(frameMax - AmqpConstants.FRAME_OVERHEAD, body.length - offset);
            Object chunk = direct
                    ? AmqpFrameEncoder.encodeBody(allocator, channel, body, offset, length, frameMax)
                    : AmqpFrame.fromOwnedPayload(AmqpFrameType.BODY, channel,
                            Arrays.copyOfRange(body, offset, offset + length));
            offset += length;
            return chunk;
        }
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
            // Delivery, get and return methods flush with their content.
            synchronized (outboundLock) {
                return fence(List.of(writeFrameLocked(context, AmqpCommandCodec.encode(command), false)));
            }
        }

        @Override
        public AmqpBroker.WriteFence sendContentTracked(byte[] headerPayload, byte[] body) {
            return fence(writeContent(context, channel, headerPayload, body));
        }

        @Override
        public AmqpBroker.WriteFence sendDelivery(AmqpCommand command, byte[] headerPayload, byte[] body) {
            synchronized (outboundLock) {
                return AmqpBroker.Sink.super.sendDelivery(command, headerPayload, body);
            }
        }

        @Override
        public AmqpBroker.WriteFence sendReturnTracked(AmqpCommand.BasicReturn returned,
                                                       byte[] header, byte[] body) {
            final AmqpBroker.WriteFence writes;
            synchronized (outboundLock) {
                writes = AmqpBroker.Sink.super.sendReturnTracked(returned, header, body);
            }
            return (success, failure) -> {
                returningChannels.add(returned.channel());
                try {
                    writes.onComplete(() -> {
                        try {
                            success.run();
                        } finally {
                            returningChannels.remove(returned.channel());
                            // A synchronous completion may be inside drainPaused. Never
                            // recursively dispatch the next method under the broker lock.
                            executeConnectionTask(context, () -> applyReadState(context));
                        }
                    }, error -> {
                        try {
                            failure.accept(error);
                        } finally {
                            returningChannels.remove(returned.channel());
                            executeConnectionTask(context, () -> applyReadState(context));
                        }
                    });
                } catch (RuntimeException registrationFailure) {
                    returningChannels.remove(returned.channel());
                    throw registrationFailure;
                }
                executeConnectionTask(context, () -> applyReadState(context));
            };
        }

        @Override
        public boolean defer(Runnable task) {
            if (context.executor() == context.channel().eventLoop()) return false;
            try {
                context.executor().execute(task);
                return true;
            } catch (java.util.concurrent.RejectedExecutionException stopping) {
                return false;
            }
        }

        @Override
        public boolean isWritable() {
            return !outboundFailure.get() && context.channel().isWritable()
                    && !outputPaused.get() && pendingOutput.get() < OUTPUT_LIMIT;
        }

        @Override
        public boolean isActive() {
            return !outboundFailure.get() && context.channel().isActive();
        }

        @Override
        public int maxFrameSize() {
            return negotiatedFrameMax;
        }

        @Override
        public void fail(Throwable cause) {
            outboundFailed(context, cause);
        }

        @Override
        public void setReadsPaused(boolean paused) {
            requestReadPause(context, paused);
        }

        private AmqpBroker.WriteFence fence(List<ChannelFuture> writes) {
            if (writes.isEmpty()) {
                return AmqpBroker.WriteFence.completed();
            }
            return (success, failure) -> {
                AtomicInteger remaining = new AtomicInteger(writes.size());
                AtomicBoolean notified = new AtomicBoolean();
                for (ChannelFuture future : writes) {
                    future.addListener(completed -> {
                        if (completed.isSuccess() && remaining.decrementAndGet() != 0) return;
                        if (notified.compareAndSet(false, true)) {
                            Throwable error = completed.cause();
                            Runnable complete = () -> completeOutbound(success, failure, error, context);
                            try {
                                if (context.executor().inEventLoop()) complete.run();
                                else context.executor().execute(complete);
                            } catch (RuntimeException callbackFailure) {
                                // The completion bookkeeping could not be queued or threw:
                                // release broker credits through the failure path and close
                                // instead of leaving session state unreachable.
                                failOutboundCompletion(failure, error, callbackFailure, context);
                            }
                        }
                    });
                }
            };
        }

        private void completeOutbound(Runnable success, java.util.function.Consumer<Throwable> failure,
                                      Throwable error, ChannelHandlerContext context) {
            try {
                if (error == null) success.run();
                else failure.accept(error);
            } catch (RuntimeException | Error callbackFailure) {
                // A callback that runs on the connection executor is not covered by the
                // caller's try statement; an exception here would otherwise be logged by
                // Netty and leave the session, delivery credits and pump state incomplete.
                failOutboundCompletion(failure, error, callbackFailure, context);
            }
        }

        private void failOutboundCompletion(java.util.function.Consumer<Throwable> failure,
                                            Throwable error, Throwable callbackFailure,
                                            ChannelHandlerContext context) {
            LOG.warn("connection={} outbound completion callback failed",
                    connectionId, callbackFailure);
            if (error == null) {
                runCleanup(() -> {
                    try {
                        failure.accept(callbackFailure);
                    } catch (RuntimeException ignored) {
                        LOG.debug("connection={} fallback failure callback failed",
                                connectionId, ignored);
                    }
                });
            }
            outboundFailed(context, callbackFailure);
        }
    }

    private void outboundFailed(ChannelHandlerContext context, Throwable cause) {
        if (!outboundFailure.compareAndSet(false, true)) return;
        LOG.warn("connection={} outbound write failed; closing transport: {}",
                connectionId, cause == null ? "unknown failure" : cause.getMessage());
        state = State.CLOSED;
        cancelHeartbeat();
        cancelHandshakeTimeout();
        cancelCloseOkTimeout();
        cancelReadPauseTimeout();
        cancelContentTimeout();
        context.close();
        // channelInactive is delivered through the same command executor that may be
        // saturated or shut down; release broker session state and admission credits here
        // so a transport failure can never strand queues, consumers or global quota.
        runCleanup(() -> {
            CommandAdmission.Request pending;
            while ((pending = pausedFrames.pollFirst()) != null) {
                pending.release().run();
            }
            try {
                broker.connectionClosed(connectionId);
            } catch (RuntimeException failure) {
                LOG.warn("connection={} terminal cleanup failed", connectionId, failure);
            }
        });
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
        // A channel-level error may arrive while a confirm batch on this channel is still
        // waiting for its timer. Those publishes are complete and already accepted; commit
        // them before closing the channel so a later invalid publish cannot silently drop
        // them without a log entry or a negative confirm.
        broker.flushGroup(session);
        broker.releaseChannel(session);
        forgetContentDeadline(context, error.channel());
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
        scheduleForcedClose(context, "no connection.close-ok was received");
        send(context, new AmqpCommand.ConnectionClose(
                error.replyCode(), error.replyText(), error.classId(), error.methodId()));
        scheduleReadState(context);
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
        scheduleForcedClose(context, "frame-error close frame did not complete");
        LOG.debug("connection={} SEND connection.close channel=0 reply-code={} reply-name={}",
                connectionId, error.replyCode(), error.replyName());
        synchronized (outboundLock) {
            writeFrameLocked(context, error.toConnectionCloseFrame(), true)
                    .addListener(ChannelFutureListener.CLOSE);
        }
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

    // nanoTime has an arbitrary signed origin. Only elapsed values can be
    // ordered directly and safely used with saturating deadline arithmetic.
    private long contentTimeNanos() {
        return clock.getAsLong() - contentClockOrigin;
    }

    private void noteContentProgress(ChannelHandlerContext context, AmqpBroker.ChannelSession session) {
        if (session == null) return;
        if (state == State.OPEN && !session.isClosing() && session.isAwaitingContent()) {
            long now = contentTimeNanos();
            long timeout = properties.getPendingContentTimeout().toNanos();
            long idleDeadline = addCapped(now, timeout);
            ContentDeadline current = contentDeadlines.get(session.number());
            boolean paused = contentClockPaused;
            long absoluteDeadline;
            long absoluteCreatedAt;
            boolean absoluteWhilePaused;
            if (current != null) {
                absoluteDeadline = current.absoluteDeadlineNanos();
                absoluteCreatedAt = current.absoluteCreatedAtNanos();
                absoluteWhilePaused = current.absoluteCreatedWhilePaused();
            } else {
                absoluteDeadline = addCapped(now, Math.max(timeout,
                        properties.getPendingContentMaxDuration().toNanos()));
                absoluteCreatedAt = now;
                absoluteWhilePaused = paused;
            }
            contentDeadlines.put(session.number(),
                    new ContentDeadline(idleDeadline, absoluteDeadline, now, paused,
                            absoluteCreatedAt, absoluteWhilePaused));
            // Only this channel changed. An earlier timer can still recheck the
            // whole map when it fires, without a full scan for every BODY frame.
            if (contentTimeoutTask != null
                    && contentTimeoutDueNanos <= Math.min(idleDeadline, absoluteDeadline)) return;
        } else {
            contentDeadlines.remove(session.number());
            if (!contentDeadlines.isEmpty() && contentTimeoutTask != null) return;
        }
        rescheduleContentTimeout(context);
    }

    private void forgetContentDeadline(ChannelHandlerContext context, int channel) {
        if (contentDeadlines.remove(channel) != null) {
            rescheduleContentTimeout(context);
        }
    }

    private void rescheduleContentTimeout(ChannelHandlerContext context) {
        if (contentClockPaused || state != State.OPEN || contentDeadlines.isEmpty()) {
            cancelContentTimeout();
            return;
        }
        long earliest = Long.MAX_VALUE;
        for (ContentDeadline deadline : contentDeadlines.values()) {
            earliest = Math.min(earliest, Math.min(deadline.idleDeadlineNanos(),
                    deadline.absoluteDeadlineNanos()));
        }
        // Content progress only moves deadlines forward. Keep an already scheduled timer
        // if it fires no later than the new earliest deadline; it re-evaluates and
        // schedules the next wakeup itself. This avoids creating and cancelling one
        // ScheduledFuture per BODY frame on the hot path.
        if (contentTimeoutTask != null && contentTimeoutDueNanos <= earliest) {
            return;
        }
        cancelContentTimeout();
        long delay = Math.max(0, earliest - contentTimeNanos());
        contentTimeoutDueNanos = earliest;
        contentTimeoutTask = context.executor().schedule(
                () -> checkContentTimeouts(context), delay, TimeUnit.NANOSECONDS);
    }

    private void checkContentTimeouts(ChannelHandlerContext context) {
        contentTimeoutTask = null;
        contentTimeoutDueNanos = Long.MAX_VALUE;
        if (contentClockPaused || state != State.OPEN) return;
        long now = contentTimeNanos();
        int expiredChannel = -1;
        boolean expiredByLifetime = false;
        for (Iterator<Map.Entry<Integer, ContentDeadline>> iterator = contentDeadlines.entrySet().iterator();
             iterator.hasNext();) {
            Map.Entry<Integer, ContentDeadline> entry = iterator.next();
            AmqpBroker.ChannelSession session = channels.get(entry.getKey());
            if (session == null || !session.isAwaitingContent()) {
                iterator.remove();
                continue;
            }
            ContentDeadline deadline = entry.getValue();
            if (now >= deadline.idleDeadlineNanos() || now >= deadline.absoluteDeadlineNanos()) {
                expiredChannel = entry.getKey();
                expiredByLifetime = now >= deadline.absoluteDeadlineNanos()
                        && now < deadline.idleDeadlineNanos();
                break;
            }
        }
        if (expiredChannel >= 0) {
            if (expiredByLifetime) {
                LOG.warn("connection={} pending content on channel={} exceeded its maximum lifetime; closing",
                        connectionId, expiredChannel);
            } else {
                LOG.warn("connection={} pending content on channel={} made no progress for {} ms; closing",
                        connectionId, expiredChannel, properties.getPendingContentTimeout().toMillis());
            }
            state = State.CLOSED;
            cancelHeartbeat();
            cancelHandshakeTimeout();
            cancelCloseOkTimeout();
            cancelReadPauseTimeout();
            cancelContentTimeout();
            context.close();
            return;
        }
        rescheduleContentTimeout(context);
    }

    private void pauseContentClock() {
        if (contentClockPaused) return;
        contentClockPaused = true;
        contentPausedAtNanos = contentTimeNanos();
        cancelContentTimeout();
    }

    private void resumeContentClock(ChannelHandlerContext context) {
        if (!contentClockPaused) return;
        long now = contentTimeNanos();
        long pausedFor = Math.max(0, now - contentPausedAtNanos);
        for (Map.Entry<Integer, ContentDeadline> entry : contentDeadlines.entrySet()) {
            entry.getValue().shift(now, pausedFor);
        }
        contentClockPaused = false;
        rescheduleContentTimeout(context);
    }

    private void cancelContentTimeout() {
        ScheduledFuture<?> task = contentTimeoutTask;
        contentTimeoutTask = null;
        contentTimeoutDueNanos = Long.MAX_VALUE;
        cancelFuture(task);
    }

    private static long addCapped(long value, long increment) {
        return increment > Long.MAX_VALUE - value ? Long.MAX_VALUE : value + increment;
    }

    private static final class ContentDeadline {
        private long idleDeadlineNanos;
        private long absoluteDeadlineNanos;
        private final long idleCreatedAtNanos;
        private boolean idleCreatedWhilePaused;
        private final long absoluteCreatedAtNanos;
        private boolean absoluteCreatedWhilePaused;

        private ContentDeadline(long idleDeadlineNanos, long absoluteDeadlineNanos,
                                long idleCreatedAtNanos, boolean idleCreatedWhilePaused,
                                long absoluteCreatedAtNanos, boolean absoluteCreatedWhilePaused) {
            this.idleDeadlineNanos = idleDeadlineNanos;
            this.absoluteDeadlineNanos = absoluteDeadlineNanos;
            this.idleCreatedAtNanos = idleCreatedAtNanos;
            this.idleCreatedWhilePaused = idleCreatedWhilePaused;
            this.absoluteCreatedAtNanos = absoluteCreatedAtNanos;
            this.absoluteCreatedWhilePaused = absoluteCreatedWhilePaused;
        }

        private long idleDeadlineNanos() {
            return idleDeadlineNanos;
        }

        private long absoluteDeadlineNanos() {
            return absoluteDeadlineNanos;
        }

        private long absoluteCreatedAtNanos() {
            return absoluteCreatedAtNanos;
        }

        private boolean absoluteCreatedWhilePaused() {
            return absoluteCreatedWhilePaused;
        }

        private void shift(long nowNanos, long pausedFor) {
            // Each deadline has its own pause-creation metadata: a content-progress frame
            // resets only the idle deadline while the absolute deadline keeps the time of
            // the original publish. Clear the flags after this pause is compensated so a
            // later pause extends both deadlines by its full duration.
            long idleShift = idleCreatedWhilePaused
                    ? Math.max(0, nowNanos - idleCreatedAtNanos) : pausedFor;
            long absoluteShift = absoluteCreatedWhilePaused
                    ? Math.max(0, nowNanos - absoluteCreatedAtNanos) : pausedFor;
            if (idleShift > 0) {
                idleDeadlineNanos = addCapped(idleDeadlineNanos, idleShift);
            }
            if (absoluteShift > 0) {
                absoluteDeadlineNanos = addCapped(absoluteDeadlineNanos, absoluteShift);
            }
            idleCreatedWhilePaused = false;
            absoluteCreatedWhilePaused = false;
        }
    }

    private void startHeartbeat(ChannelHandlerContext context, int seconds) {
        cancelHeartbeat();
        heartbeatSeconds = seconds;
        if (seconds == 0) {
            return;
        }
        long halfPeriodNanos = TimeUnit.SECONDS.toNanos(seconds) / 2;
        heartbeatTask = context.channel().eventLoop().schedule(
                () -> heartbeatTick(context), halfPeriodNanos, TimeUnit.NANOSECONDS);
    }

    private void startHandshakeTimeout(ChannelHandlerContext context) {
        if (handshakeTimeoutTask != null) {
            return;
        }
        Duration timeout = properties.getHandshakeTimeout();
        handshakeTimeoutTask = context.channel().eventLoop().schedule(() -> {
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
        cancelFuture(task);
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
        if (now - expiresAt >= 0) {
            LOG.warn("connection={} missed heartbeat window: no inbound frame for {}s; closing",
                    connectionId, heartbeatSeconds * 2);
            state = State.CLOSED;
            cancelHandshakeTimeout();
            context.close();
            return;
        }
        long halfPeriodNanos = TimeUnit.SECONDS.toNanos(heartbeatSeconds) / 2;
        long sendAt = lastOutboundNanos + halfPeriodNanos;
        if (now - sendAt >= 0) {
            lastOutboundNanos = now;
            LOG.debug("connection={} SEND heartbeat channel=0", connectionId);
            synchronized (outboundLock) {
                writeFrameLocked(context, AmqpFrame.heartbeat(), true);
            }
            if (outboundFailure.get()) return;
            sendAt = now + halfPeriodNanos;
        }
        long nextWakeup = Math.min(expiresAt - now, sendAt - now);
        heartbeatTask = context.channel().eventLoop().schedule(
                () -> heartbeatTick(context), nextWakeup, TimeUnit.NANOSECONDS);
    }

    private void cancelHeartbeat() {
        ScheduledFuture<?> task = heartbeatTask;
        heartbeatTask = null;
        cancelFuture(task);
    }

    private void cancelCloseOkTimeout() {
        ScheduledFuture<?> task = closeOkTimeout;
        closeOkTimeout = null;
        cancelFuture(task);
    }

    /**
     * Bound every path that closes only after an outbound write completes. The write may
     * never run, for example behind a large body or because the peer stopped reading, so
     * the socket must still be closed after a fixed deadline independent of that future.
     */
    private void scheduleForcedClose(ChannelHandlerContext context, String reason) {
        cancelCloseOkTimeout();
        closeOkTimeout = context.executor().schedule(() -> {
            closeOkTimeout = null;
            if (context.channel().isActive()) {
                LOG.warn("connection={} {} within {}s; forcing socket close",
                        connectionId, reason, CLOSE_OK_TIMEOUT_SECONDS);
                state = State.CLOSED;
                context.close();
            }
        }, CLOSE_OK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private void cancelReadPauseTimeout() {
        ScheduledFuture<?> task = readPauseTimeout;
        readPauseTimeout = null;
        cancelFuture(task);
    }

    /**
     * Cancellation is bookkeeping, not a reason to skip closing a dead transport or
     * cleaning up a released session. Netty dispatches cross-executor cancellation
     * through the same bounded task queue as commands, so a saturated or shutting-down
     * executor can reject it; every timer callback independently re-checks terminal
     * state and channel activity before doing work.
     */
    private static void cancelFuture(ScheduledFuture<?> task) {
        if (task == null) {
            return;
        }
        try {
            task.cancel(false);
        } catch (RejectedExecutionException ignored) {
            // Best effort; the queued callback observes the connection's terminal state.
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
