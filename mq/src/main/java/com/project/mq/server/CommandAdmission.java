package com.project.mq.server;

import com.project.mq.protocol.AmqpConstants;
import com.project.mq.protocol.AmqpFrame;
import com.project.mq.protocol.AmqpFrameType;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.ReferenceCountUtil;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded command admission between the network read loop and the connection executor.
 *
 * <p>Limits are derived from a complete maximum-size message at the smallest legal
 * frame-max, plus enough pipeline headroom that ordinary congestion never closes a
 * valid connection. At the high watermark this guard asks the connection handler to
 * pause reads. Frames already decoded in the current read batch that no longer fit are
 * queued here and replayed in order after releases lower the outstanding usage to the
 * low watermark. Control frames retain their own headroom so settlements can still be
 * forwarded while data frames wait.</p>
 */
final class CommandAdmission {
    private static final int MIN_PAYLOAD =
            AmqpConstants.FRAME_MIN_SIZE - AmqpConstants.FRAME_OVERHEAD;
    private static final int FRAME_HEADROOM = 256;
    private static final long BYTE_HEADROOM = 1L << 20;
    private static final int CONTROL_FRAME_RESERVE = 256;
    private static final long CONTROL_BYTE_RESERVE = 1L << 20;

    private final int localDataHighFrames;
    private final int localDataLowFrames;
    private final int globalDataHighFrames;
    private final int globalDataLowFrames;
    private final int localControlFrames;
    private final int globalControlFrames;
    private final long localDataHighBytes;
    private final long localDataLowBytes;
    private final long globalDataHighBytes;
    private final long globalDataLowBytes;
    private final long localControlBytes;
    private final long globalControlBytes;

    private final AtomicInteger count = new AtomicInteger();
    private final AtomicLong bytes = new AtomicLong();
    private final Set<Guard> pausedGuards = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean globalWakePending = new AtomicBoolean();

    CommandAdmission() {
        this(new AmqpServerProperties());
    }

    CommandAdmission(AmqpServerProperties properties) {
        Objects.requireNonNull(properties, "properties");
        long bodyFrames = Math.max(1,
                ((long) properties.getMaxMessageSize() + MIN_PAYLOAD - 1) / MIN_PAYLOAD);
        long messageFrames = bodyFrames + 2;
        if (messageFrames > Integer.MAX_VALUE - FRAME_HEADROOM - CONTROL_FRAME_RESERVE) {
            throw new IllegalArgumentException("max-message-size requires too many AMQP frames");
        }
        int maxMessageFrames = (int) messageFrames;
        this.localDataHighFrames = Math.max(2048, maxMessageFrames + FRAME_HEADROOM);
        this.globalDataHighFrames = Math.max(4096, safeIntDouble(localDataHighFrames));
        this.localDataLowFrames = lowWatermark(localDataHighFrames);
        this.globalDataLowFrames = lowWatermark(globalDataHighFrames);
        this.localControlFrames = localDataHighFrames + CONTROL_FRAME_RESERVE;
        this.globalControlFrames = globalDataHighFrames + CONTROL_FRAME_RESERVE;

        long maxFrameBytes = properties.getFrameMax();
        long maxMessageWireBytes = (long) properties.getMaxMessageSize()
                + bodyFrames * AmqpConstants.FRAME_OVERHEAD + 2L * maxFrameBytes;
        long localBytes = Math.max(32L << 20,
                Math.max(maxMessageWireBytes, maxFrameBytes) + BYTE_HEADROOM);
        this.localDataHighBytes = localBytes;
        this.localDataLowBytes = lowWatermark(localBytes);
        this.globalDataHighBytes = Math.max(64L << 20, safeLongDouble(localBytes));
        this.globalDataLowBytes = lowWatermark(globalDataHighBytes);
        this.localControlBytes = localBytes + CONTROL_BYTE_RESERVE;
        this.globalControlBytes = globalDataHighBytes + CONTROL_BYTE_RESERVE;
    }

    private static int safeIntDouble(int value) {
        return value > Integer.MAX_VALUE / 2 ? Integer.MAX_VALUE : value * 2;
    }

    private static long safeLongDouble(long value) {
        return value > Long.MAX_VALUE / 2 ? Long.MAX_VALUE : value * 2;
    }

    private static int lowWatermark(int high) {
        return Math.max(0, high - high / 4);
    }

    private static long lowWatermark(long high) {
        return Math.max(0, high - high / 4);
    }

    private static boolean control(Object message) {
        if (!(message instanceof AmqpFrame frame)) return true;
        if (frame.type() == AmqpFrameType.HEARTBEAT) return true;
        if (frame.type() != AmqpFrameType.METHOD || frame.payloadSize() < 4) return false;
        if (frame.channel() == 0) return true;
        // basic.ack, basic.reject and basic.nack
        return frame.payloadUnsignedByte(0) == 0 && frame.payloadUnsignedByte(1) == 60
                && frame.payloadUnsignedByte(2) == 0
                && (frame.payloadUnsignedByte(3) == 80 || frame.payloadUnsignedByte(3) == 90
                || frame.payloadUnsignedByte(3) == 120);
    }

    private static long wireSize(Object message) {
        return message instanceof AmqpFrame frame ? frame.wireSize() : 8;
    }

    ChannelInboundHandlerAdapter guard(AmqpConnectionHandler handler) {
        return new Guard(handler);
    }

    /**
     * Wakes paused guards only when progress is possible: the releasing guard itself when
     * its local window reached the low watermark, and every paused guard once when the
     * global window crossed down to its low watermark. Broadcasting on every frame release
     * would schedule O(paused connections) tasks per released frame (a large message has
     * thousands of frames).
     */
    private void signalRelease(Guard releaser, boolean localLow) {
        if (pausedGuards.isEmpty()) return;
        boolean globalLow = count.get() <= globalDataLowFrames && bytes.get() <= globalDataLowBytes;
        if (releaser.paused && localLow && globalLow) {
            releaser.scheduleRecheck();
        }
        if (globalLow && globalWakePending.compareAndSet(true, false)) {
            // A concurrent forward can raise usage between the low-watermark read and the
            // CAS above. If that happened, restore the pending flag so the next return to
            // the low watermark broadcasts again instead of losing the wake-up.
            if (count.get() > globalDataLowFrames || bytes.get() > globalDataLowBytes) {
                globalWakePending.set(true);
            }
            for (Guard guard : pausedGuards) {
                guard.scheduleRecheck();
            }
        }
    }

    record Request(Object message, Runnable release) {
    }

    private record Pending(Object message, long size, boolean control) {
    }

    private final class Guard extends ChannelInboundHandlerAdapter {
        private final AmqpConnectionHandler handler;
        private final AtomicInteger localCount = new AtomicInteger();
        private final AtomicLong localBytes = new AtomicLong();
        private final ArrayDeque<Pending> deferred = new ArrayDeque<>();
        private final ArrayDeque<Pending> deferredControl = new ArrayDeque<>();
        private final Map<Integer, Integer> deferredContentByChannel = new HashMap<>();
        private final AtomicBoolean recheckQueued = new AtomicBoolean();
        /** Requests forwarded to the handler but not yet released by it. */
        private final Set<Request> inFlight = ConcurrentHashMap.newKeySet();
        private ChannelHandlerContext context;
        private volatile boolean paused;

        private Guard(AmqpConnectionHandler handler) {
            this.handler = handler;
        }

        @Override
        public void handlerAdded(ChannelHandlerContext context) {
            this.context = context;
        }

        @Override
        public void channelActive(ChannelHandlerContext context) throws Exception {
            // The connection handler runs on a bounded, rejectable executor. Start the
            // unauthenticated-connection deadline from this always-on I/O-thread guard so
            // losing its channelActive event cannot pin a connection slot forever.
            handler.ensureHandshakeTimeout(context);
            context.fireChannelActive();
        }

        @Override
        public void channelWritabilityChanged(ChannelHandlerContext context) throws Exception {
            // Deliver the resume through executeConnectionTask with its rejection/close
            // fallback. Letting Netty target the bounded handler directly could drop this
            // edge event and leave a ready consumer parked indefinitely.
            if (context.channel().isWritable()) {
                handler.requestWritabilityResume();
            }
        }

        @Override
        public void channelRead(ChannelHandlerContext context, Object message) {
            handler.noteInbound();
            long size = wireSize(message);
            boolean control = control(message);
            if (control) {
                // Settlements use their own reserved headroom and must not sit behind a
                // non-control command that is waiting for data capacity. Otherwise a
                // connection holding a deferred get/publish can keep its acks trapped:
                // broker backpressure waits for those acks, while the publisher waits for
                // backpressure to clear.
                //
                // Per-channel ordering still has to be preserved when a deferred content
                // frame belongs to the same channel: a settlement that overtakes the tail
                // of an incomplete publish reaches the handler while that channel is
                // awaiting content and tears the whole connection down as a 505 error.
                if (hasDeferredContent(frameChannel(message))) {
                    deferred.addLast(new Pending(message, size, true));
                    requestPause(true);
                    return;
                }
                if (!deferredControl.isEmpty() || !canForward(true, size)) {
                    deferredControl.addLast(new Pending(message, size, true));
                    requestPause(true);
                } else {
                    forward(message, size, true);
                    if (atOrAboveHigh()) requestPause(true);
                }
                return;
            }
            if (!deferred.isEmpty() || !deferredControl.isEmpty() || !canForward(false, size)) {
                deferData(new Pending(message, size, control));
                requestPause(true);
                return;
            }
            forward(message, size, control);
            if (atOrAboveHigh()) requestPause(true);
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) throws Exception {
            cleanup();
            context.fireChannelInactive();
        }

        @Override
        public void handlerRemoved(ChannelHandlerContext context) {
            cleanup();
        }

        private void cleanup() {
            if (paused) {
                paused = false;
                pausedGuards.remove(this);
                handler.requestAdmissionPause(false);
            }
            Pending pending;
            while ((pending = deferred.pollFirst()) != null) {
                ReferenceCountUtil.release(pending.message());
            }
            while ((pending = deferredControl.pollFirst()) != null) {
                ReferenceCountUtil.release(pending.message());
            }
            // Forwarded requests may never reach the handler if its bounded executor
            // rejected the task or the channel closed first; release their admission quota
            // on this I/O-thread cleanup path.
            for (Request request : inFlight.toArray(Request[]::new)) {
                request.release().run();
            }
            inFlight.clear();
            deferredContentByChannel.clear();
            recheckQueued.set(false);
        }

        private void deferData(Pending pending) {
            deferred.addLast(pending);
            if (contentFrame(pending.message())) {
                deferredContentByChannel.merge(frameChannel(pending.message()), 1, Integer::sum);
            }
        }

        private void forgetDeferredContent(Pending pending) {
            if (!contentFrame(pending.message())) return;
            int channel = frameChannel(pending.message());
            Integer remaining = deferredContentByChannel.get(channel);
            if (remaining == null || remaining <= 0) {
                throw new IllegalStateException("deferred content accounting underflow on channel " + channel);
            }
            if (remaining == 1) {
                deferredContentByChannel.remove(channel);
            } else {
                deferredContentByChannel.put(channel, remaining - 1);
            }
        }

        private boolean hasDeferredContent(int channel) {
            Integer count = deferredContentByChannel.get(channel);
            return count != null && count > 0;
        }

        private static boolean contentFrame(Object message) {
            if (!(message instanceof AmqpFrame frame)) return false;
            return frame.type() == AmqpFrameType.HEADER || frame.type() == AmqpFrameType.BODY;
        }

        private static int frameChannel(Object message) {
            return message instanceof AmqpFrame frame ? frame.channel() : 0;
        }

        private boolean canForward(boolean control, long size) {
            int local = localCount.get();
            long localByteCount = localBytes.get();
            int global = count.get();
            long globalByteCount = bytes.get();
            if (control) {
                return (long) local + 1 <= localControlFrames
                        && localByteCount + size <= localControlBytes
                        && (long) global + 1 <= globalControlFrames
                        && globalByteCount + size <= globalControlBytes;
            }
            return (long) local + 1 <= localDataHighFrames
                    && localByteCount + size <= localDataHighBytes
                    && (long) global + 1 <= globalDataHighFrames
                    && globalByteCount + size <= globalDataHighBytes;
        }

        private void forward(Object message, long size, boolean control) {
            localCount.incrementAndGet();
            localBytes.addAndGet(size);
            int globalCount = count.incrementAndGet();
            long globalBytes = bytes.addAndGet(size);
            if (globalCount > globalDataLowFrames || globalBytes > globalDataLowBytes) {
                // Record that a future return to the low watermark must broadcast a wake.
                // Setting this only when a guard pauses misses traffic that pushes global
                // usage into the (low, high) dead band while already-paused guards wait.
                globalWakePending.set(true);
            }
            AtomicBoolean released = new AtomicBoolean();
            Request[] holder = new Request[1];
            Runnable release = () -> {
                if (!released.compareAndSet(false, true)) {
                    return;
                }
                localBytes.addAndGet(-size);
                localCount.decrementAndGet();
                bytes.addAndGet(-size);
                count.decrementAndGet();
                Request request = holder[0];
                if (request != null) inFlight.remove(request);
                signalRelease(this, localCount.get() <= localDataLowFrames
                        && localBytes.get() <= localDataLowBytes);
            };
            Request request = new Request(message, release);
            holder[0] = request;
            inFlight.add(request);
            try {
                context.fireChannelRead(request);
            } catch (RuntimeException failure) {
                request.release().run();
                context.close();
                throw failure;
            }
        }

        private boolean atOrAboveHigh() {
            return localCount.get() >= localDataHighFrames
                    || localBytes.get() >= localDataHighBytes
                    || count.get() >= globalDataHighFrames
                    || bytes.get() >= globalDataHighBytes;
        }

        private boolean atOrBelowLow() {
            return localCount.get() <= localDataLowFrames
                    && localBytes.get() <= localDataLowBytes
                    && count.get() <= globalDataLowFrames
                    && bytes.get() <= globalDataLowBytes;
        }

        private void requestPause(boolean pause) {
            if (paused == pause) return;
            paused = pause;
            if (pause) {
                pausedGuards.add(this);
            } else {
                pausedGuards.remove(this);
            }
            handler.requestAdmissionPause(pause);
            // A release can race with the transition into the paused state. Recheck
            // once after registering so a low-watermark release is never missed.
            if (pause) scheduleRecheck();
        }

        private void scheduleRecheck() {
            ChannelHandlerContext current = context;
            if (current == null || !current.channel().isActive()) return;
            if (!recheckQueued.compareAndSet(false, true)) return;
            try {
                current.executor().execute(this::recheck);
            } catch (RejectedExecutionException stopping) {
                recheckQueued.set(false);
            }
        }

        private void recheck() {
            recheckQueued.set(false);
            ChannelHandlerContext current = context;
            if (current == null || !current.channel().isActive()) return;
            drainDeferred();
            if (!paused) {
                if (!deferred.isEmpty() || !deferredControl.isEmpty() || atOrAboveHigh()) {
                    requestPause(true);
                }
            } else if (deferred.isEmpty() && deferredControl.isEmpty() && atOrBelowLow()) {
                requestPause(false);
            }
        }

        private void drainDeferred() {
            while (!deferredControl.isEmpty()) {
                Pending next = deferredControl.peekFirst();
                if (!canForward(true, next.size())) break;
                deferredControl.removeFirst();
                forward(next.message(), next.size(), true);
            }
            while (!deferred.isEmpty()) {
                Pending next = deferred.peekFirst();
                if (!canForward(next.control(), next.size())) break;
                deferred.removeFirst();
                forgetDeferredContent(next);
                forward(next.message(), next.size(), next.control());
            }
        }
    }
}
