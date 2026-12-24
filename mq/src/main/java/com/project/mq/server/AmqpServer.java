package com.project.mq.server;

import com.project.mq.protocol.AmqpFrameDecoder;
import com.project.mq.protocol.AmqpFrameEncoder;
import com.project.mq.protocol.AmqpProtocolHeaderDecoder;
import com.project.mq.storage.LogStore;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.IoHandlerFactory;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollIoHandler;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Netty host for the T02 AMQP handshake and channel-control subset.
 *
 * <p>Starts with the Spring application and stops with its context. The transport uses
 * Linux epoll when Netty's native library is available and NIO otherwise. The listening
 * port may be {@code 0} (for example in tests), after which {@link #boundPort()} reports
 * the actual assigned port. Accepted sockets beyond {@code mq.amqp.max-connections}
 * are closed before any AMQP handler is installed.</p>
 */
@Component
public class AmqpServer implements SmartLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(AmqpServer.class);

    private final AmqpServerProperties properties;
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private final AtomicInteger activeConnections = new AtomicInteger();
    private volatile Channel serverChannel;
    private volatile LogStore logStore;
    private volatile AmqpBroker broker;
    private volatile ScheduledExecutorService memoryMonitor;
    private volatile boolean running;

    public AmqpServer(AmqpServerProperties properties) {
        this.properties = Objects.requireNonNull(properties, "properties");
        properties.validate();
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        properties.validate();
        IoHandlerFactory ioHandlerFactory = Epoll.isAvailable()
                ? EpollIoHandler.newFactory() : NioIoHandler.newFactory();
        Class<? extends io.netty.channel.ServerChannel> serverChannelClass = Epoll.isAvailable()
                ? EpollServerSocketChannel.class : NioServerSocketChannel.class;

        bossGroup = new MultiThreadIoEventLoopGroup(1,
                new DefaultThreadFactory("mq-amqp-boss"), ioHandlerFactory);
        workerGroup = new MultiThreadIoEventLoopGroup(1,
                new DefaultThreadFactory("mq-amqp-worker"), ioHandlerFactory);
        LogStore openedLogStore = null;
        try {
            if (properties.getStorageDirectory() != null) {
                try {
                    openedLogStore = new LogStore(properties.getStorageDirectory(), properties.logConfig());
                } catch (IOException failure) {
                    throw new IllegalStateException("cannot open AMQP storage directory "
                            + properties.getStorageDirectory(), failure);
                }
            }
            AmqpBroker newBroker = new AmqpBroker(properties, openedLogStore);
            ServerBootstrap bootstrap = new ServerBootstrap()
                    .group(bossGroup, workerGroup)
                    .channel(serverChannelClass)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel channel) {
                            if (activeConnections.incrementAndGet() > properties.getMaxConnections()) {
                                activeConnections.decrementAndGet();
                                LOG.debug("rejecting connection from {}: max-connections={} reached",
                                        channel.remoteAddress(), properties.getMaxConnections());
                                channel.close();
                                return;
                            }
                            channel.closeFuture().addListener(
                                    ignored -> activeConnections.decrementAndGet());
                            channel.pipeline()
                                    .addLast("protocolHeaderDecoder", new AmqpProtocolHeaderDecoder())
                                    .addLast("frameDecoder", new AmqpFrameDecoder(properties.getFrameMax()))
                                    .addLast("frameEncoder", new AmqpFrameEncoder(properties.getFrameMax()))
                                    .addLast("connectionHandler",
                                            new AmqpConnectionHandler(properties, System::nanoTime, newBroker));
                        }
                    });
            ChannelFuture bind = bootstrap.bind(properties.getHost(), properties.getPort())
                    .awaitUninterruptibly();
            if (!bind.isSuccess()) {
                throw new IllegalStateException("AMQP server could not bind " + properties.getHost()
                        + ":" + properties.getPort(), bind.cause());
            }
            serverChannel = bind.channel();
            logStore = openedLogStore;
            broker = newBroker;
            running = true;
            startMemoryMonitor(newBroker);
            LOG.info("AMQP server listening on {} (transport={})",
                    serverChannel.localAddress(), serverChannel.getClass().getSimpleName());
        } catch (RuntimeException failure) {
            running = false;
            stopMemoryMonitor();
            Channel bound = serverChannel;
            serverChannel = null;
            if (bound != null) {
                bound.close().awaitUninterruptibly();
            }
            broker = null;
            logStore = null;
            closeLogStore(openedLogStore, failure);
            shutdownEventLoops();
            throw failure;
        }
    }

    @Override
    public synchronized void stop() {
        if (!running && serverChannel == null) {
            return;
        }
        running = false;
        Channel listening = serverChannel;
        serverChannel = null;
        stopMemoryMonitor();
        if (listening != null) {
            listening.close().awaitUninterruptibly();
        }
        shutdownEventLoops();
        LogStore store = logStore;
        logStore = null;
        broker = null;
        if (store != null) {
            try {
                store.close();
            } catch (IOException failure) {
                LOG.warn("failed to close AMQP queue logs cleanly", failure);
            }
        }
        LOG.info("AMQP server stopped");
    }

    private static void closeLogStore(LogStore store, RuntimeException failure) {
        if (store == null) {
            return;
        }
        try {
            store.close();
        } catch (IOException closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }

    private void shutdownEventLoops() {
        EventLoopGroup worker = workerGroup;
        EventLoopGroup boss = bossGroup;
        workerGroup = null;
        bossGroup = null;
        if (worker != null) {
            worker.shutdownGracefully(0, 2, TimeUnit.SECONDS).awaitUninterruptibly();
        }
        if (boss != null) {
            boss.shutdownGracefully(0, 2, TimeUnit.SECONDS).awaitUninterruptibly();
        }
    }

    private void startMemoryMonitor(AmqpBroker monitored) {
        Duration interval = properties.getMemoryMonitorInterval();
        long nanos = interval.toNanos();
        if (nanos == 0) {
            return;
        }
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "mq-memory-monitor");
            thread.setDaemon(true);
            return thread;
        });
        memoryMonitor = executor;
        try {
            executor.scheduleAtFixedRate(() -> {
                try {
                    LOG.info("MQ_MEMORY_SAMPLE {}", monitored.resourceSnapshot().logLine());
                } catch (RuntimeException failure) {
                    LOG.warn("failed to sample broker memory", failure);
                }
            }, nanos, nanos, TimeUnit.NANOSECONDS);
        } catch (RuntimeException failure) {
            executor.shutdownNow();
            memoryMonitor = null;
            throw failure;
        }
    }

    private void stopMemoryMonitor() {
        ScheduledExecutorService active = memoryMonitor;
        memoryMonitor = null;
        if (active == null) {
            return;
        }
        active.shutdownNow();
        try {
            if (!active.awaitTermination(1, TimeUnit.SECONDS)) {
                LOG.warn("memory monitor did not stop within one second");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Live and peak T09 resource gauges for monitoring and acceptance tests. Call while
     * the server is running; the returned record is a consistent immutable snapshot.
     */
    public BrokerResourceSnapshot resourceSnapshot() {
        AmqpBroker active = broker;
        if (!running || active == null) {
            throw new IllegalStateException("AMQP server is not running");
        }
        return active.resourceSnapshot();
    }

    /** The actual bound port, useful when {@code mq.amqp.port=0}. */
    public int boundPort() {
        Channel channel = serverChannel;
        if (!running || channel == null) {
            throw new IllegalStateException("AMQP server is not running");
        }
        return ((InetSocketAddress) channel.localAddress()).getPort();
    }

    /** Concrete server-channel class, showing epoll versus NIO selection. */
    public String transportName() {
        Channel channel = serverChannel;
        if (!running || channel == null) {
            throw new IllegalStateException("AMQP server is not running");
        }
        return channel.getClass().getName();
    }

    /** Number of admitted TCP connections whose close has not yet been observed. */
    public int activeConnections() {
        return activeConnections.get();
    }

    @Override
    public void stop(Runnable callback) {
        stop();
        callback.run();
    }

    @Override
    public boolean isRunning() {
        Channel channel = serverChannel;
        return running && channel != null && channel.isActive();
    }

    @Override
    public boolean isAutoStartup() {
        return true;
    }

    @Override
    public int getPhase() {
        return 0;
    }
}
