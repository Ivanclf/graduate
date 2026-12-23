package com.project.mq;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollIoHandler;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.socket.SocketChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.net.InetSocketAddress;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T00 的 Linux 基线检查：不仅确认 epoll 类可加载，还实际用原生传输绑定一个本地端口。
 */
@EnabledOnOs(OS.LINUX)
class NettyEpollSmokeTest {

    @Test
    void epollNativeTransportLoadsAndBindsLoopback() throws Exception {
        assertTrue(Epoll.isAvailable(),
                () -> "netty-transport-native-epoll 不可用: " + Epoll.unavailabilityCause());

        EventLoopGroup boss = new MultiThreadIoEventLoopGroup(1, EpollIoHandler.newFactory());
        EventLoopGroup worker = new MultiThreadIoEventLoopGroup(1, EpollIoHandler.newFactory());
        try {
            Channel server = new ServerBootstrap()
                    .group(boss, worker)
                    .channel(EpollServerSocketChannel.class)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel channel) {
                            // 基线检查只验证原生传输的绑定与关闭，不处理业务数据。
                        }
                    })
                    .bind("127.0.0.1", 0)
                    .sync()
                    .channel();
            try {
                InetSocketAddress address = (InetSocketAddress) server.localAddress();
                assertTrue(address.getPort() > 0);
                System.out.println("Epoll.isAvailable()=" + Epoll.isAvailable());
                System.out.println("Epoll implementation version="
                        + Epoll.class.getPackage().getImplementationVersion());
                System.out.println("Epoll server channel=" + server.getClass().getName());
                System.out.println("Epoll bound localAddress=" + address);
            } finally {
                server.close().sync();
            }
        } finally {
            boss.shutdownGracefully().sync();
            worker.shutdownGracefully().sync();
        }
    }
}
