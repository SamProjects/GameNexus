package com.haiwaidao.game.gameNexus.net.internal;

import com.haiwaidao.game.gameNexus.net.NettyLoops;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.timeout.IdleStateHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

/** 内部 TCP 服务端（Logic 节点监听，网关来连）。 */
public final class InternalServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(InternalServer.class);

    private final Channel channel;

    public InternalServer(NettyLoops loops, String host, int port, int selfNodeId, FrameListener listener) {
        ServerBootstrap b = new ServerBootstrap()
                .group(loops.boss(), loops.workers())
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 1024)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(new IdleStateHandler(90, 0, 0, TimeUnit.SECONDS));
                        InternalCodec.install(ch.pipeline());
                        ch.pipeline().addLast(new IdleCloser());
                        ch.pipeline().addLast(new FrameHandler(listener, selfNodeId));
                    }
                });
        this.channel = b.bind(host, port).syncUninterruptibly().channel();
        log.info("内部服务监听 {}", channel.localAddress());
    }

    public int port() {
        return ((InetSocketAddress) channel.localAddress()).getPort();
    }

    @Override
    public void close() {
        channel.close().syncUninterruptibly();
    }
}
