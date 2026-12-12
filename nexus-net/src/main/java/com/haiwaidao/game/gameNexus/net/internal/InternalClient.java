package com.haiwaidao.game.gameNexus.net.internal;

import com.haiwaidao.game.gameNexus.net.NettyLoops;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.timeout.IdleStateHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * 到某个 Logic 节点的内部长连接，断线自动重连（直到 {@link #close()}）。
 */
public final class InternalClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(InternalClient.class);

    private final Bootstrap bootstrap;
    private final String host;
    private final int port;
    private volatile Channel channel;
    private volatile boolean closed;

    public InternalClient(NettyLoops loops, String host, int port, int selfNodeId, FrameListener listener) {
        this.host = host;
        this.port = port;
        this.bootstrap = new Bootstrap()
                .group(loops.workers())
                .channel(NioSocketChannel.class)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 3000)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(new IdleStateHandler(90, 30, 0, TimeUnit.SECONDS));
                        InternalCodec.install(ch.pipeline());
                        ch.pipeline().addLast(new IdleCloser());
                        ch.pipeline().addLast(new FrameHandler(listener, selfNodeId));
                    }
                });
        connect();
    }

    private void connect() {
        if (closed) {
            return;
        }
        bootstrap.connect(host, port).addListener(f -> {
            if (f.isSuccess()) {
                Channel ch = ((io.netty.channel.ChannelFuture) f).channel();
                channel = ch;
                ch.closeFuture().addListener(cf -> scheduleReconnect());
            } else {
                log.warn("连接 {}:{} 失败，稍后重试: {}", host, port, f.cause().toString());
                scheduleReconnect();
            }
        });
    }

    private void scheduleReconnect() {
        if (!closed) {
            bootstrap.config().group().schedule(this::connect, 1, TimeUnit.SECONDS);
        }
    }

    /** 当前连接（可能为 null 或不可用）。 */
    public InternalConnection connection() {
        Channel ch = channel;
        return ch == null ? null : ch.attr(FrameHandler.CONN).get();
    }

    public boolean send(InternalFrame f) {
        InternalConnection c = connection();
        return c != null && c.send(f);
    }

    @Override
    public void close() {
        closed = true;
        Channel ch = channel;
        if (ch != null) {
            ch.close();
        }
    }
}
