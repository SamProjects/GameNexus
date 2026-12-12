package com.haiwaidao.game.gameNexus.net.ws;

import com.haiwaidao.game.gameNexus.core.error.FrameworkErrors;
import com.haiwaidao.game.gameNexus.core.protocol.ClientPacket;
import com.haiwaidao.game.gameNexus.net.NettyLoops;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.AttributeKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 面向客户端的 WebSocket 服务（二进制帧，一帧一个或多个 16 字节头的客户端包）。
 */
public final class WsServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WsServer.class);
    private static final AttributeKey<WsSession> SESSION = AttributeKey.valueOf("nexus.ws");

    public record Options(String host, int port, String path, int maxFrameBytes, int readIdleSeconds,
                          int maxPacketsPerSecond, int writeLowWater, int writeHighWater) {
        public static Options defaults(int port) {
            return new Options("0.0.0.0", port, "/ws", 64 * 1024, 60, 40, 64 * 1024, 512 * 1024);
        }
    }

    private final Channel channel;
    private final AtomicLong ids = new AtomicLong();

    public WsServer(NettyLoops loops, Options opt, WsListener listener) {
        ServerBootstrap b = new ServerBootstrap()
                .group(loops.boss(), loops.workers())
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 4096)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK,
                        new WriteBufferWaterMark(opt.writeLowWater(), opt.writeHighWater()))
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline()
                                .addLast(new IdleStateHandler(opt.readIdleSeconds(), 0, 0, TimeUnit.SECONDS))
                                .addLast(new HttpServerCodec())
                                .addLast(new HttpObjectAggregator(8192))
                                .addLast(new WebSocketServerProtocolHandler(opt.path(), null, true, opt.maxFrameBytes()))
                                .addLast(new Handler(listener, opt));
                    }
                });
        this.channel = b.bind(opt.host(), opt.port()).syncUninterruptibly().channel();
        log.info("WebSocket 监听 {}{}", channel.localAddress(), opt.path());
    }

    public int port() {
        return ((InetSocketAddress) channel.localAddress()).getPort();
    }

    @Override
    public void close() {
        channel.close().syncUninterruptibly();
    }

    private final class Handler extends SimpleChannelInboundHandler<WebSocketFrame> {
        private final WsListener listener;
        private final Options opt;

        Handler(WsListener listener, Options opt) {
            this.listener = listener;
            this.opt = opt;
        }

        @Override
        public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
            if (evt instanceof WebSocketServerProtocolHandler.HandshakeComplete) {
                WsSession s = new WsSession(ids.incrementAndGet(), ctx.channel());
                ctx.channel().attr(SESSION).set(s);
                listener.onOpen(s);
            } else if (evt instanceof IdleStateEvent) {
                ctx.close();
            } else {
                super.userEventTriggered(ctx, evt);
            }
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, WebSocketFrame frame) {
            WsSession s = ctx.channel().attr(SESSION).get();
            if (s == null || !(frame instanceof BinaryWebSocketFrame)) {
                return;
            }
            ByteBuf in = frame.content();
            while (in.readableBytes() >= ClientPacket.HEAD_SIZE) {
                int total = in.readInt();
                int seq = in.readInt();
                int msgId = in.readInt();
                in.readInt(); // code，客户端恒为 0
                int len = total - ClientPacket.HEAD_SIZE;
                if (len < 0 || len > in.readableBytes()) {
                    log.warn("非法客户端包 {} total={}", s, total);
                    ctx.close();
                    return;
                }
                if (!allow(s)) {
                    in.skipBytes(len);
                    s.send(seq, msgId, FrameworkErrors.RATE_LIMITED, null);
                    continue;
                }
                byte[] body = new byte[len];
                in.readBytes(body);
                listener.onPacket(s, seq, msgId, body);
            }
        }

        private boolean allow(WsSession s) {
            long now = System.currentTimeMillis();
            if (now - s.windowStart >= 1000) {
                s.windowStart = now;
                s.windowCount = 0;
            }
            return ++s.windowCount <= opt.maxPacketsPerSecond();
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            WsSession s = ctx.channel().attr(SESSION).get();
            if (s != null) {
                listener.onClose(s);
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.debug("ws 异常 {}: {}", ctx.channel().remoteAddress(), cause.toString());
            ctx.close();
        }
    }
}
