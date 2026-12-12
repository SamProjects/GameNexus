package com.haiwaidao.game.gameNexus.net.internal;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.util.AttributeKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 把 Netty 事件桥接到 {@link FrameListener}，并处理 HELLO / PING。 */
final class FrameHandler extends SimpleChannelInboundHandler<InternalFrame> {

    private static final Logger log = LoggerFactory.getLogger(FrameHandler.class);
    static final AttributeKey<InternalConnection> CONN = AttributeKey.valueOf("nexus.conn");

    private final FrameListener listener;
    private final int selfNodeId;

    FrameHandler(FrameListener listener, int selfNodeId) {
        this.listener = listener;
        this.selfNodeId = selfNodeId;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        InternalConnection conn = new InternalConnection(ctx.channel());
        ctx.channel().attr(CONN).set(conn);
        conn.send(InternalFrame.hello(selfNodeId));
        // onConnected 在收到对端 HELLO（得知 peerNodeId）后回调
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        InternalConnection conn = ctx.channel().attr(CONN).get();
        if (conn != null) {
            listener.onDisconnected(conn);
        }
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, InternalFrame f) {
        InternalConnection conn = ctx.channel().attr(CONN).get();
        switch (f.type) {
            case InternalFrame.HELLO -> {
                conn.peerNodeId = f.gatewayId;
                listener.onConnected(conn);
            }
            case InternalFrame.PING -> {
            }
            default -> listener.onFrame(conn, f);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.warn("内部连接异常 {}: {}", ctx.channel().remoteAddress(), cause.toString());
        ctx.close();
    }
}
