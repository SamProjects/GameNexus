package com.haiwaidao.game.gameNexus.net.internal;

import io.netty.channel.Channel;

/**
 * 一条内部长连接。peerNodeId 在收到对端 HELLO 后确定（-1 = 未知）。
 */
public final class InternalConnection {

    private final Channel channel;
    volatile int peerNodeId = -1;

    InternalConnection(Channel channel) {
        this.channel = channel;
    }

    public int peerNodeId() {
        return peerNodeId;
    }

    public boolean active() {
        return channel.isActive();
    }

    /** 线程安全；连接不可用时返回 false（帧被丢弃）。 */
    public boolean send(InternalFrame frame) {
        if (!channel.isActive()) {
            return false;
        }
        channel.writeAndFlush(frame, channel.voidPromise());
        return true;
    }

    public void close() {
        channel.close();
    }

    @Override
    public String toString() {
        return "InternalConnection[peer=" + peerNodeId + ", " + channel.remoteAddress() + "]";
    }
}
