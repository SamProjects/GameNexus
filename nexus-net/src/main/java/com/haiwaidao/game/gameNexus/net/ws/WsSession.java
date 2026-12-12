package com.haiwaidao.game.gameNexus.net.ws;

import com.haiwaidao.game.gameNexus.core.protocol.ClientPacket;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;

import java.net.InetSocketAddress;
import java.net.SocketAddress;

/**
 * 一个客户端 WebSocket 会话。绑定信息（玩家、服号、分片）由网关在认证后写入。
 */
public final class WsSession {

    private final long id;
    private final Channel channel;

    // 认证后绑定
    private volatile long playerId;
    private volatile int sid;
    private volatile int shardId;
    private volatile boolean authed;
    /** 是否已经向后端发送过业务请求（决定 FLAG_FIRST） */
    public volatile boolean forwarded;
    /** 认证进行中，防止重复登录包 */
    public volatile boolean authenticating;
    /** 本会话请求过的分片（本服 + 跨服），断开时逐一通知 */
    public final java.util.Set<Integer> touchedShards = java.util.concurrent.ConcurrentHashMap.newKeySet(2);

    // 限流（只在 IO 线程访问）
    long windowStart;
    int windowCount;

    WsSession(long id, Channel channel) {
        this.id = id;
        this.channel = channel;
    }

    public long id() {
        return id;
    }

    public long playerId() {
        return playerId;
    }

    public int sid() {
        return sid;
    }

    public int shardId() {
        return shardId;
    }

    public boolean authed() {
        return authed;
    }

    public void bind(long playerId, int sid, int shardId) {
        this.playerId = playerId;
        this.sid = sid;
        this.shardId = shardId;
        this.authed = true;
    }

    /** 合服映射变更后更新分片 */
    public void rebindShard(int shardId) {
        this.shardId = shardId;
    }

    public String remoteIp() {
        SocketAddress a = channel.remoteAddress();
        return a instanceof InetSocketAddress ia ? ia.getAddress().getHostAddress() : String.valueOf(a);
    }

    public boolean active() {
        return channel.isActive();
    }

    /**
     * 发送一个客户端包（线程安全）。写缓冲超过高水位（慢客户端/断网未感知）时直接断开，
     * 防止无限堆积在网关内存中。
     */
    public void send(int seq, int msgId, int code, byte[] body) {
        if (!channel.isActive()) {
            return;
        }
        if (!channel.isWritable()) {
            channel.close();
            return;
        }
        ByteBuf buf = ClientPacket.encode(channel.alloc(), seq, msgId, code, body);
        channel.writeAndFlush(new BinaryWebSocketFrame(buf), channel.voidPromise());
    }

    public void close() {
        channel.close();
    }

    @Override
    public String toString() {
        return "WsSession[" + id + ", player=" + playerId + ", sid=" + sid + "]";
    }
}
