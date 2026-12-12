package com.haiwaidao.game.gameNexus.net.internal;

import io.netty.buffer.ByteBuf;

/**
 * 节点间内部帧。定长头 + 原始 body（客户端 protobuf 字节原样透传，网关不解析）。
 * <pre>
 * | len i32 | type i8 | flags i32 | reqId i64 | playerId i64 | sid i32 | shardId i32 | gatewayId i32 |
 * | sessionId i64 | seq i32 | msgId i32 | code i32 | epoch i64 | body ... |
 * </pre>
 */
public final class InternalFrame {

    /** 连接建立后的首帧：gatewayId 字段携带发送方 nodeId */
    public static final byte HELLO = 1;
    /** 网关 → Logic：客户端请求 */
    public static final byte REQUEST = 2;
    /** Logic → 网关：响应/推送到某会话 */
    public static final byte TO_SESSION = 3;
    /** Logic → 网关：分片不在本节点，原请求退回 */
    public static final byte MOVED = 4;
    /** 网关 → Logic：会话断开 */
    public static final byte SESSION_CLOSED = 5;
    /** Logic → 网关：踢下线 */
    public static final byte KICK = 6;
    /** 心跳 */
    public static final byte PING = 9;

    static final int HEAD = 1 + 4 + 8 + 8 + 4 + 4 + 4 + 8 + 4 + 4 + 4 + 8;
    public static final int MAX_FRAME = 4 * 1024 * 1024;
    private static final byte[] EMPTY = new byte[0];

    public byte type;
    public int flags;
    public long reqId;
    public long playerId;
    public int sid;
    public int shardId;
    public int gatewayId;
    public long sessionId;
    public int seq;
    public int msgId;
    public int code;
    public long epoch;
    public byte[] body = EMPTY;

    public InternalFrame() {
    }

    public InternalFrame(byte type) {
        this.type = type;
    }

    public static InternalFrame hello(int nodeId) {
        InternalFrame f = new InternalFrame(HELLO);
        f.gatewayId = nodeId;
        return f;
    }

    public void encode(ByteBuf out) {
        out.writeInt(HEAD + body.length);
        out.writeByte(type);
        out.writeInt(flags);
        out.writeLong(reqId);
        out.writeLong(playerId);
        out.writeInt(sid);
        out.writeInt(shardId);
        out.writeInt(gatewayId);
        out.writeLong(sessionId);
        out.writeInt(seq);
        out.writeInt(msgId);
        out.writeInt(code);
        out.writeLong(epoch);
        out.writeBytes(body);
    }

    /** in 已去掉长度前缀 */
    public static InternalFrame decode(ByteBuf in) {
        InternalFrame f = new InternalFrame();
        f.type = in.readByte();
        f.flags = in.readInt();
        f.reqId = in.readLong();
        f.playerId = in.readLong();
        f.sid = in.readInt();
        f.shardId = in.readInt();
        f.gatewayId = in.readInt();
        f.sessionId = in.readLong();
        f.seq = in.readInt();
        f.msgId = in.readInt();
        f.code = in.readInt();
        f.epoch = in.readLong();
        int n = in.readableBytes();
        if (n > 0) {
            f.body = new byte[n];
            in.readBytes(f.body);
        }
        return f;
    }

    @Override
    public String toString() {
        return "Frame{type=" + type + ", player=" + playerId + ", shard=" + shardId + ", gw=" + gatewayId
                + ", session=" + sessionId + ", seq=" + seq + ", msgId=" + msgId + ", code=" + code + "}";
    }
}
