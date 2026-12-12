package com.haiwaidao.game.gameNexus.core.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;

/**
 * 客户端包格式（大端）：
 * <pre>
 * | totalLen u32 | seq u32 | msgId u32 | code u32 | protobuf body ... |
 * </pre>
 * totalLen 包含 16 字节包头。
 */
public final class ClientPacket {

    public static final int HEAD_SIZE = 16;

    private ClientPacket() {
    }

    public static ByteBuf encode(ByteBufAllocator alloc, int seq, int msgId, int code, byte[] body) {
        int bodyLen = body == null ? 0 : body.length;
        ByteBuf buf = alloc.buffer(HEAD_SIZE + bodyLen);
        buf.writeInt(HEAD_SIZE + bodyLen);
        buf.writeInt(seq);
        buf.writeInt(msgId);
        buf.writeInt(code);
        if (bodyLen > 0) {
            buf.writeBytes(body);
        }
        return buf;
    }
}
