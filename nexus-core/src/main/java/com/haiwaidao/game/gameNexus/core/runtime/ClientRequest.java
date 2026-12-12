package com.haiwaidao.game.gameNexus.core.runtime;

/**
 * 网关转发到 Logic 的一次客户端请求（body 为原始 protobuf 字节，网关不解析）。
 */
public record ClientRequest(int shardId, long playerId, int sid, int gatewayId, long sessionId,
                            int seq, int msgId, int flags, byte[] body) {

    /** 会话的第一个业务请求（新登录）；没有此标记却在新节点出现 = 迁移后的会话恢复 */
    public static final int FLAG_FIRST = 1;

    public boolean first() {
        return (flags & FLAG_FIRST) != 0;
    }
}
