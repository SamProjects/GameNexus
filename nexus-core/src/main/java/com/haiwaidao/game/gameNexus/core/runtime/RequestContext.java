package com.haiwaidao.game.gameNexus.core.runtime;

/**
 * 当前请求的上下文，可作为处理方法参数注入。
 */
public record RequestContext(int msgId, int seq, long playerId, int sid, int shardId,
                             int gatewayId, long sessionId, long receivedAtMillis) {

    static RequestContext of(ClientRequest r) {
        return new RequestContext(r.msgId(), r.seq(), r.playerId(), r.sid(), r.shardId(),
                r.gatewayId(), r.sessionId(), System.currentTimeMillis());
    }
}
