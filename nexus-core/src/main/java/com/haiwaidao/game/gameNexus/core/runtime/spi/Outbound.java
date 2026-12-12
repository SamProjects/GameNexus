package com.haiwaidao.game.gameNexus.core.runtime.spi;

import com.haiwaidao.game.gameNexus.core.runtime.ClientRequest;

/**
 * Logic → Gateway 的出站通道（由传输层实现，必须线程安全）。
 */
public interface Outbound {

    /** 发送响应（seq = 请求 seq）或推送（seq = 0）到某网关上的某会话。 */
    void send(int gatewayId, long sessionId, int seq, int msgId, int code, byte[] body);

    /** 本节点已不再拥有该请求的分片：原包退回网关，由网关等待分片表更新后重放。 */
    void moved(ClientRequest request);

    /** 断开会话（顶号、封禁等）。 */
    void kick(int gatewayId, long sessionId, int reason);
}
