package com.haiwaidao.game.gameNexus.core.runtime;

/** 玩家当前连接所在的网关与会话。 */
public record PlayerSession(int gatewayId, long sessionId) {
}
