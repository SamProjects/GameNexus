package com.haiwaidao.game.gameNexus.cluster.gateway;

import com.haiwaidao.game.gameNexus.net.ws.WsSession;

/**
 * 网关登录认证（由游戏实现，Spring 下声明为 Bean）。在虚拟线程中调用，可阻塞。
 * 失败时返回 null 或抛出 GameException(错误码)。
 */
public interface AuthProvider {

    record AuthResult(long playerId, int sid) {
    }

    AuthResult authenticate(WsSession session, int msgId, byte[] body);
}
