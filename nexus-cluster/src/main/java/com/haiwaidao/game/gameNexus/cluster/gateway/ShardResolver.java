package com.haiwaidao.game.gameNexus.cluster.gateway;

import com.haiwaidao.game.gameNexus.net.ws.WsSession;

/**
 * 决定一个请求发往哪个分片。默认发往玩家所在服的分片；跨服玩法可按协议号路由到跨服分片
 * （例如 msgId >= 1000000 → 跨服分组分片），跨服分片同样由 Logic 节点承载。
 */
@FunctionalInterface
public interface ShardResolver {

    int resolve(WsSession session, int msgId, int homeShard);

    ShardResolver HOME = (s, msgId, home) -> home;
}
