package com.haiwaidao.game.gameNexus.core.runtime.spi;

import com.haiwaidao.game.gameNexus.core.runtime.Player;

import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;

/**
 * 跨节点/跨服透明玩家指令投递 SPI：
 * 业务层只需按 (sid, playerId, cmd, payload) 投递，框架自动路由到目标分片所在 Logic 节点，
 * 并在目标玩家 Actor 内串行执行（离线时自动按需加载并标脏写回），彻底杜绝跨进程脏数据。
 */
public interface ClusterMessenger {

    /** 注册指令处理器（将在目标玩家 Actor 内执行）。 */
    void register(String cmd, BiConsumer<Player, byte[]> handler);

    /** 向目标区服的指定玩家投递指令（本节点直达 Actor，异节点经内部通道转发）。 */
    CompletableFuture<Void> tellPlayer(int sid, long playerId, String cmd, byte[] payload);
}
