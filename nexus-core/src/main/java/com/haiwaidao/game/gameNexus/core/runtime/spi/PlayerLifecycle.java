package com.haiwaidao.game.gameNexus.core.runtime.spi;

import com.haiwaidao.game.gameNexus.core.runtime.Player;

/**
 * 玩家生命周期钩子（Spring 下声明为 Bean 即自动生效）。全部在玩家 Actor 中调用。
 */
public interface PlayerLifecycle {

    /** 玩家对象在本节点创建后（组件按需懒加载）。 */
    default void onLoad(Player player) {
    }

    /**
     * 会话绑定到玩家。resumed=true 表示并非新登录，而是分片迁移/节点切换后
     * 同一会话在新节点上恢复（此时不要重复发放登录奖励等）。
     */
    default void onAttach(Player player, boolean resumed) {
    }

    /** 会话断开（玩家离线），玩家对象仍会保留一段宽限期。 */
    default void onDetach(Player player) {
    }

    /** 玩家对象即将从本节点卸载（离线超时、分片迁出）；之后会写回脏数据。 */
    default void onUnload(Player player) {
    }

    /** 脏组件成功落盘后回调（在玩家 Actor 内执行），可用于自动同步轻量索引等。 */
    default void onFlush(Player player, java.util.Set<Class<? extends com.haiwaidao.game.gameNexus.core.runtime.DataEntity>> flushedComponents) {
    }
}
