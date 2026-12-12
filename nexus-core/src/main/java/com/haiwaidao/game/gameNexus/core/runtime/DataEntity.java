package com.haiwaidao.game.gameNexus.core.runtime;

/**
 * 可持久化的数据组件（普通 POJO，需要无参构造）。玩家通过 {@code player.getAndMarkDirty(X.class)} 获取，
 * 分片通过 {@code shard.getAndMarkDirty(X.class)} 获取；取出即视为可能被修改，会在下次写回时保存。
 *
 * <p>一个组件 = 存储中的一条记录（ownerId + 组件名），建议按系统拆分，避免单条过大。</p>
 */
public interface DataEntity {
}
