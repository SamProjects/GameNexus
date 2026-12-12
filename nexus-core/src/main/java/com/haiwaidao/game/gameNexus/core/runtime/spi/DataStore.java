package com.haiwaidao.game.gameNexus.core.runtime.spi;

import com.haiwaidao.game.gameNexus.core.runtime.DataEntity;

import java.util.Map;

/**
 * 组件持久化（由 nexus-data 实现）。ownerId：玩家为 playerId（正数），分片级数据为 -shardId。
 * 调用发生在所属 Actor 内，可阻塞。
 */
public interface DataStore {

    /** 读取组件；不存在返回 null。 */
    <T extends DataEntity> T load(long ownerId, Class<T> type);

    /**
     * 批量写入脏组件。(shardId, epoch) 为写入方持有的分片归属；
     * 若存储中同一分片记录的 epoch 更新（分片已被他人接管），抛出 {@link StaleEpochException} 且不写入。
     * shardId 不同（合服后分片变化）时不比较 epoch。
     */
    void save(long ownerId, int shardId, long epoch, Map<Class<? extends DataEntity>, DataEntity> dirty);

    class StaleEpochException extends RuntimeException {
        public StaleEpochException(String msg) {
            super(msg);
        }
    }
}
