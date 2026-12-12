package com.haiwaidao.game.gameNexus.core.runtime.spi;

/**
 * 分片归属查询（由集群层实现）。
 */
public interface OwnershipOracle {

    /** 本节点当前拥有该分片时返回 epoch，否则返回 -1。 */
    long ownedEpoch(int shardId);

    /** 运行时已完成分片释放（数据已写回、玩家已卸载），集群层据此清除/转移 owner。 */
    void released(int shardId, long epoch);

    /** 单机/测试用：认为本节点拥有所有分片。 */
    static OwnershipOracle ownsAll() {
        return new OwnershipOracle() {
            @Override
            public long ownedEpoch(int shardId) {
                return 1;
            }

            @Override
            public void released(int shardId, long epoch) {
            }
        };
    }
}
