package com.haiwaidao.game.gameNexus.cluster;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * 集群元数据存储（生产：Redis；测试/单机：内存）。所有修改分片表的操作都是 CAS。
 */
public interface ClusterStore extends AutoCloseable {

    // ---------------------------------------------------------------- 节点

    /** 注册或刷新节点（带 TTL，过期即视为宕机）。 */
    void heartbeat(NodeInfo node, Duration ttl);

    void unregister(int nodeId);

    List<NodeInfo> nodes();

    // ---------------------------------------------------------------- 分片表

    ShardOwner owner(int shardId);

    /** 全量分片表（只含有过记录的分片）。 */
    Map<Integer, ShardOwner> owners();

    /** 未激活的分片由 nodeId 认领：要求当前无 owner；成功返回新行（epoch+1），否则返回 null。 */
    ShardOwner claim(int shardId, int nodeId);

    /**
     * owner 释放分片：要求 owner==nodeId 且 epoch 匹配。有迁移目标时直接把 owner 切换给目标，
     * 否则变为未激活。epoch+1。返回新行，CAS 失败返回 null。
     */
    ShardOwner release(int shardId, int nodeId, long epoch);

    /** Leader 设置迁移目标（要求 epoch 匹配且当前无迁移）。 */
    boolean setMigration(int shardId, long epoch, int targetNodeId);

    /** Leader 清除宕机节点的归属（要求 owner/epoch 匹配）。 */
    boolean evict(int shardId, int deadNodeId, long epoch);

    // ---------------------------------------------------------------- sid → 分片（合服）

    /** 映射表中没有的 sid，分片号等于 sid。 */
    Map<Integer, Integer> sidMapping();

    void mapSid(int sid, int shardId);

    // ---------------------------------------------------------------- 选主

    /** 获取或续期 leader 租约。 */
    boolean tryLead(int nodeId, Duration ttl);

    // ---------------------------------------------------------------- 通知

    /** 订阅变更：shardId >= 0 为单个分片变更，-1 为 sid 映射变更。 */
    void subscribe(ChangeListener listener);

    interface ChangeListener {
        void onChange(int shardId);
    }

    int SID_MAPPING_CHANGED = -1;

    @Override
    default void close() {
    }
}
