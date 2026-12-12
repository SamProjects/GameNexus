package com.haiwaidao.game.gameNexus.cluster;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 进程内集群存储：单机开发与集成测试使用（多个节点共享同一实例）。
 */
public final class LocalClusterStore implements ClusterStore {

    private final Map<Integer, NodeInfo> nodes = new HashMap<>();
    private final Map<Integer, Long> nodeExpire = new HashMap<>();
    private final Map<Integer, ShardOwner> shards = new HashMap<>();
    private final Map<Integer, Integer> sidMap = new HashMap<>();
    private final List<ChangeListener> listeners = new CopyOnWriteArrayList<>();
    private int leader = -1;
    private long leaderExpire;

    @Override
    public synchronized void heartbeat(NodeInfo node, Duration ttl) {
        nodes.put(node.nodeId(), node);
        nodeExpire.put(node.nodeId(), System.currentTimeMillis() + ttl.toMillis());
    }

    @Override
    public synchronized void unregister(int nodeId) {
        nodes.remove(nodeId);
        nodeExpire.remove(nodeId);
    }

    @Override
    public synchronized List<NodeInfo> nodes() {
        long now = System.currentTimeMillis();
        nodeExpire.entrySet().removeIf(e -> {
            if (e.getValue() < now) {
                nodes.remove(e.getKey());
                return true;
            }
            return false;
        });
        return List.copyOf(nodes.values());
    }

    @Override
    public synchronized ShardOwner owner(int shardId) {
        return shards.get(shardId);
    }

    @Override
    public synchronized Map<Integer, ShardOwner> owners() {
        return Map.copyOf(shards);
    }

    @Override
    public ShardOwner claim(int shardId, int nodeId) {
        ShardOwner n;
        synchronized (this) {
            ShardOwner cur = shards.get(shardId);
            if (cur != null && cur.owned()) {
                return null;
            }
            long epoch = cur == null ? 0 : cur.epoch();
            n = new ShardOwner(shardId, nodeId, epoch + 1, ShardOwner.NONE);
            shards.put(shardId, n);
        }
        fire(shardId);
        return n;
    }

    @Override
    public ShardOwner release(int shardId, int nodeId, long epoch) {
        ShardOwner n;
        synchronized (this) {
            ShardOwner cur = shards.get(shardId);
            if (cur == null || cur.nodeId() != nodeId || cur.epoch() != epoch) {
                return null;
            }
            n = new ShardOwner(shardId, cur.next(), epoch + 1, ShardOwner.NONE);
            shards.put(shardId, n);
        }
        fire(shardId);
        return n;
    }

    @Override
    public boolean setMigration(int shardId, long epoch, int targetNodeId) {
        synchronized (this) {
            ShardOwner cur = shards.get(shardId);
            if (cur == null || cur.epoch() != epoch || cur.migrating() || !cur.owned()) {
                return false;
            }
            shards.put(shardId, new ShardOwner(shardId, cur.nodeId(), epoch, targetNodeId));
        }
        fire(shardId);
        return true;
    }

    @Override
    public boolean evict(int shardId, int deadNodeId, long epoch) {
        synchronized (this) {
            ShardOwner cur = shards.get(shardId);
            if (cur == null || cur.nodeId() != deadNodeId || cur.epoch() != epoch) {
                return false;
            }
            shards.put(shardId, new ShardOwner(shardId, ShardOwner.NONE, epoch + 1, ShardOwner.NONE));
        }
        fire(shardId);
        return true;
    }

    @Override
    public synchronized Map<Integer, Integer> sidMapping() {
        return Map.copyOf(sidMap);
    }

    @Override
    public void mapSid(int sid, int shardId) {
        synchronized (this) {
            sidMap.put(sid, shardId);
        }
        fire(SID_MAPPING_CHANGED);
    }

    @Override
    public synchronized boolean tryLead(int nodeId, Duration ttl) {
        long now = System.currentTimeMillis();
        if (leader == nodeId || leader == -1 || leaderExpire < now) {
            leader = nodeId;
            leaderExpire = now + ttl.toMillis();
            return true;
        }
        return false;
    }

    @Override
    public void subscribe(ChangeListener listener) {
        listeners.add(listener);
    }

    private void fire(int shardId) {
        for (ChangeListener l : listeners) {
            try {
                l.onChange(shardId);
            } catch (Throwable e) {
                org.slf4j.LoggerFactory.getLogger(LocalClusterStore.class).warn("集群变更回调异常: {}", e.toString());
            }
        }
    }
}
