package com.haiwaidao.game.gameNexus.cluster.logic;

import com.haiwaidao.game.gameNexus.cluster.ClusterStore;
import com.haiwaidao.game.gameNexus.cluster.NodeInfo;
import com.haiwaidao.game.gameNexus.cluster.ShardOwner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;

/**
 * 集群协调（只在持有 leader 租约的 Logic 节点上生效）：
 * <ol>
 *   <li>宕机回收：owner 节点已不在注册表 → 清除归属（下次请求按需在别处激活）；</li>
 *   <li>排空：draining 节点上的分片逐个迁往负载最低的节点；</li>
 *   <li>再平衡：最热与最冷节点负载差超过阈值时，迁移一个合适大小的分片。</li>
 * </ol>
 * 迁移只做“设置目标”，真正的释放与换主由 owner 节点完成（见 LogicNode#checkMigration）。
 */
public final class Coordinator {

    private static final Logger log = LoggerFactory.getLogger(Coordinator.class);

    /**
     * @param perShardWeight          每个激活分片折算的在线人数（分片固定开销）
     * @param maxConcurrentMigrations 同时进行的迁移上限
     * @param rebalance               是否开启自动再平衡
     * @param rebalanceMinDiff        最热与最冷节点负载分之差的最小阈值
     * @param rebalanceRatio          最热节点超过平均负载的比例阈值
     */
    public record Options(Duration leaderTtl, double perShardWeight, int maxConcurrentMigrations,
                          boolean rebalance, double rebalanceMinDiff, double rebalanceRatio) {
        public static Options defaults() {
            return new Options(Duration.ofSeconds(10), 2.0, 4, true, 300, 0.3);
        }
    }

    private final int selfId;
    private final ClusterStore store;
    private final Options opt;
    private boolean leader;

    public Coordinator(int selfId, ClusterStore store, Options opt) {
        this.selfId = selfId;
        this.store = store;
        this.opt = opt;
    }

    /**
     * 定时协调入口：先尝试续约/争抢 leader 租约，仅 leader 执行后续宕机回收、排空与再平衡。
     */
    public void tick() {
        boolean lead = store.tryLead(selfId, opt.leaderTtl());
        if (lead != leader) {
            leader = lead;
            log.info("节点 {} {} leader", selfId, lead ? "成为" : "不再是");
        }
        if (!lead) {
            return;
        }
        List<NodeInfo> nodes = store.nodes();
        Map<Integer, NodeInfo> logic = nodes.stream()
                .filter(n -> n.role() == NodeInfo.NodeRole.LOGIC)
                .collect(Collectors.toMap(NodeInfo::nodeId, n -> n));
        Map<Integer, ShardOwner> owners = store.owners();

        // 1. 宕机回收：节点心跳 TTL 过期后从注册表消失，清除其分片归属以便下次请求按需激活
        for (ShardOwner o : owners.values()) {
            if (o.owned() && !logic.containsKey(o.nodeId())) {
                if (store.evict(o.shardId(), o.nodeId(), o.epoch())) {
                    log.warn("节点 {} 已失联，回收分片 {}", o.nodeId(), o.shardId());
                }
            }
        }

        List<NodeInfo> targets = logic.values().stream().filter(n -> !n.draining()).toList();
        if (targets.isEmpty()) {
            return;
        }
        Map<Integer, Double> score = new HashMap<>();
        for (NodeInfo n : logic.values()) {
            score.put(n.nodeId(), n.score(opt.perShardWeight()));
        }
        long inFlight = owners.values().stream().filter(o -> o.owned() && o.migrating()).count();
        int budget = (int) (opt.maxConcurrentMigrations() - inFlight);

        // 2. 节点排空：将 draining 节点上的分片逐个指派给当前最冷节点，并即时累加预估负载避免扎堆
        for (ShardOwner o : owners.values()) {
            if (budget <= 0) {
                return;
            }
            NodeInfo owner = o.owned() ? logic.get(o.nodeId()) : null;
            if (owner == null || !owner.draining() || o.migrating()) {
                continue;
            }
            int target = coldest(targets, score);
            if (store.setMigration(o.shardId(), o.epoch(), target)) {
                int online = owner.shardOnline().getOrDefault(o.shardId(), 0);
                score.merge(target, online + opt.perShardWeight(), Double::sum);
                budget--;
                log.info("排空：分片 {} {} -> {}", o.shardId(), owner.nodeId(), target);
            }
        }

        // 3. 热点再平衡：无在途迁移时每轮最多迁 1 个分片，避免集群震荡
        if (!opt.rebalance() || budget <= 0 || targets.size() < 2 || inFlight > 0) {
            return;
        }
        NodeInfo hot = targets.stream().max(Comparator.comparingDouble(n -> score.get(n.nodeId()))).orElseThrow();
        int cold = coldest(targets, score);
        double hs = score.get(hot.nodeId());
        double cs = score.get(cold);
        double avg = targets.stream().mapToDouble(n -> score.get(n.nodeId())).average().orElse(0);
        if (hs - cs < opt.rebalanceMinDiff() || hs < avg * (1 + opt.rebalanceRatio())) {
            return;
        }
        // 选择负载不超过差值一半的最大分片，防止迁移后冷热反转
        double half = (hs - cs) / 2;
        hot.shardOnline().entrySet().stream()
                .filter(e -> e.getValue() + opt.perShardWeight() <= half)
                .max(Map.Entry.comparingByValue())
                .ifPresent(e -> {
                    ShardOwner o = owners.get(e.getKey());
                    if (o != null && o.nodeId() == hot.nodeId() && !o.migrating()
                            && store.setMigration(o.shardId(), o.epoch(), cold)) {
                        log.info("再平衡：分片 {}（在线 {}） {} -> {}", o.shardId(), e.getValue(), hot.nodeId(), cold);
                    }
                });
    }

    private static int coldest(List<NodeInfo> targets, Map<Integer, Double> score) {
        return targets.stream()
                .min(Comparator.<NodeInfo>comparingDouble(n -> score.get(n.nodeId())).thenComparingInt(NodeInfo::nodeId))
                .orElseThrow().nodeId();
    }

    /** 运维：手动迁移分片（任意节点均可调用，不要求是 leader）。 */
    public static boolean migrate(ClusterStore store, int shardId, int targetNodeId) {
        ShardOwner o = store.owner(shardId);
        if (o == null || !o.owned() || o.nodeId() == targetNodeId) {
            return false;
        }
        return store.setMigration(shardId, o.epoch(), targetNodeId);
    }
}
