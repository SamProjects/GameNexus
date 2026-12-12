package com.haiwaidao.game.gameNexus.cluster;

import java.util.Collection;
import java.util.Comparator;

/** 新分片的落点选择：负载分最低的可用 Logic 节点。 */
public final class Placement {

    private Placement() {
    }

    /** 无可用节点返回 -1。 */
    public static int pick(Collection<NodeInfo> nodes, double perShardWeight) {
        return nodes.stream()
                .filter(n -> n.role() == NodeInfo.NodeRole.LOGIC && !n.draining())
                .min(Comparator.<NodeInfo>comparingDouble(n -> n.score(perShardWeight)).thenComparingInt(NodeInfo::nodeId))
                .map(NodeInfo::nodeId)
                .orElse(-1);
    }
}
