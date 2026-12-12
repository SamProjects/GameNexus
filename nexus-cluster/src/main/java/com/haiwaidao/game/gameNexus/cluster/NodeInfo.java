package com.haiwaidao.game.gameNexus.cluster;

import java.util.HashMap;
import java.util.Map;

/**
 * 节点注册信息 + 负载快照（随心跳刷新）。
 *
 * @param port        Logic：内部 TCP 端口；Gateway：WebSocket 端口
 * @param shardOnline 本节点已激活分片 → 在线人数（供再平衡挑选迁移对象）
 */
public record NodeInfo(int nodeId, NodeRole role, String host, int port, boolean draining,
                       int online, int loadedPlayers, long heapUsedBytes, long updatedAt,
                       Map<Integer, Integer> shardOnline) {

    public enum NodeRole { GATEWAY, LOGIC, LOGIN }

    public NodeInfo {
        shardOnline = shardOnline == null ? Map.of() : Map.copyOf(shardOnline);
    }

    /** 负载分：在线人数为主，激活分片数为辅（空分片也有固定开销）。 */
    public double score(double perShardWeight) {
        return online + perShardWeight * shardOnline.size();
    }

    public String encode() {
        StringBuilder sb = new StringBuilder();
        sb.append(nodeId).append('|').append(role).append('|').append(host).append('|').append(port)
                .append('|').append(draining).append('|').append(online).append('|').append(loadedPlayers)
                .append('|').append(heapUsedBytes).append('|').append(updatedAt).append('|');
        boolean first = true;
        for (Map.Entry<Integer, Integer> e : shardOnline.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            sb.append(e.getKey()).append(':').append(e.getValue());
            first = false;
        }
        return sb.toString();
    }

    public static NodeInfo decode(String s) {
        String[] p = s.split("\\|", -1);
        Map<Integer, Integer> so = new HashMap<>();
        if (!p[9].isEmpty()) {
            for (String kv : p[9].split(",")) {
                int i = kv.indexOf(':');
                so.put(Integer.parseInt(kv.substring(0, i)), Integer.parseInt(kv.substring(i + 1)));
            }
        }
        return new NodeInfo(Integer.parseInt(p[0]), NodeRole.valueOf(p[1]), p[2], Integer.parseInt(p[3]),
                Boolean.parseBoolean(p[4]), Integer.parseInt(p[5]), Integer.parseInt(p[6]),
                Long.parseLong(p[7]), Long.parseLong(p[8]), so);
    }
}
