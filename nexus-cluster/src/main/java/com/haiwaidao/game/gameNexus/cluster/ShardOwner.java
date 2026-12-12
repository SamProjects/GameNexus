package com.haiwaidao.game.gameNexus.cluster;

/**
 * 分片表的一行。
 *
 * @param nodeId 当前 owner，-1 = 未激活（无人承载）
 * @param epoch  单调递增，每次换主 +1；写库以此防脑裂
 * @param next   迁移目标节点，-1 = 无迁移；owner 看到后释放分片，释放时 owner 直接切换为 next
 */
public record ShardOwner(int shardId, int nodeId, long epoch, int next) {

    public static final int NONE = -1;

    public boolean owned() {
        return nodeId != NONE;
    }

    public boolean migrating() {
        return next != NONE;
    }

    public String encode() {
        return nodeId + "|" + epoch + "|" + next;
    }

    public static ShardOwner decode(int shardId, String s) {
        String[] p = s.split("\\|");
        return new ShardOwner(shardId, Integer.parseInt(p[0]), Long.parseLong(p[1]), Integer.parseInt(p[2]));
    }
}
