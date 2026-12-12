package com.haiwaidao.game.gameNexus.boot;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * GameNexus 配置（前缀 gamenexus）。
 */
@ConfigurationProperties(prefix = "gamenexus")
public class NexusProperties {

    private final Node node = new Node();
    private final Protocol protocol = new Protocol();
    private final Cluster cluster = new Cluster();
    private final Gateway gateway = new Gateway();
    private final Logic logic = new Logic();
    private final Data data = new Data();
    private final ActorConfig actor = new ActorConfig();

    public Node getNode() { return node; }
    public Protocol getProtocol() { return protocol; }
    public Cluster getCluster() { return cluster; }
    public Gateway getGateway() { return gateway; }
    public Logic getLogic() { return logic; }
    public Data getData() { return data; }
    public ActorConfig getActor() { return actor; }

    public static class ActorConfig {
        /** DEV（开发模式，互锁/自等待直接抛错） / RELEASE（正式模式，柔和降级告警） */
        private com.haiwaidao.game.gameNexus.core.actor.ActorGuardMode guardMode =
                com.haiwaidao.game.gameNexus.core.actor.ActorGuardMode.RELEASE;
        /** 单条任务慢日志阈值（毫秒） */
        private long slowTaskThresholdMs = 200L;

        public com.haiwaidao.game.gameNexus.core.actor.ActorGuardMode getGuardMode() { return guardMode; }
        public void setGuardMode(com.haiwaidao.game.gameNexus.core.actor.ActorGuardMode guardMode) { this.guardMode = guardMode; }
        public long getSlowTaskThresholdMs() { return slowTaskThresholdMs; }
        public void setSlowTaskThresholdMs(long slowTaskThresholdMs) { this.slowTaskThresholdMs = slowTaskThresholdMs; }
    }

    public enum Role { GATEWAY, LOGIC, ALL }

    public static class Node {
        /** 全局唯一节点号（网关与 Logic 共用编号空间） */
        private int id = 1;
        /** gateway / logic / all（单进程开发模式） */
        private Role role = Role.ALL;
        /** 对其他节点公布的地址 */
        private String advertiseHost = "127.0.0.1";
        /** Netty IO 线程数（0 = CPU 核数 * 2） */
        private int ioThreads = 0;

        public int getId() { return id; }
        public void setId(int id) { this.id = id; }
        public Role getRole() { return role; }
        public void setRole(Role role) { this.role = role; }
        public String getAdvertiseHost() { return advertiseHost; }
        public void setAdvertiseHost(String advertiseHost) { this.advertiseHost = advertiseHost; }
        public int getIoThreads() { return ioThreads; }
        public void setIoThreads(int ioThreads) { this.ioThreads = ioThreads; }
    }

    public static class Protocol {
        /** 协议号枚举全名，如 com.example.proto.MsgId */
        private String idEnum;
        /** 消息类所在包（java_multiple_files=false 时填外部类全名 + "$"） */
        private List<String> messagePackages = new ArrayList<>();

        public String getIdEnum() { return idEnum; }
        public void setIdEnum(String idEnum) { this.idEnum = idEnum; }
        public List<String> getMessagePackages() { return messagePackages; }
        public void setMessagePackages(List<String> messagePackages) { this.messagePackages = messagePackages; }
    }

    public static class Cluster {
        /** local（单进程）/ redis */
        private String store = "local";
        private String redisUri = "redis://127.0.0.1:6379/0";
        /** Redis key 前缀，不同游戏/环境隔离 */
        private String namespace = "gn";
        private Duration nodeTtl = Duration.ofSeconds(10);

        public String getStore() { return store; }
        public void setStore(String store) { this.store = store; }
        public String getRedisUri() { return redisUri; }
        public void setRedisUri(String redisUri) { this.redisUri = redisUri; }
        public String getNamespace() { return namespace; }
        public void setNamespace(String namespace) { this.namespace = namespace; }
        public Duration getNodeTtl() { return nodeTtl; }
        public void setNodeTtl(Duration nodeTtl) { this.nodeTtl = nodeTtl; }
    }

    public static class Gateway {
        private String bindHost = "0.0.0.0";
        private int wsPort = 8000;
        private String wsPath = "/ws";
        private Set<Integer> loginMsgIds = Set.of();
        private int heartbeatMsgId = -1;
        private int maxPacketsPerSecond = 40;
        private int maxFrameBytes = 64 * 1024;
        private int readIdleSeconds = 60;
        private Duration pendingTimeout = Duration.ofSeconds(15);
        private int maxPendingPerShard = 5000;

        public String getBindHost() { return bindHost; }
        public void setBindHost(String bindHost) { this.bindHost = bindHost; }
        public int getWsPort() { return wsPort; }
        public void setWsPort(int wsPort) { this.wsPort = wsPort; }
        public String getWsPath() { return wsPath; }
        public void setWsPath(String wsPath) { this.wsPath = wsPath; }
        public Set<Integer> getLoginMsgIds() { return loginMsgIds; }
        public void setLoginMsgIds(Set<Integer> loginMsgIds) { this.loginMsgIds = loginMsgIds; }
        public int getHeartbeatMsgId() { return heartbeatMsgId; }
        public void setHeartbeatMsgId(int heartbeatMsgId) { this.heartbeatMsgId = heartbeatMsgId; }
        public int getMaxPacketsPerSecond() { return maxPacketsPerSecond; }
        public void setMaxPacketsPerSecond(int v) { this.maxPacketsPerSecond = v; }
        public int getMaxFrameBytes() { return maxFrameBytes; }
        public void setMaxFrameBytes(int maxFrameBytes) { this.maxFrameBytes = maxFrameBytes; }
        public int getReadIdleSeconds() { return readIdleSeconds; }
        public void setReadIdleSeconds(int readIdleSeconds) { this.readIdleSeconds = readIdleSeconds; }
        public Duration getPendingTimeout() { return pendingTimeout; }
        public void setPendingTimeout(Duration pendingTimeout) { this.pendingTimeout = pendingTimeout; }
        public int getMaxPendingPerShard() { return maxPendingPerShard; }
        public void setMaxPendingPerShard(int maxPendingPerShard) { this.maxPendingPerShard = maxPendingPerShard; }
    }

    public static class Logic {
        private String bindHost = "0.0.0.0";
        /** 内部端口（0 = 随机） */
        private int port = 9000;
        private int playerMailbox = 1024;
        private int shardMailbox = 8192;
        private Duration offlineGrace = Duration.ofMinutes(5);
        private Duration flushInterval = Duration.ofSeconds(60);
        private Duration idleShardTimeout = Duration.ofMinutes(10);
        private int maxOfflinePlayers = 20_000;
        private Duration tickInterval = Duration.ofSeconds(5);
        /** 每个激活分片折算的在线人数 */
        private double perShardWeight = 2.0;
        private boolean rebalance = true;
        private double rebalanceMinDiff = 300;
        private double rebalanceRatio = 0.3;
        private int maxConcurrentMigrations = 4;

        public String getBindHost() { return bindHost; }
        public void setBindHost(String bindHost) { this.bindHost = bindHost; }
        public int getPort() { return port; }
        public void setPort(int port) { this.port = port; }
        public int getPlayerMailbox() { return playerMailbox; }
        public void setPlayerMailbox(int playerMailbox) { this.playerMailbox = playerMailbox; }
        public int getShardMailbox() { return shardMailbox; }
        public void setShardMailbox(int shardMailbox) { this.shardMailbox = shardMailbox; }
        public Duration getOfflineGrace() { return offlineGrace; }
        public void setOfflineGrace(Duration offlineGrace) { this.offlineGrace = offlineGrace; }
        public Duration getFlushInterval() { return flushInterval; }
        public void setFlushInterval(Duration flushInterval) { this.flushInterval = flushInterval; }
        public Duration getIdleShardTimeout() { return idleShardTimeout; }
        public void setIdleShardTimeout(Duration idleShardTimeout) { this.idleShardTimeout = idleShardTimeout; }
        public int getMaxOfflinePlayers() { return maxOfflinePlayers; }
        public void setMaxOfflinePlayers(int maxOfflinePlayers) { this.maxOfflinePlayers = maxOfflinePlayers; }
        public Duration getTickInterval() { return tickInterval; }
        public void setTickInterval(Duration tickInterval) { this.tickInterval = tickInterval; }
        public double getPerShardWeight() { return perShardWeight; }
        public void setPerShardWeight(double perShardWeight) { this.perShardWeight = perShardWeight; }
        public boolean isRebalance() { return rebalance; }
        public void setRebalance(boolean rebalance) { this.rebalance = rebalance; }
        public double getRebalanceMinDiff() { return rebalanceMinDiff; }
        public void setRebalanceMinDiff(double rebalanceMinDiff) { this.rebalanceMinDiff = rebalanceMinDiff; }
        public double getRebalanceRatio() { return rebalanceRatio; }
        public void setRebalanceRatio(double rebalanceRatio) { this.rebalanceRatio = rebalanceRatio; }
        public int getMaxConcurrentMigrations() { return maxConcurrentMigrations; }
        public void setMaxConcurrentMigrations(int v) { this.maxConcurrentMigrations = v; }
    }

    public static class Data {
        /** memory / jdbc（jdbc 需要容器中有 DataSource） */
        private String store = "memory";
        private String table = "gn_component";
        /** 启动时自动建表时使用的 blob 类型 */
        private String blobType = "LONGBLOB";
        private boolean createTable = false;

        public String getStore() { return store; }
        public void setStore(String store) { this.store = store; }
        public String getTable() { return table; }
        public void setTable(String table) { this.table = table; }
        public String getBlobType() { return blobType; }
        public void setBlobType(String blobType) { this.blobType = blobType; }
        public boolean isCreateTable() { return createTable; }
        public void setCreateTable(boolean createTable) { this.createTable = createTable; }
    }
}
