package com.haiwaidao.game.gameNexus.cluster.logic;

import com.haiwaidao.game.gameNexus.cluster.*;
import com.haiwaidao.game.gameNexus.core.actor.Actor;
import com.haiwaidao.game.gameNexus.core.runtime.ClientRequest;
import com.haiwaidao.game.gameNexus.core.runtime.LogicRuntime;
import com.haiwaidao.game.gameNexus.core.runtime.spi.Outbound;
import com.haiwaidao.game.gameNexus.core.runtime.spi.OwnershipOracle;
import com.haiwaidao.game.gameNexus.net.NettyLoops;
import com.haiwaidao.game.gameNexus.net.internal.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.*;

/**
 * 集群中的 Logic 节点：监听内部端口接收网关请求、上报负载、响应迁移指令、参与选主协调。
 */
public final class LogicNode implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LogicNode.class);

    public record Options(int nodeId, String bindHost, String advertiseHost, int port,
                          Duration heartbeat, Duration nodeTtl, Coordinator.Options coordinator) {
        public static Options defaults(int nodeId, int port) {
            return new Options(nodeId, "0.0.0.0", "127.0.0.1", port, Duration.ofSeconds(2),
                    Duration.ofSeconds(10), Coordinator.Options.defaults());
        }
    }

    private final Options opt;
    private final LogicRuntime runtime;
    private final ClusterStore store;
    private final ShardDirectory directory;
    private final InternalServer server;
    private final Coordinator coordinator;
    private final ConcurrentHashMap<Integer, InternalConnection> gateways = new ConcurrentHashMap<>();
    private final ExecutorService activationExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final Actor activation = new Actor("activation", 100_000, activationExecutor);
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "nexus-logic-node");
        t.setDaemon(true);
        return t;
    });
    private final Map<Integer, Long> migrating = new ConcurrentHashMap<>();
    private volatile boolean draining;

    public LogicNode(Options opt, LogicRuntime runtime, ClusterStore store, NettyLoops loops) {
        this.opt = opt;
        this.runtime = runtime;
        this.store = store;
        this.directory = new ShardDirectory(store, 5000);
        this.coordinator = new Coordinator(opt.nodeId(), store, opt.coordinator());
        runtime.bind(new NodeOutbound(), new NodeOracle());
        this.server = new InternalServer(loops, opt.bindHost(), opt.port(), opt.nodeId(), new Listener());
        directory.onShardChanged(this::checkMigration);
        runtime.start();
        heartbeat();
        long hb = opt.heartbeat().toMillis();
        timer.scheduleWithFixedDelay(this::periodic, hb, hb, TimeUnit.MILLISECONDS);
        log.info("Logic 节点 {} 就绪，内部端口 {}", opt.nodeId(), server.port());
    }

    public int port() {
        return server.port();
    }

    public LogicRuntime runtime() {
        return runtime;
    }

    public ShardDirectory directory() {
        return directory;
    }

    /** 排空本节点：Leader 会把本节点的分片逐个迁走，完成后可安全下线。 */
    public void drain(boolean on) {
        this.draining = on;
        heartbeat();
        log.info("节点 {} draining={}", opt.nodeId(), on);
    }

    public boolean drained() {
        return runtime.activeShards().isEmpty();
    }

    private void periodic() {
        try {
            heartbeat();
            coordinator.tick();
            // 兜底：扫描本节点被标记迁移的分片（防止漏掉通知）
            for (ShardOwner o : directory.snapshot().values()) {
                checkMigration(o);
            }
        } catch (Throwable e) {
            log.warn("Logic 节点周期任务异常: {}", e.toString());
        }
    }

    private void heartbeat() {
        Map<Integer, Integer> so = new HashMap<>();
        for (Integer id : runtime.activeShards()) {
            so.put(id, runtime.shardOnline(id));
        }
        long heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
        store.heartbeat(new NodeInfo(opt.nodeId(), NodeInfo.NodeRole.LOGIC, opt.advertiseHost(), server == null ? opt.port() : server.port(),
                draining, runtime.onlinePlayers(), runtime.loadedPlayers(), heap, System.currentTimeMillis(), so), opt.nodeTtl());
    }

    /** owner 是自己且被设置了迁移目标 → 释放分片（释放完成时 owner 原子切换到目标节点）。 */
    private void checkMigration(ShardOwner o) {
        if (o.nodeId() != opt.nodeId() || !o.migrating()) {
            return;
        }
        if (migrating.putIfAbsent(o.shardId(), o.epoch()) != null) {
            return;
        }
        log.info("分片 {} 迁出 {} -> {}", o.shardId(), opt.nodeId(), o.next());
        runtime.release(o.shardId()).whenComplete((v, e) -> {
            if (e != null) {
                log.error("分片 {} 迁出释放失败，保留归属等待重试", o.shardId(), e);
                migrating.remove(o.shardId());
                return;
            }
            // 分片未在本节点激活时 runtime 不会回调 released，这里补一次（CAS 失败无副作用）
            ShardOwner r = store.release(o.shardId(), opt.nodeId(), o.epoch());
            if (r != null) {
                directory.apply(r);
            }
            migrating.remove(o.shardId());
        });
    }

    @Override
    public void close() {
        timer.shutdownNow();
        activationExecutor.shutdown();
        runtime.close();
        store.unregister(opt.nodeId());
        server.close();
        directory.close();
    }

    // ------------------------------------------------------------------

    private final class Listener implements FrameListener {
        @Override
        public void onConnected(InternalConnection conn) {
            gateways.put(conn.peerNodeId(), conn);
            log.info("网关 {} 已连接", conn.peerNodeId());
        }

        @Override
        public void onDisconnected(InternalConnection conn) {
            gateways.remove(conn.peerNodeId(), conn);
        }

        @Override
        public void onFrame(InternalConnection conn, InternalFrame f) {
            switch (f.type) {
                case InternalFrame.REQUEST -> {
                    ClientRequest r = new ClientRequest(f.shardId, f.playerId, f.sid, f.gatewayId, f.sessionId,
                            f.seq, f.msgId, f.flags, f.body);
                    if (runtime.shard(f.shardId) != null) {
                        runtime.handle(r);
                    } else {
                        // 分片激活需要查询集群存储（可能阻塞），转到虚拟线程上的串行 Actor
                        activation.tell(() -> runtime.handle(r));
                    }
                }
                case InternalFrame.SESSION_CLOSED -> runtime.sessionClosed(f.shardId, f.playerId, f.gatewayId, f.sessionId);
                default -> log.warn("Logic 收到未知帧 {}", f);
            }
        }
    }

    private final class NodeOutbound implements Outbound {
        @Override
        public void send(int gatewayId, long sessionId, int seq, int msgId, int code, byte[] body) {
            InternalConnection c = gateways.get(gatewayId);
            if (c == null) {
                return; // 网关已断开，会话必然失效
            }
            InternalFrame f = new InternalFrame(InternalFrame.TO_SESSION);
            f.gatewayId = gatewayId;
            f.sessionId = sessionId;
            f.seq = seq;
            f.msgId = msgId;
            f.code = code;
            f.body = body;
            c.send(f);
        }

        @Override
        public void moved(ClientRequest r) {
            InternalConnection c = gateways.get(r.gatewayId());
            if (c == null) {
                return;
            }
            InternalFrame f = new InternalFrame(InternalFrame.MOVED);
            f.shardId = r.shardId();
            f.playerId = r.playerId();
            f.sid = r.sid();
            f.gatewayId = r.gatewayId();
            f.sessionId = r.sessionId();
            f.seq = r.seq();
            f.msgId = r.msgId();
            f.flags = r.flags();
            f.body = r.body();
            c.send(f);
        }

        @Override
        public void kick(int gatewayId, long sessionId, int reason) {
            InternalConnection c = gateways.get(gatewayId);
            if (c != null) {
                InternalFrame f = new InternalFrame(InternalFrame.KICK);
                f.sessionId = sessionId;
                f.code = reason;
                c.send(f);
            }
        }
    }

    private final class NodeOracle implements OwnershipOracle {
        @Override
        public long ownedEpoch(int shardId) {
            ShardOwner o = directory.owner(shardId);
            if (o == null || o.nodeId() != opt.nodeId()) {
                // 缓存可能落后于刚完成的换主，读一次权威值
                o = directory.refresh(shardId);
            }
            return o != null && o.nodeId() == opt.nodeId() && !o.migrating() ? o.epoch() : -1;
        }

        @Override
        public void released(int shardId, long epoch) {
            ShardOwner r = store.release(shardId, opt.nodeId(), epoch);
            if (r != null) {
                directory.apply(r);
            }
        }
    }
}
