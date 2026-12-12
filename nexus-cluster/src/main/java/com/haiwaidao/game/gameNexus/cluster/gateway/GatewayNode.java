package com.haiwaidao.game.gameNexus.cluster.gateway;

import com.haiwaidao.game.gameNexus.cluster.*;
import com.haiwaidao.game.gameNexus.core.actor.Actor;
import com.haiwaidao.game.gameNexus.core.error.FrameworkErrors;
import com.haiwaidao.game.gameNexus.core.error.GameException;
import com.haiwaidao.game.gameNexus.core.runtime.ClientRequest;
import com.haiwaidao.game.gameNexus.net.NettyLoops;
import com.haiwaidao.game.gameNexus.net.internal.*;
import com.haiwaidao.game.gameNexus.net.ws.WsListener;
import com.haiwaidao.game.gameNexus.net.ws.WsServer;
import com.haiwaidao.game.gameNexus.net.ws.WsSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Supplier;

/**
 * 网关节点：持有客户端连接，认证后按 sid→分片→owner 路由到 Logic 节点。
 *
 * <p>分片未激活时按负载自动认领；分片迁移期间（收到 MOVED 或 owner 不可达）请求进入该分片的
 * 有界待发队列，分片表更新后按原顺序重放 —— 客户端连接不受影响，即“玩家无感切换”。</p>
 */
public final class GatewayNode implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(GatewayNode.class);
    private static final byte[] EMPTY = new byte[0];

    /**
     * @param heartbeatMsgId 心跳协议号，网关本地应答（≤0 关闭）
     * @param loginMsgIds    未认证会话允许发送的协议（登录/断线重连），交给 AuthProvider 校验
     */
    public record Options(int nodeId, String advertiseHost, WsServer.Options ws, int heartbeatMsgId,
                          Set<Integer> loginMsgIds, Duration pendingTimeout, int maxPendingPerShard,
                          double perShardWeight, Duration nodeTtl) {
        public static Options defaults(int nodeId, int wsPort, Set<Integer> loginMsgIds, int heartbeatMsgId) {
            return new Options(nodeId, "127.0.0.1", WsServer.Options.defaults(wsPort), heartbeatMsgId,
                    Set.copyOf(loginMsgIds), Duration.ofSeconds(15), 5000, 2.0, Duration.ofSeconds(10));
        }
    }

    private record Pending(InternalFrame frame, long deadline) {
    }

    private final Options opt;
    private final ClusterStore store;
    private final ShardDirectory directory;
    private final NettyLoops loops;
    private final AuthProvider auth;
    private final ShardResolver resolver;
    private final WsServer ws;
    private final ConcurrentHashMap<Long, WsSession> sessions = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, InternalClient> logicClients = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, ArrayDeque<Pending>> pending = new ConcurrentHashMap<>();
    private final Set<Integer> claiming = ConcurrentHashMap.newKeySet();
    private final ExecutorService vthreads = Executors.newVirtualThreadPerTaskExecutor();
    /** 认领/刷新等需要访问集群存储的操作，串行执行，不占 IO 线程 */
    private final Actor control = new Actor("gateway-control", 100_000, vthreads);
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "nexus-gateway");
        t.setDaemon(true);
        return t;
    });
    private volatile Supplier<byte[]> heartbeatBody = () -> EMPTY;

    public GatewayNode(Options opt, ClusterStore store, NettyLoops loops, AuthProvider auth, ShardResolver resolver) {
        this.opt = opt;
        this.store = store;
        this.loops = loops;
        this.auth = auth;
        this.resolver = resolver == null ? ShardResolver.HOME : resolver;
        this.directory = new ShardDirectory(store, 5000);
        directory.onShardChanged(o -> flushPending(o.shardId()));
        directory.onMappingChanged(this::remapSessions);
        refreshNodes();
        this.ws = new WsServer(loops, opt.ws(), new ClientListener());
        timer.scheduleWithFixedDelay(this::periodic, 1000, 1000, TimeUnit.MILLISECONDS);
        timer.scheduleWithFixedDelay(this::retryPending, 300, 300, TimeUnit.MILLISECONDS);
        log.info("网关 {} 就绪，ws 端口 {}", opt.nodeId(), ws.port());
    }

    public int wsPort() {
        return ws.port();
    }

    public int sessionCount() {
        return sessions.size();
    }

    /** 自定义心跳应答 body（例如带服务器时间的 HeartBeatResp）。 */
    public void heartbeatBody(Supplier<byte[]> supplier) {
        this.heartbeatBody = supplier;
    }

    // ------------------------------------------------------------------ 客户端 → 后端

    private final class ClientListener implements WsListener {
        @Override
        public void onOpen(WsSession s) {
            sessions.put(s.id(), s);
        }

        @Override
        public void onPacket(WsSession s, int seq, int msgId, byte[] body) {
            if (msgId == opt.heartbeatMsgId()) {
                s.send(seq, msgId, 0, heartbeatBody.get());
                return;
            }
            if (s.authed()) {
                forward(s, seq, msgId, body);
                return;
            }
            if (!opt.loginMsgIds().contains(msgId)) {
                s.send(seq, msgId, FrameworkErrors.UNAUTHORIZED, EMPTY);
                return;
            }
            if (s.authenticating) {
                s.send(seq, msgId, FrameworkErrors.BUSY, EMPTY);
                return;
            }
            s.authenticating = true;
            vthreads.execute(() -> authenticate(s, seq, msgId, body));
        }

        @Override
        public void onClose(WsSession s) {
            sessions.remove(s.id());
            if (!s.authed() || !s.forwarded) {
                return;
            }
            for (Integer shard : s.touchedShards) {
                ShardOwner o = directory.owner(shard);
                InternalClient c = o == null || !o.owned() ? null : logicClients.get(o.nodeId());
                if (c != null) {
                    InternalFrame f = new InternalFrame(InternalFrame.SESSION_CLOSED);
                    f.shardId = shard;
                    f.playerId = s.playerId();
                    f.gatewayId = opt.nodeId();
                    f.sessionId = s.id();
                    c.send(f);
                }
            }
        }
    }

    private void authenticate(WsSession s, int seq, int msgId, byte[] body) {
        try {
            AuthProvider.AuthResult r = auth.authenticate(s, msgId, body);
            if (r == null) {
                s.send(seq, msgId, FrameworkErrors.UNAUTHORIZED, EMPTY);
                return;
            }
            if (!s.active()) {
                return;
            }
            s.bind(r.playerId(), r.sid(), directory.shardOfSid(r.sid()));
            forward(s, seq, msgId, body);
        } catch (GameException e) {
            s.send(seq, msgId, e.code(), EMPTY);
        } catch (Throwable e) {
            log.error("认证异常 {}", s, e);
            s.send(seq, msgId, FrameworkErrors.INTERNAL, EMPTY);
        } finally {
            s.authenticating = false;
        }
    }

    private void forward(WsSession s, int seq, int msgId, byte[] body) {
        int shard = resolver.resolve(s, msgId, s.shardId());
        InternalFrame f = new InternalFrame(InternalFrame.REQUEST);
        f.shardId = shard;
        f.playerId = s.playerId();
        f.sid = s.sid();
        f.gatewayId = opt.nodeId();
        f.sessionId = s.id();
        f.seq = seq;
        f.msgId = msgId;
        f.flags = s.forwarded ? 0 : ClientRequest.FLAG_FIRST;
        f.body = body;
        s.forwarded = true;
        s.touchedShards.add(shard);
        route(f);
    }

    private void route(InternalFrame f) {
        ShardOwner o = directory.owner(f.shardId);
        if (o == null || !o.owned()) {
            enqueue(f);
            claim(f.shardId);
            return;
        }
        // 迁移中或已有积压：排队，保证同一分片内请求顺序
        if (o.migrating() || hasPending(f.shardId)) {
            enqueue(f);
            return;
        }
        InternalClient c = logicClients.get(o.nodeId());
        if (c == null || !c.send(f)) {
            enqueue(f);
        }
    }

    private boolean hasPending(int shardId) {
        ArrayDeque<Pending> q = pending.get(shardId);
        if (q == null) {
            return false;
        }
        synchronized (q) {
            return !q.isEmpty();
        }
    }

    private void enqueue(InternalFrame f) {
        ArrayDeque<Pending> q = pending.computeIfAbsent(f.shardId, k -> new ArrayDeque<>());
        boolean full;
        synchronized (q) {
            full = q.size() >= opt.maxPendingPerShard();
            if (!full) {
                q.addLast(new Pending(f, System.currentTimeMillis() + opt.pendingTimeout().toMillis()));
            }
        }
        if (full) {
            replyError(f, FrameworkErrors.BUSY);
        }
    }

    /** 分片无 owner：按负载选节点并 CAS 认领（同一分片同时只有一个认领任务）。 */
    private void claim(int shardId) {
        if (!claiming.add(shardId)) {
            return;
        }
        control.tell(() -> {
            try {
                ShardOwner o = directory.refresh(shardId);
                if (o != null && o.owned()) {
                    return;
                }
                int node = Placement.pick(store.nodes(), opt.perShardWeight());
                if (node < 0) {
                    log.warn("没有可用的 Logic 节点承载分片 {}", shardId);
                    return;
                }
                ShardOwner claimed = store.claim(shardId, node);
                if (claimed != null) {
                    log.info("分片 {} 激活于节点 {} (epoch={})", shardId, node, claimed.epoch());
                    directory.apply(claimed);
                } else {
                    directory.refresh(shardId);
                }
            } finally {
                claiming.remove(shardId);
                flushPending(shardId);
            }
        });
    }

    private void flushPending(int shardId) {
        ArrayDeque<Pending> q = pending.get(shardId);
        if (q == null) {
            return;
        }
        long now = System.currentTimeMillis();
        boolean needClaim = false;
        synchronized (q) {
            while (!q.isEmpty()) {
                Pending p = q.peekFirst();
                if (p.deadline() < now) {
                    q.pollFirst();
                    replyError(p.frame(), FrameworkErrors.UNAVAILABLE);
                    continue;
                }
                InternalFrame f = p.frame();
                ShardOwner o = directory.owner(f.shardId);
                InternalClient c = o == null || !o.owned() || o.migrating() ? null : logicClients.get(o.nodeId());
                if (c != null && c.send(f)) {
                    q.pollFirst();
                } else {
                    if (o == null || !o.owned()) {
                        needClaim = true;
                    }
                    break;
                }
            }
            if (q.isEmpty()) {
                pending.remove(shardId, q);
            }
        }
        if (needClaim) {
            claim(shardId);
        }
    }

    private void retryPending() {
        for (Map.Entry<Integer, ArrayDeque<Pending>> e : pending.entrySet()) {
            boolean empty;
            synchronized (e.getValue()) {
                empty = e.getValue().isEmpty();
            }
            if (!empty) {
                flushPending(e.getKey());
            }
        }
    }

    private void replyError(InternalFrame f, int code) {
        WsSession s = sessions.get(f.sessionId);
        if (s != null) {
            s.send(f.seq, f.msgId, code, EMPTY);
        }
    }

    // ------------------------------------------------------------------ 后端 → 客户端

    private final class BackendListener implements FrameListener {
        @Override
        public void onFrame(InternalConnection conn, InternalFrame f) {
            switch (f.type) {
                case InternalFrame.TO_SESSION -> {
                    WsSession s = sessions.get(f.sessionId);
                    if (s != null) {
                        s.send(f.seq, f.msgId, f.code, f.body);
                    }
                }
                case InternalFrame.MOVED -> {
                    f.type = InternalFrame.REQUEST;
                    enqueue(f);
                    int shard = f.shardId;
                    control.tell(() -> directory.refresh(shard));
                }
                case InternalFrame.KICK -> {
                    WsSession s = sessions.get(f.sessionId);
                    if (s != null) {
                        s.close();
                    }
                }
                default -> log.warn("网关收到未知帧 {}", f);
            }
        }

        @Override
        public void onConnected(InternalConnection conn) {
            log.info("已连接 Logic 节点 {}", conn.peerNodeId());
        }
    }

    // ------------------------------------------------------------------ 维护

    private void periodic() {
        try {
            store.heartbeat(new NodeInfo(opt.nodeId(), NodeInfo.NodeRole.GATEWAY, opt.advertiseHost(), ws.port(),
                    false, sessions.size(), 0, 0, System.currentTimeMillis(), Map.of()), opt.nodeTtl());
            refreshNodes();
        } catch (Throwable e) {
            log.warn("网关周期任务异常: {}", e.toString());
        }
    }

    /** 与注册表中的 Logic 节点保持长连接。 */
    private void refreshNodes() {
        Set<Integer> live = new HashSet<>();
        for (NodeInfo n : store.nodes()) {
            if (n.role() != NodeInfo.NodeRole.LOGIC) {
                continue;
            }
            live.add(n.nodeId());
            logicClients.computeIfAbsent(n.nodeId(),
                    id -> new InternalClient(loops, n.host(), n.port(), opt.nodeId(), new BackendListener()));
        }
        logicClients.entrySet().removeIf(e -> {
            if (!live.contains(e.getKey())) {
                e.getValue().close();
                return true;
            }
            return false;
        });
    }

    private void remapSessions() {
        for (WsSession s : sessions.values()) {
            if (s.authed()) {
                s.rebindShard(directory.shardOfSid(s.sid()));
            }
        }
    }

    @Override
    public void close() {
        timer.shutdownNow();
        ws.close();
        logicClients.values().forEach(InternalClient::close);
        store.unregister(opt.nodeId());
        directory.close();
        vthreads.shutdown();
    }
}
