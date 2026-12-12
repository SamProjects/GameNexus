package com.haiwaidao.game.gameNexus.core.runtime;

import com.google.protobuf.Message;
import com.haiwaidao.game.gameNexus.core.actor.Actor;
import com.haiwaidao.game.gameNexus.core.annotation.MsgHandler;
import com.haiwaidao.game.gameNexus.core.error.FrameworkErrors;
import com.haiwaidao.game.gameNexus.core.error.GameException;
import com.haiwaidao.game.gameNexus.core.event.EventBus;
import com.haiwaidao.game.gameNexus.core.protocol.ProtocolCatalog;
import com.haiwaidao.game.gameNexus.core.runtime.spi.DataStore;
import com.haiwaidao.game.gameNexus.core.runtime.spi.Outbound;
import com.haiwaidao.game.gameNexus.core.runtime.spi.OwnershipOracle;
import com.haiwaidao.game.gameNexus.core.runtime.spi.PlayerLifecycle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/**
 * Logic 节点运行时：承载任意多个分片，负责请求分发、玩家/分片生命周期、定时写回、空闲卸载与迁出。
 *
 * <p>与传输层、集群层通过 {@link Outbound}、{@link OwnershipOracle} 解耦，可单机直接使用。</p>
 */
public final class LogicRuntime implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LogicRuntime.class);
    private static final byte[] EMPTY = new byte[0];
    /** 顶号踢下线原因 */
    public static final int KICK_DUPLICATE_LOGIN = 1;

    public record Config(int nodeId,
                         int playerMailbox,
                         int shardMailbox,
                         Duration offlineGrace,
                         Duration flushInterval,
                         Duration idleShardTimeout,
                         int maxOfflinePlayers,
                         Duration tickInterval) {

        public static Config defaults(int nodeId) {
            return new Config(nodeId, 1024, 8192, Duration.ofMinutes(5), Duration.ofSeconds(30),
                    Duration.ofMinutes(10), 20_000, Duration.ofSeconds(5));
        }
    }

    private final Config config;
    private final ProtocolCatalog catalog;
    private final HandlerRegistry handlers;
    private final EventBus events;
    private final DataStore store;
    private final List<PlayerLifecycle> lifecycles;
    private final ExecutorService actorExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "nexus-logic-tick");
        t.setDaemon(true);
        return t;
    });
    private final ConcurrentHashMap<Integer, ShardRuntime> shards = new ConcurrentHashMap<>();

    private volatile Outbound outbound;
    private volatile OwnershipOracle oracle = OwnershipOracle.ownsAll();

    public LogicRuntime(Config config, ProtocolCatalog catalog, HandlerRegistry handlers, EventBus events,
                        DataStore store, List<PlayerLifecycle> lifecycles) {
        this.config = config;
        this.catalog = catalog;
        this.handlers = handlers;
        this.events = events;
        this.store = store;
        this.lifecycles = List.copyOf(lifecycles);
    }

    public void bind(Outbound outbound, OwnershipOracle oracle) {
        this.outbound = Objects.requireNonNull(outbound);
        this.oracle = Objects.requireNonNull(oracle);
    }

    public void start() {
        long ms = config.tickInterval().toMillis();
        ticker.scheduleWithFixedDelay(this::tickSafely, ms, ms, TimeUnit.MILLISECONDS);
        log.info("LogicRuntime 启动: node={}, handlers={}, protocols={}", config.nodeId(), handlers.size(), catalog.size());
    }

    // ------------------------------------------------------------------ 请求入口

    /** 网关转发来的客户端请求（任意线程调用）。 */
    public void handle(ClientRequest r) {
        ShardRuntime s = shards.get(r.shardId());
        if (s == null) {
            s = activate(r.shardId());
            if (s == null) {
                outbound.moved(r);
                return;
            }
        }
        if (s.state != ShardRuntime.State.ACTIVE) {
            outbound.moved(r);
            return;
        }
        HandlerRegistry.Handler h = handlers.get(r.msgId());
        if (h == null) {
            replyError(r, FrameworkErrors.UNKNOWN_MSG);
            return;
        }
        ShardRuntime shard = s;
        Player p = s.players.computeIfAbsent(r.playerId(),
                id -> new Player(id, r.sid(), shard, newActor("p-" + id, config.playerMailbox())));
        s.lastActiveMillis = System.currentTimeMillis();
        if (!p.actor().tell(() -> runInPlayer(p, shard, r, h))) {
            replyError(r, FrameworkErrors.BUSY);
        }
    }

    /** 网关通知会话已断开。 */
    public void sessionClosed(int shardId, long playerId, int gatewayId, long sessionId) {
        ShardRuntime s = shards.get(shardId);
        Player p = s == null ? null : s.players.get(playerId);
        if (p == null) {
            return;
        }
        p.actor().tellSystem(() -> {
            PlayerSession cur = p.session;
            if (cur != null && cur.gatewayId() == gatewayId && cur.sessionId() == sessionId) {
                p.session = null;
                p.offlineSinceMillis = System.currentTimeMillis();
                for (PlayerLifecycle l : lifecycles) {
                    safe(() -> l.onDetach(p), "onDetach");
                }
            }
        });
    }

    /**
     * 在目标玩家 Actor 中串行执行操作（支持离线玩家按需加载、自动标脏写回与宽限期后卸载）。
     */
    public boolean tellPlayer(int shardId, long playerId, int sid, java.util.function.Consumer<Player> action) {
        ShardRuntime s = shards.get(shardId);
        if (s == null) {
            s = activate(shardId);
        }
        if (s == null || s.state != ShardRuntime.State.ACTIVE) {
            return false;
        }
        ShardRuntime shard = s;
        Player p = shard.players.computeIfAbsent(playerId,
                id -> new Player(id, sid, shard, newActor("p-" + id, config.playerMailbox())));
        shard.lastActiveMillis = System.currentTimeMillis();
        return p.actor().tell(() -> runActionInPlayer(p, shard, action));
    }

    /**
     * 在目标玩家 Actor 中串行执行操作并返回结果（支持离线玩家按需加载、自动标脏写回）。
     */
    public <T> CompletableFuture<T> askPlayer(int shardId, long playerId, int sid,
                                              java.util.function.Function<Player, T> action) {
        CompletableFuture<T> f = new CompletableFuture<>();
        boolean accepted = tellPlayer(shardId, playerId, sid, p -> {
            try {
                f.complete(action.apply(p));
            } catch (Throwable e) {
                f.completeExceptionally(e);
            }
        });
        if (!accepted) {
            f.completeExceptionally(new IllegalStateException("分片未在本节点激活或玩家邮箱已满: shard=" + shardId));
        }
        return f;
    }

    private void runActionInPlayer(Player p, ShardRuntime s, java.util.function.Consumer<Player> action) {
        if (p.unloaded) {
            tellPlayer(s.shardId(), p.id(), p.sid(), action);
            return;
        }
        if (s.state != ShardRuntime.State.ACTIVE) {
            return;
        }
        if (!p.loaded) {
            p.loaded = true;
            for (PlayerLifecycle l : lifecycles) {
                safe(() -> l.onLoad(p), "onLoad");
            }
        }
        p.lastActiveMillis = System.currentTimeMillis();
        if (p.session == null && p.offlineSinceMillis == 0) {
            p.offlineSinceMillis = p.lastActiveMillis;
        }
        action.accept(p);
    }

    private ShardRuntime activate(int shardId) {
        synchronized (shards) {
            ShardRuntime s = shards.get(shardId);
            if (s != null) {
                return s;
            }
            long epoch = oracle.ownedEpoch(shardId);
            if (epoch < 0) {
                return null;
            }
            s = new ShardRuntime(shardId, epoch, this, newActor("shard-" + shardId, config.shardMailbox()));
            shards.put(shardId, s);
            log.info("分片激活 shard={} epoch={}", shardId, epoch);
            return s;
        }
    }

    private void runInPlayer(Player p, ShardRuntime s, ClientRequest r, HandlerRegistry.Handler h) {
        if (p.unloaded) {
            // 排队期间玩家被卸载：重新路由（可能重新加载，也可能因分片迁出而退回网关）
            handle(r);
            return;
        }
        if (s.state != ShardRuntime.State.ACTIVE) {
            outbound.moved(r);
            return;
        }
        if (!p.loaded) {
            p.loaded = true;
            for (PlayerLifecycle l : lifecycles) {
                safe(() -> l.onLoad(p), "onLoad");
            }
        }
        attach(p, r);
        p.lastActiveMillis = System.currentTimeMillis();
        if (h.target() == MsgHandler.ExecTarget.SHARD) {
            if (!s.actor().tell(() -> invoke(h, null, p.ref(), s, r))) {
                replyError(r, FrameworkErrors.BUSY);
            }
        } else {
            invoke(h, p, p.ref(), s, r);
            if (!p.dirtyComponents().isEmpty()) {
                Set<Class<? extends DataEntity>> dirtySet = Set.copyOf(p.dirtyComponents().keySet());
                for (PlayerLifecycle l : lifecycles) {
                    safe(() -> l.onFlush(p, dirtySet), "onFlush");
                }
            }
        }
    }

    private void attach(Player p, ClientRequest r) {
        PlayerSession cur = p.session;
        if (cur != null && cur.gatewayId() == r.gatewayId() && cur.sessionId() == r.sessionId()) {
            return;
        }
        if (cur != null) {
            outbound.kick(cur.gatewayId(), cur.sessionId(), KICK_DUPLICATE_LOGIN);
        }
        p.session = new PlayerSession(r.gatewayId(), r.sessionId());
        p.offlineSinceMillis = 0;
        boolean resumed = !r.first();
        for (PlayerLifecycle l : lifecycles) {
            safe(() -> l.onAttach(p, resumed), "onAttach");
        }
    }

    private void invoke(HandlerRegistry.Handler h, Player p, PlayerRef ref, ShardRuntime s, ClientRequest r) {
        Message req;
        try {
            req = catalog.request(r.msgId()).parser().parseFrom(r.body());
        } catch (Exception e) {
            replyError(r, FrameworkErrors.BAD_REQUEST);
            return;
        }
        HandlerRegistry.ArgKind[] kinds = h.args();
        Object[] args = new Object[kinds.length];
        for (int i = 0; i < kinds.length; i++) {
            args[i] = switch (kinds[i]) {
                case REQUEST -> req;
                case PLAYER -> p;
                case PLAYER_REF -> ref;
                case SHARD -> s;
                case CONTEXT -> RequestContext.of(r);
            };
        }
        try {
            Object result = h.invoker().invoke(args);
            if (h.async()) {
                ((CompletionStage<?>) result).whenComplete((v, e) -> {
                    if (e != null) {
                        replyThrowable(r, h, e instanceof CompletionException ? e.getCause() : e);
                    } else {
                        reply(r, (Message) v, 0);
                    }
                });
            } else {
                reply(r, (Message) result, 0);
            }
        } catch (Throwable e) {
            replyThrowable(r, h, e);
        }
    }

    private void replyThrowable(ClientRequest r, HandlerRegistry.Handler h, Throwable e) {
        if (e instanceof GameException ge) {
            replyError(r, ge.code());
        } else {
            log.error("协议处理异常 msgId={} handler={} player={}", r.msgId(), h.desc(), r.playerId(), e);
            replyError(r, FrameworkErrors.INTERNAL);
        }
    }

    /** void 处理方法也回一个空包：客户端按 seq 等待每个请求的应答。 */
    private void reply(ClientRequest r, Message msg, int code) {
        outbound.send(r.gatewayId(), r.sessionId(), r.seq(), r.msgId(), code, msg == null ? EMPTY : msg.toByteArray());
    }

    private void replyError(ClientRequest r, int code) {
        outbound.send(r.gatewayId(), r.sessionId(), r.seq(), r.msgId(), code, EMPTY);
    }

    void send(PlayerSession s, int seq, Message msg, int code) {
        outbound.send(s.gatewayId(), s.sessionId(), seq, catalog.requireIdOf(msg.getClass()), code, msg.toByteArray());
    }

    // ------------------------------------------------------------------ 数据

    <T extends DataEntity> T loadComponent(long ownerId, Class<T> type) {
        T c = store.load(ownerId, type);
        if (c != null) {
            return c;
        }
        try {
            var ctor = type.getDeclaredConstructor();
            ctor.setAccessible(true);
            return ctor.newInstance();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("组件需要无参构造: " + type.getName(), e);
        }
    }

    /** 在玩家 Actor 中调用。 */
    void flushPlayer(Player p) {
        Map<Class<? extends DataEntity>, DataEntity> dirty = p.dirtyComponents();
        p.lastFlushMillis = System.currentTimeMillis();
        if (dirty.isEmpty()) {
            return;
        }
        ShardRuntime s = p.shardRuntime();
        try {
            Set<Class<? extends DataEntity>> flushed = Set.copyOf(dirty.keySet());
            store.save(p.id(), s.shardId(), s.epoch(), dirty);
            dirty.clear();
            for (PlayerLifecycle l : lifecycles) {
                safe(() -> l.onFlush(p, flushed), "onFlush");
            }
        } catch (DataStore.StaleEpochException e) {
            log.error("分片 {} 已被其他节点接管（epoch={}），丢弃本节点对玩家 {} 的写入", s.shardId(), s.epoch(), p.id());
            dirty.clear();
            lostOwnership(s);
        }
    }

    /** 在分片 Actor 中调用。 */
    private void flushShard(ShardRuntime s) {
        if (s.dirty.isEmpty()) {
            return;
        }
        try {
            store.save(-s.shardId(), s.shardId(), s.epoch(), s.dirty);
            s.dirty.clear();
        } catch (DataStore.StaleEpochException e) {
            s.dirty.clear();
            lostOwnership(s);
        }
    }

    private void lostOwnership(ShardRuntime s) {
        if (s.state == ShardRuntime.State.ACTIVE) {
            s.state = ShardRuntime.State.DRAINING;
            Thread.ofVirtual().start(() -> drop(s));
        }
    }

    /** 不写回直接丢弃（已失去归属）。 */
    private void drop(ShardRuntime s) {
        for (Player p : s.players.values()) {
            p.unloaded = true;
        }
        shards.remove(s.shardId(), s);
    }

    // ------------------------------------------------------------------ 释放（迁出 / 空闲卸载 / 停机）

    /**
     * 释放分片：拒绝新请求（退回网关）→ 排空玩家邮箱 → 写回 → 通知集群层。
     * 返回的 future 在释放完成后结束。
     */
    public CompletableFuture<Void> release(int shardId) {
        ShardRuntime s = shards.get(shardId);
        if (s == null) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> done;
        synchronized (s) {
            if (s.releasing != null) {
                return s.releasing;
            }
            done = s.releasing = new CompletableFuture<>();
            s.state = ShardRuntime.State.DRAINING;
        }
        Thread.ofVirtual().name("release-" + shardId).start(() -> {
            try {
                while (!s.players.isEmpty()) {
                    for (Player p : List.copyOf(s.players.values())) {
                        askUntilAccepted(p.actor(), () -> {
                            unloadInActor(p, s);
                            return null;
                        });
                    }
                }
                askUntilAccepted(s.actor(), () -> {
                    flushShard(s);
                    return null;
                });
                oracle.released(shardId, s.epoch());
                shards.remove(shardId, s);
                log.info("分片释放完成 shard={} epoch={}", shardId, s.epoch());
                done.complete(null);
            } catch (Throwable e) {
                log.error("分片释放失败 shard={}", shardId, e);
                done.completeExceptionally(e);
            }
        });
        return done;
    }

    private static void askUntilAccepted(Actor actor, Callable<Void> task) throws Exception {
        actor.askSystem(task).get(60, TimeUnit.SECONDS);
    }

    private void unloadInActor(Player p, ShardRuntime s) {
        if (p.unloaded) {
            return;
        }
        if (p.loaded) {
            for (PlayerLifecycle l : lifecycles) {
                safe(() -> l.onUnload(p), "onUnload");
            }
        }
        flushPlayer(p);
        p.unloaded = true;
        s.players.remove(p.id(), p);
    }

    // ------------------------------------------------------------------ 定时任务

    private void tickSafely() {
        try {
            tick();
        } catch (Throwable e) {
            log.error("tick 异常", e);
        }
    }

    private void tick() {
        long now = System.currentTimeMillis();
        long grace = config.offlineGrace().toMillis();
        long flushMs = config.flushInterval().toMillis();
        List<Player> offline = new ArrayList<>();
        for (ShardRuntime s : shards.values()) {
            if (s.state != ShardRuntime.State.ACTIVE) {
                continue;
            }
            if (oracle.ownedEpoch(s.shardId()) != s.epoch()) {
                log.warn("分片 {} 归属已变化，执行释放", s.shardId());
                release(s.shardId());
                continue;
            }
            for (Player p : s.players.values()) {
                if (p.session == null && !p.unloaded) {
                    long offlineSince = p.offlineSinceMillis;
                    if (offlineSince == 0) {
                        p.actor().tell(() -> {
                            if (p.session == null && p.offlineSinceMillis == 0) {
                                p.offlineSinceMillis = now;
                            }
                        });
                        continue;
                    }
                    if (now - offlineSince >= grace) {
                        p.actor().tell(() -> {
                            if (p.session == null) {
                                unloadInActor(p, s);
                            }
                        });
                        continue;
                    }
                    offline.add(p);
                }
                if (now - p.lastFlushMillis >= flushMs) {
                    p.actor().tell(() -> {
                        if (!p.unloaded) {
                            flushPlayer(p);
                        }
                    });
                }
            }
            s.actor().tell(() -> flushShard(s));
            if (s.players.isEmpty() && now - s.lastActiveMillis >= config.idleShardTimeout().toMillis()) {
                log.info("分片 {} 空闲，卸载", s.shardId());
                release(s.shardId());
            }
        }
        // 离线玩家总数上限：超出部分按离线时间从早到晚提前卸载
        int excess = offline.size() - config.maxOfflinePlayers();
        if (excess > 0) {
            offline.sort(Comparator.comparingLong(p -> p.offlineSinceMillis));
            for (int i = 0; i < excess; i++) {
                Player p = offline.get(i);
                p.actor().tell(() -> {
                    if (p.session == null) {
                        unloadInActor(p, p.shardRuntime());
                    }
                });
            }
        }
    }

    // ------------------------------------------------------------------ 统计 / 访问器

    public int onlinePlayers() {
        int n = 0;
        for (ShardRuntime s : shards.values()) {
            n += s.onlineCount();
        }
        return n;
    }

    public int loadedPlayers() {
        int n = 0;
        for (ShardRuntime s : shards.values()) {
            n += s.players.size();
        }
        return n;
    }

    public Set<Integer> activeShards() {
        return Set.copyOf(shards.keySet());
    }

    /** 分片当前在本节点的在线人数（未激活返回 0），供再平衡选择迁移对象。 */
    public int shardOnline(int shardId) {
        ShardRuntime s = shards.get(shardId);
        return s == null ? 0 : s.onlineCount();
    }

    public ShardContext shard(int shardId) {
        return shards.get(shardId);
    }

    public ProtocolCatalog catalog() {
        return catalog;
    }

    public EventBus events() {
        return events;
    }

    Outbound outbound() {
        return outbound;
    }

    public int nodeId() {
        return config.nodeId();
    }

    private Actor newActor(String name, int capacity) {
        return new Actor(name, capacity, actorExecutor);
    }

    private static void safe(Runnable r, String what) {
        try {
            r.run();
        } catch (Throwable e) {
            log.error("生命周期回调 {} 异常", what, e);
        }
    }

    /** 停机：释放全部分片（写回所有数据）。 */
    @Override
    public void close() {
        ticker.shutdownNow();
        List<CompletableFuture<Void>> fs = new ArrayList<>();
        for (Integer id : shards.keySet()) {
            fs.add(release(id));
        }
        try {
            CompletableFuture.allOf(fs.toArray(CompletableFuture[]::new)).get(2, TimeUnit.MINUTES);
        } catch (Exception e) {
            log.error("停机写回未全部完成", e);
        }
        actorExecutor.shutdown();
    }
}
