package com.haiwaidao.game.gameNexus.core.runtime;

import com.google.protobuf.Message;
import com.haiwaidao.game.gameNexus.core.actor.Actor;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * 分片在本节点上的运行时。分片被释放（迁出/空闲卸载）时整个对象丢弃。
 */
final class ShardRuntime implements ShardContext {

    enum State { ACTIVE, DRAINING }

    private final int shardId;
    private final long epoch;
    private final LogicRuntime node;
    private final Actor actor;

    final ConcurrentHashMap<Long, Player> players = new ConcurrentHashMap<>();
    volatile State state = State.ACTIVE;
    volatile long lastActiveMillis = System.currentTimeMillis();
    /** 非 null 表示正在/已经释放 */
    CompletableFuture<Void> releasing;

    // 以下只在分片 Actor 中访问
    private final Map<Class<? extends DataEntity>, DataEntity> components = new HashMap<>();
    final Map<Class<? extends DataEntity>, DataEntity> dirty = new HashMap<>();
    private final Map<Class<?>, Object> states = new HashMap<>();

    ShardRuntime(int shardId, long epoch, LogicRuntime node, Actor actor) {
        this.shardId = shardId;
        this.epoch = epoch;
        this.node = node;
        this.actor = actor;
    }

    LogicRuntime node() {
        return node;
    }

    Actor actor() {
        return actor;
    }

    @Override
    public int shardId() {
        return shardId;
    }

    @Override
    public int nodeId() {
        return node.nodeId();
    }

    @Override
    public long epoch() {
        return epoch;
    }

    @Override
    public int onlineCount() {
        int n = 0;
        for (Player p : players.values()) {
            if (p.session != null) {
                n++;
            }
        }
        return n;
    }

    @Override
    public Collection<PlayerRef> players() {
        List<PlayerRef> out = new ArrayList<>(players.size());
        for (Player p : players.values()) {
            out.add(p.ref());
        }
        return out;
    }

    @Override
    public PlayerRef player(long playerId) {
        Player p = players.get(playerId);
        return p == null ? null : p.ref();
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends DataEntity> T getAndMarkDirty(Class<T> type) {
        assertInActor();
        DataEntity c = components.get(type);
        if (c == null) {
            c = node.loadComponent(-shardId, type);
            components.put(type, c);
        }
        dirty.put(type, c);
        return (T) c;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T state(Class<T> type, Supplier<T> factory) {
        assertInActor();
        return (T) states.computeIfAbsent(type, k -> factory.get());
    }

    @Override
    public boolean tell(Runnable task) {
        return actor.tell(task);
    }

    @Override
    public <T> CompletableFuture<T> ask(Supplier<T> task) {
        return actor.ask(task::get);
    }

    @Override
    public void broadcast(Message msg) {
        int msgId = node.catalog().requireIdOf(msg.getClass());
        byte[] body = msg.toByteArray();
        for (Player p : players.values()) {
            PlayerSession s = p.session;
            if (s != null) {
                node.outbound().send(s.gatewayId(), s.sessionId(), 0, msgId, 0, body);
            }
        }
    }

    @Override
    public boolean tellPlayer(long playerId, int sid, java.util.function.Consumer<Player> action) {
        return node.tellPlayer(shardId, playerId, sid, action);
    }

    @Override
    public <T> CompletableFuture<T> askPlayer(long playerId, int sid, java.util.function.Function<Player, T> action) {
        return node.askPlayer(shardId, playerId, sid, action);
    }

    private void assertInActor() {
        if (!actor.inThisActor()) {
            throw new IllegalStateException("分片数据只能在分片 Actor 中访问（使用 @MsgHandler(target=SHARD) 或 shard.tell）");
        }
    }
}
