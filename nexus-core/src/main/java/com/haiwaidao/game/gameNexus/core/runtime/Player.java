package com.haiwaidao.game.gameNexus.core.runtime;

import com.google.protobuf.Message;
import com.haiwaidao.game.gameNexus.core.actor.Actor;

import java.util.HashMap;
import java.util.Map;

/**
 * 玩家运行时对象。<b>只能在自己的 Actor 中访问</b>（处理方法、生命周期钩子、事件监听都满足这一点）；
 * 其他线程/Actor 请使用 {@link #ref()}。
 *
 * <p>所有与该玩家相关的内存状态都应挂在这里（组件或 {@link #attr}），玩家卸载即整体回收，
 * 避免在全局 Map 中按 playerId 缓存状态导致内存泄漏。</p>
 */
public final class Player {

    private final long id;
    private final int sid;
    private final ShardRuntime shard;
    private final Actor actor;
    private final PlayerRef ref;

    private final Map<Class<? extends DataEntity>, DataEntity> components = new HashMap<>();
    private final Map<Class<? extends DataEntity>, DataEntity> dirty = new HashMap<>();
    private Map<String, Object> attrs;

    volatile PlayerSession session;
    volatile long lastActiveMillis = System.currentTimeMillis();
    volatile long offlineSinceMillis;
    boolean loaded;
    volatile boolean unloaded;
    volatile long lastFlushMillis = System.currentTimeMillis();
    private java.time.LocalDate lastResetDay = java.time.LocalDate.now();
    private java.time.LocalDate lastResetWeek = weekStart(lastResetDay);

    private static java.time.LocalDate weekStart(java.time.LocalDate d) {
        return d.with(java.time.DayOfWeek.MONDAY);
    }

    Player(long id, int sid, ShardRuntime shard, Actor actor) {
        this.id = id;
        this.sid = sid;
        this.shard = shard;
        this.actor = actor;
        this.ref = new PlayerRef(id, sid, shard.shardId(), actor, this, shard.node());
    }

    public long id() {
        return id;
    }

    /** 玩家所属服号（合服后仍保留原 sid） */
    public int sid() {
        return sid;
    }

    public ShardContext shard() {
        return shard;
    }

    public PlayerRef ref() {
        return ref;
    }

    public boolean online() {
        return session != null;
    }

    public PlayerSession session() {
        return session;
    }

    /** 获取组件（不存在则新建），并标记为脏：本次处理结束后的写回周期会保存它。 */
    public <T extends DataEntity> T getAndMarkDirty(Class<T> type) {
        assertInActor();
        T c = read(type);
        dirty.put(type, c);
        return c;
    }

    /** 只读获取组件（不标脏）。 */
    @SuppressWarnings("unchecked")
    public <T extends DataEntity> T read(Class<T> type) {
        assertInActor();
        DataEntity c = components.get(type);
        if (c == null) {
            c = shard.node().loadComponent(id, type);
            components.put(type, c);
        }
        return (T) c;
    }

    /** 检查跨天/跨周：对所有已加载且实现 DailyResettable/WeeklyResettable 的组件自动触发重置并标脏。 */
    public void checkTimeReset(java.time.LocalDate today) {
        assertInActor();
        if (!today.equals(lastResetDay)) {
            long daysPassed = Math.max(1L, java.time.temporal.ChronoUnit.DAYS.between(lastResetDay, today));
            lastResetDay = today;
            for (Map.Entry<Class<? extends DataEntity>, DataEntity> e : components.entrySet()) {
                if (e.getValue() instanceof DailyResettable dr) {
                    dr.onDailyReset(this, today, daysPassed);
                    dirty.put(e.getKey(), e.getValue());
                }
            }
        }
        java.time.LocalDate ws = weekStart(today);
        if (!ws.equals(lastResetWeek)) {
            lastResetWeek = ws;
            for (Map.Entry<Class<? extends DataEntity>, DataEntity> e : components.entrySet()) {
                if (e.getValue() instanceof WeeklyResettable wr) {
                    wr.onWeeklyReset(this, ws);
                    dirty.put(e.getKey(), e.getValue());
                }
            }
        }
    }

    public void markDirty(Class<? extends DataEntity> type) {
        assertInActor();
        DataEntity c = components.get(type);
        if (c != null) {
            dirty.put(type, c);
        }
    }

    /** 立即写回脏数据（关键操作如充值后调用）。 */
    public void flush() {
        assertInActor();
        shard.node().flushPlayer(this);
    }

    /** 推送消息给客户端（协议号由消息类型推断）；离线时丢弃。 */
    public void push(Message msg) {
        ref.push(msg);
    }

    /** 挂在玩家身上的临时内存数据（不持久化，随玩家卸载释放）。 */
    @SuppressWarnings("unchecked")
    public <T> T attr(String key) {
        assertInActor();
        return attrs == null ? null : (T) attrs.get(key);
    }

    public void attr(String key, Object value) {
        assertInActor();
        if (attrs == null) {
            attrs = new HashMap<>(4);
        }
        if (value == null) {
            attrs.remove(key);
        } else {
            attrs.put(key, value);
        }
    }

    private void assertInActor() {
        if (!actor.inThisActor()) {
            throw new IllegalStateException("只能在玩家 Actor 内访问 Player 数据: " + this);
        }
    }

    Map<Class<? extends DataEntity>, DataEntity> dirtyComponents() {
        return dirty;
    }

    Actor actor() {
        return actor;
    }

    ShardRuntime shardRuntime() {
        return shard;
    }

    @Override
    public String toString() {
        return "Player[" + id + "@" + sid + "]";
    }
}
