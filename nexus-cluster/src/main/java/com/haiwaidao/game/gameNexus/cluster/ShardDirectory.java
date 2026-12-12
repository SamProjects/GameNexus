package com.haiwaidao.game.gameNexus.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.*;
import java.util.function.Consumer;

/**
 * 分片表与 sid 映射的本地缓存：收到变更通知时增量刷新，另有定期全量刷新兜底（防止丢通知）。
 * 读操作无锁，可在 IO 线程调用。
 */
public final class ShardDirectory implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ShardDirectory.class);

    private final ClusterStore store;
    private final ConcurrentHashMap<Integer, ShardOwner> owners = new ConcurrentHashMap<>();
    private volatile Map<Integer, Integer> sidMap = Map.of();
    private final CopyOnWriteArrayList<Consumer<ShardOwner>> shardListeners = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Runnable> mappingListeners = new CopyOnWriteArrayList<>();
    private final ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "nexus-directory");
        t.setDaemon(true);
        return t;
    });

    public ShardDirectory(ClusterStore store, long fullRefreshMillis) {
        this.store = store;
        store.subscribe(id -> {
            if (!exec.isShutdown()) {
                try {
                    exec.execute(() -> onChange(id));
                } catch (RejectedExecutionException ignored) {
                    // 目录已关闭
                }
            }
        });
        refreshAll();
        exec.scheduleWithFixedDelay(this::refreshAll, fullRefreshMillis, fullRefreshMillis, TimeUnit.MILLISECONDS);
    }

    public ClusterStore store() {
        return store;
    }

    /** sid → 分片（合服映射，缺省为 sid 本身） */
    public int shardOfSid(int sid) {
        return sidMap.getOrDefault(sid, sid);
    }

    /** 缓存中的 owner（可能略旧）；从未有过记录返回 null。 */
    public ShardOwner owner(int shardId) {
        return owners.get(shardId);
    }

    public Map<Integer, ShardOwner> snapshot() {
        return Map.copyOf(owners);
    }

    /** 直接读存储并更新缓存（权威值）。 */
    public ShardOwner refresh(int shardId) {
        ShardOwner o = store.owner(shardId);
        if (o != null) {
            apply(o);
        }
        return o;
    }

    /** 本节点写操作成功后立即更新缓存（不必等通知）。 */
    public void apply(ShardOwner o) {
        ShardOwner old = owners.put(o.shardId(), o);
        if (!o.equals(old)) {
            for (Consumer<ShardOwner> l : shardListeners) {
                try {
                    l.accept(o);
                } catch (Throwable e) {
                    log.error("分片变更回调异常", e);
                }
            }
        }
    }

    public void onShardChanged(Consumer<ShardOwner> listener) {
        shardListeners.add(listener);
    }

    public void onMappingChanged(Runnable listener) {
        mappingListeners.add(listener);
    }

    private void onChange(int id) {
        try {
            if (id == ClusterStore.SID_MAPPING_CHANGED) {
                sidMap = Map.copyOf(store.sidMapping());
                mappingListeners.forEach(Runnable::run);
            } else {
                refresh(id);
            }
        } catch (Throwable e) {
            log.warn("处理集群变更 {} 失败: {}", id, e.toString());
        }
    }

    private void refreshAll() {
        try {
            Map<Integer, ShardOwner> all = store.owners();
            all.values().forEach(this::apply);
            Map<Integer, Integer> m = Map.copyOf(store.sidMapping());
            boolean mappingChanged = !m.equals(sidMap);
            sidMap = m;
            if (mappingChanged) {
                mappingListeners.forEach(Runnable::run);
            }
        } catch (Throwable e) {
            log.warn("全量刷新分片表失败: {}", e.toString());
        }
    }

    @Override
    public void close() {
        exec.shutdownNow();
    }
}
