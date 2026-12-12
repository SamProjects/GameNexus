package com.haiwaidao.game.gameNexus.data;

import com.haiwaidao.game.gameNexus.core.runtime.DataEntity;
import com.haiwaidao.game.gameNexus.core.runtime.spi.DataStore;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 内存存储（开发/测试；多节点测试时共享同一实例即可模拟共享数据库）。
 * 同样走编解码，保证与真实存储一样是“值语义”，并执行 epoch 防护。
 */
public final class InMemoryDataStore implements DataStore {

    private record Row(byte[] data, int shardId, long epoch) {
    }

    private final ComponentCodec codec;
    private final ConcurrentHashMap<String, Row> rows = new ConcurrentHashMap<>();

    public InMemoryDataStore() {
        this(new ComponentCodec());
    }

    public InMemoryDataStore(ComponentCodec codec) {
        this.codec = codec;
    }

    private String key(long ownerId, Class<?> type) {
        return ownerId + "/" + codec.nameOf(type);
    }

    @Override
    public <T extends DataEntity> T load(long ownerId, Class<T> type) {
        Row r = rows.get(key(ownerId, type));
        return r == null ? null : codec.decode(r.data(), type);
    }

    @Override
    public synchronized void save(long ownerId, int shardId, long epoch, Map<Class<? extends DataEntity>, DataEntity> dirty) {
        for (Class<? extends DataEntity> t : dirty.keySet()) {
            Row r = rows.get(key(ownerId, t));
            if (r != null && r.shardId() == shardId && r.epoch() > epoch) {
                throw new StaleEpochException("owner=" + ownerId + " shard=" + shardId + " epoch " + epoch + " < " + r.epoch());
            }
        }
        dirty.forEach((t, c) -> rows.put(key(ownerId, t), new Row(codec.encode(c), shardId, epoch)));
    }

    public int size() {
        return rows.size();
    }
}
