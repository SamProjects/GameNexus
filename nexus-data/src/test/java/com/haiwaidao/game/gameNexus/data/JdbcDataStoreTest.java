package com.haiwaidao.game.gameNexus.data;

import com.haiwaidao.game.gameNexus.core.runtime.DataEntity;
import com.haiwaidao.game.gameNexus.core.runtime.spi.DataStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class JdbcDataStoreTest {

    public static class Bag implements DataEntity {
        public int count;
        public Map<Integer, Integer> items = new java.util.HashMap<>();
    }

    private JdbcDataStore store() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:t" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
        JdbcDataStore s = new JdbcDataStore(ds, new ComponentCodec(), "gn_component");
        s.createTableIfAbsent("BLOB");
        return s;
    }

    @Test
    void roundTripAndEpochFencing() {
        JdbcDataStore s = store();
        assertNull(s.load(1, Bag.class));

        Bag b = new Bag();
        b.count = 3;
        b.items.put(1001, 5);
        s.save(1, 7, 2, Map.of(Bag.class, b));
        Bag loaded = s.load(1, Bag.class);
        assertEquals(3, loaded.count);
        assertEquals(5, loaded.items.get(1001));

        // 新 owner（epoch 3）写入后，旧 owner（epoch 2）的迟到写入被拒绝
        b.count = 4;
        s.save(1, 7, 3, Map.of(Bag.class, b));
        b.count = 99;
        assertThrows(DataStore.StaleEpochException.class, () -> s.save(1, 7, 2, Map.of(Bag.class, b)));
        assertEquals(4, s.load(1, Bag.class).count);

        // 合服后分片号变化：不同分片的 epoch 不比较
        b.count = 5;
        s.save(1, 100, 1, Map.of(Bag.class, b));
        assertEquals(5, s.load(1, Bag.class).count);
    }
}
