package com.haiwaidao.game.gameNexus.data;

import com.haiwaidao.game.gameNexus.core.runtime.DataEntity;
import com.haiwaidao.game.gameNexus.core.runtime.spi.DataStore;

import javax.sql.DataSource;
import java.sql.*;
import java.util.Map;

/**
 * JDBC 组件存储：一张表存所有组件（ownerId + 组件名 → 二进制），一个组件一行。
 * 带 (shard_id, epoch) 条件写入，旧 owner 的迟到写入会被拒绝（防脑裂）。
 *
 * <pre>
 * CREATE TABLE gn_component (
 *   owner_id   BIGINT       NOT NULL,
 *   name       VARCHAR(64)  NOT NULL,
 *   data       LONGBLOB     NOT NULL,      -- H2/PG 用 BLOB/BYTEA
 *   shard_id   INT          NOT NULL,
 *   epoch      BIGINT       NOT NULL,
 *   updated_at BIGINT       NOT NULL,
 *   PRIMARY KEY (owner_id, name)
 * );
 * </pre>
 * 大规模时按 owner_id 分库分表即可（框架只需要按主键读写）。
 */
public final class JdbcDataStore implements DataStore {

    private final DataSource ds;
    private final ComponentCodec codec;
    private final String table;

    public JdbcDataStore(DataSource ds, ComponentCodec codec, String table) {
        if (table == null || !table.matches("^[a-zA-Z0-9_]+$")) {
            throw new IllegalArgumentException("非法表名: " + table);
        }
        this.ds = ds;
        this.codec = codec;
        this.table = table;
    }

    public void createTableIfAbsent(String blobType) {
        try (Connection c = ds.getConnection(); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS " + table + " (owner_id BIGINT NOT NULL, name VARCHAR(64) NOT NULL, "
                    + "data " + blobType + " NOT NULL, shard_id INT NOT NULL, epoch BIGINT NOT NULL, "
                    + "updated_at BIGINT NOT NULL, PRIMARY KEY (owner_id, name))");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public <T extends DataEntity> T load(long ownerId, Class<T> type) {
        String sql = "SELECT data FROM " + table + " WHERE owner_id=? AND name=?";
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setLong(1, ownerId);
            ps.setString(2, codec.nameOf(type));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? codec.decode(rs.getBytes(1), type) : null;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("加载组件失败 owner=" + ownerId + " " + type.getSimpleName(), e);
        }
    }

    @Override
    public void save(long ownerId, int shardId, long epoch, Map<Class<? extends DataEntity>, DataEntity> dirty) {
        if (dirty.isEmpty()) {
            return;
        }
        String update = "UPDATE " + table + " SET data=?, shard_id=?, epoch=?, updated_at=? "
                + "WHERE owner_id=? AND name=? AND (shard_id<>? OR epoch<=?)";
        String insert = "INSERT INTO " + table + " (owner_id, name, data, shard_id, epoch, updated_at) VALUES (?,?,?,?,?,?)";
        long now = System.currentTimeMillis();
        try (Connection c = ds.getConnection()) {
            boolean auto = c.getAutoCommit();
            c.setAutoCommit(false);
            try (PreparedStatement up = c.prepareStatement(update); PreparedStatement ins = c.prepareStatement(insert)) {
                for (Map.Entry<Class<? extends DataEntity>, DataEntity> e : dirty.entrySet()) {
                    String name = codec.nameOf(e.getKey());
                    byte[] data = codec.encode(e.getValue());
                    up.setBytes(1, data);
                    up.setInt(2, shardId);
                    up.setLong(3, epoch);
                    up.setLong(4, now);
                    up.setLong(5, ownerId);
                    up.setString(6, name);
                    up.setInt(7, shardId);
                    up.setLong(8, epoch);
                    if (up.executeUpdate() == 1) {
                        continue;
                    }
                    try {
                        ins.setLong(1, ownerId);
                        ins.setString(2, name);
                        ins.setBytes(3, data);
                        ins.setInt(4, shardId);
                        ins.setLong(5, epoch);
                        ins.setLong(6, now);
                        ins.executeUpdate();
                    } catch (SQLIntegrityConstraintViolationException dup) {
                        throw new StaleEpochException("owner=" + ownerId + " " + name + " 已被更新的 epoch 写入");
                    } catch (SQLException ex) {
                        if ("23505".equals(ex.getSQLState()) || "23000".equals(ex.getSQLState())) {
                            throw new StaleEpochException("owner=" + ownerId + " " + name + " 已被更新的 epoch 写入");
                        }
                        throw ex;
                    }
                }
                c.commit();
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(auto);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("保存组件失败 owner=" + ownerId, e);
        }
    }
}
