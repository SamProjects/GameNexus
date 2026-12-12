package com.haiwaidao.game.gameNexus.core.config;

import java.util.Map;
import java.util.Objects;

/**
 * 不可变配置表快照管理器：
 * <ul>
 *   <li>单进程全局共享一份配置快照（不按 sid 复制，极省内存）。</li>
 *   <li>热更时通过 {@link #reload(Map)} 原子替换整份不可变快照，所有 Actor 无锁安全读取。</li>
 * </ul>
 */
public final class ConfigStore {

    private volatile Map<Class<?>, Object> snapshot = Map.of();

    /** 获取指定类型的不可变配置快照；不存在时返回 null。 */
    @SuppressWarnings("unchecked")
    public <T> T get(Class<T> type) {
        return (T) snapshot.get(type);
    }

    /** 获取指定类型的不可变配置快照；不存在时抛出异常。 */
    public <T> T require(Class<T> type) {
        T val = get(type);
        if (val == null) {
            throw new IllegalStateException("未注册配置表快照: " + type.getName());
        }
        return val;
    }

    /** 原子替换整份配置快照（热更入口）。 */
    public void reload(Map<Class<?>, Object> newConfigs) {
        Objects.requireNonNull(newConfigs, "newConfigs");
        this.snapshot = Map.copyOf(newConfigs);
    }

    public int size() {
        return snapshot.size();
    }
}
