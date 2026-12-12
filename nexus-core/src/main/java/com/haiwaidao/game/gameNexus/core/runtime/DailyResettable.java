package com.haiwaidao.game.gameNexus.core.runtime;

import java.time.LocalDate;

/**
 * 需要每日零点重置的 {@link DataEntity} 实现此接口。
 * 玩家登录或跨零点在线时由框架自动触发一次并标脏写回。
 */
public interface DailyResettable {

    /** 跨天重置（只需清空今日数据时实现此方法）。 */
    default void onDailyReset(Player player, LocalDate today) {
    }

    /**
     * 跨天重置（需要直接拿到“跨了多少天”时重写此方法，例如月卡补发、回归奖励、连续签到）。
     *
     * @param today      当前日期
     * @param daysPassed 距离上次重置跨越的自然天数（>= 1）
     */
    default void onDailyReset(Player player, LocalDate today, long daysPassed) {
        onDailyReset(player, today);
    }
}
