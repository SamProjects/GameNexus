package com.haiwaidao.game.gameNexus.core.runtime;

import java.time.LocalDate;

/**
 * 需要每周一零点重置的 {@link DataEntity} 实现此接口。
 * 玩家登录或跨周在线时由框架自动触发一次，并自动标脏写回。
 */
public interface WeeklyResettable {
    void onWeeklyReset(Player player, LocalDate weekStart);
}
