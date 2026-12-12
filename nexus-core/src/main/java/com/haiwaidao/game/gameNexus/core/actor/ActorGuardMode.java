package com.haiwaidao.game.gameNexus.core.actor;

/**
 * Actor 并发守卫模式：
 * <ul>
 *   <li>{@link #DEV}：开发模式 —— 检测到自死锁或跨 Actor 同步阻塞等待时直接抛异常中断，强提醒修正。</li>
 *   <li>{@link #RELEASE}：正式发布模式 —— 自等待内联执行，跨 Actor 等待强制加安全超时并告警，避免影响在线玩家。</li>
 * </ul>
 */
public enum ActorGuardMode {
    DEV,
    RELEASE
}
