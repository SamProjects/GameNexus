package com.haiwaidao.game.gameNexus.core.actor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 轻量 Actor：有界串行邮箱，在虚拟线程上执行。
 *
 * <ul>
 *   <li>同一 Actor 的任务严格串行、FIFO；不同 Actor 并行。</li>
 *   <li>支持高优先级系统队列（{@link #tellSystem}），保证下线/存盘/排空不被业务积压饿死。</li>
 *   <li>内置 {@link ActorGuardMode} 死锁守卫（开发模式严格报错，发布模式柔和降级）与慢任务/高水位监控。</li>
 *   <li>邮箱满时 {@link #tell} 返回 false，调用方应回复 BUSY，避免消息堆积撑爆内存。</li>
 * </ul>
 */
public final class Actor {

    private static final Logger log = LoggerFactory.getLogger(Actor.class);
    private static final ThreadLocal<Actor> CURRENT = new ThreadLocal<>();
    private static final int BATCH = 64;
    private static final long MAX_LENIENT_CROSS_AWAIT_MS = 3_000L;

    private static volatile ActorGuardMode guardMode = ActorGuardMode.RELEASE;
    private static volatile long slowTaskThresholdMillis = 200L;

    private final String name;
    private final int capacity;
    private final int highWatermark;
    private final Executor executor;
    private final ConcurrentLinkedQueue<Runnable> systemMailbox = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<Runnable> mailbox = new ConcurrentLinkedQueue<>();
    private final AtomicInteger size = new AtomicInteger();
    /** 0 = 空闲，1 = 已调度/运行中 */
    private final AtomicInteger scheduled = new AtomicInteger();
    private volatile long lastWatermarkWarnMillis;

    public Actor(String name, int capacity, Executor executor) {
        this.name = name;
        this.capacity = capacity;
        this.highWatermark = Math.max(1, (int) (capacity * 0.7));
        this.executor = executor;
    }

    public static ActorGuardMode guardMode() {
        return guardMode;
    }

    public static void setGuardMode(ActorGuardMode mode) {
        if (mode != null) {
            guardMode = mode;
        }
    }

    public static long slowTaskThresholdMillis() {
        return slowTaskThresholdMillis;
    }

    public static void setSlowTaskThresholdMillis(long millis) {
        if (millis > 0) {
            slowTaskThresholdMillis = millis;
        }
    }

    /** 当前线程正在执行的 Actor（不在 Actor 中返回 null）。 */
    public static Actor current() {
        return CURRENT.get();
    }

    public boolean inThisActor() {
        return CURRENT.get() == this;
    }

    public String name() {
        return name;
    }

    public int pending() {
        return size.get();
    }

    /** 投递高优先级系统任务（如卸载、存盘、排空），不受业务邮箱容量限制且优先于业务消息执行。 */
    public void tellSystem(Runnable task) {
        systemMailbox.offer(task);
        trySchedule();
    }

    /** 投递有返回值的高优先级系统任务。 */
    public <T> CompletableFuture<T> askSystem(Callable<T> task) {
        CompletableFuture<T> f = new CompletableFuture<>();
        tellSystem(() -> {
            try {
                f.complete(task.call());
            } catch (Throwable e) {
                f.completeExceptionally(e);
            }
        });
        return f;
    }

    /** 投递业务任务；邮箱已满返回 false。 */
    public boolean tell(Runnable task) {
        int cur = size.incrementAndGet();
        if (cur > capacity) {
            size.decrementAndGet();
            return false;
        }
        if (cur >= highWatermark) {
            long now = System.currentTimeMillis();
            if (now - lastWatermarkWarnMillis >= 5_000L) {
                lastWatermarkWarnMillis = now;
                log.warn("actor {} 邮箱达到高水位 {}/{}", name, cur, capacity);
            }
        }
        mailbox.offer(task);
        trySchedule();
        return true;
    }

    /** 投递有返回值的任务；邮箱已满时 future 以 {@link RejectedExecutionException} 失败。 */
    public <T> CompletableFuture<T> ask(Callable<T> task) {
        CompletableFuture<T> f = new CompletableFuture<>();
        boolean ok = tell(() -> {
            try {
                f.complete(task.call());
            } catch (Throwable e) {
                f.completeExceptionally(e);
            }
        });
        if (!ok) {
            f.completeExceptionally(new RejectedExecutionException("actor mailbox full: " + name));
        }
        return f;
    }

    /**
     * 受守卫保护的同步等待：
     * <ul>
     *   <li>{@link ActorGuardMode#DEV}：在任意 Actor 内同步调用直接抛 {@link IllegalStateException}，便于开发期及早暴露死锁风险。</li>
     *   <li>{@link ActorGuardMode#RELEASE}：自等待内联执行；跨 Actor 等待强制限制最大超时并输出告警日志。</li>
     * </ul>
     */
    public <T> T await(Callable<T> task, Duration timeout) throws Exception {
        Actor caller = CURRENT.get();
        long waitMs = Math.max(1L, timeout.toMillis());
        if (caller == this) {
            if (guardMode == ActorGuardMode.DEV) {
                throw new IllegalStateException("禁止在 Actor[" + name + "] 内同步等待自己（自死锁）");
            }
            log.warn("actor {} 检测到自同步等待，RELEASE 模式下已自动内联执行", name);
            return task.call();
        }
        if (caller != null) {
            if (guardMode == ActorGuardMode.DEV) {
                throw new IllegalStateException("禁止在 Actor[" + caller.name + "] 内同步阻塞等待 Actor[" + name + "]，请改用异步回调");
            }
            waitMs = Math.min(waitMs, MAX_LENIENT_CROSS_AWAIT_MS);
            log.warn("检测到跨 Actor 同步等待: {} -> {}，RELEASE 模式下已限制超时为 {}ms", caller.name, name, waitMs);
        }
        return ask(task).get(waitMs, TimeUnit.MILLISECONDS);
    }

    /** 通过 CAS 保证同一时刻最多只有一个虚拟线程在消费本 Actor 邮箱。 */
    private void trySchedule() {
        if (scheduled.compareAndSet(0, 1)) {
            try {
                executor.execute(this::drain);
            } catch (RejectedExecutionException e) {
                scheduled.set(0);
                log.error("actor {} 调度失败（执行器已关闭?）", name, e);
            }
        }
    }

    /**
     * 批量消费邮箱任务：
     * 1. 每轮最多连续执行 {@link #BATCH} 条任务，避免单个热点 Actor 长时间独占调度机会；
     * 2. 始终优先消费 {@link #systemMailbox}，保证下线/存盘/排空等系统指令不被业务消息饿死；
     * 3. 释放 {@link #scheduled} 标记后再次检查队列非空，防止并发入队导致的唤醒丢失。
     */
    private void drain() {
        CURRENT.set(this);
        try {
            for (int i = 0; i < BATCH; i++) {
                Runnable r = systemMailbox.poll();
                boolean isBiz = false;
                if (r == null) {
                    r = mailbox.poll();
                    if (r == null) {
                        break;
                    }
                    isBiz = true;
                    size.decrementAndGet();
                }
                long startNs = System.nanoTime();
                try {
                    r.run();
                } catch (Throwable e) {
                    log.error("actor {} 任务异常", name, e);
                } finally {
                    long costMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
                    if (costMs >= slowTaskThresholdMillis) {
                        log.warn("actor {} 慢任务告警: cost={}ms, biz={}, pending={}", name, costMs, isBiz, size.get());
                    }
                }
            }
        } finally {
            CURRENT.remove();
            scheduled.set(0);
            if (!systemMailbox.isEmpty() || !mailbox.isEmpty()) {
                trySchedule();
            }
        }
    }

    @Override
    public String toString() {
        return "Actor[" + name + "]";
    }
}
