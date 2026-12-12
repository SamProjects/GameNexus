package com.haiwaidao.game.gameNexus.demo;

import com.haiwaidao.game.gameNexus.core.actor.Actor;
import com.haiwaidao.game.gameNexus.core.event.EventBus;
import com.haiwaidao.game.gameNexus.core.protocol.ProtocolCatalog;
import com.haiwaidao.game.gameNexus.core.runtime.HandlerRegistry;
import com.haiwaidao.game.gameNexus.core.runtime.LogicRuntime;
import com.haiwaidao.game.gameNexus.core.runtime.Player;
import com.haiwaidao.game.gameNexus.data.InMemoryDataStore;
import com.haiwaidao.game.gameNexus.demo.proto.DemoMsgId;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 框架并发安全、离线玩家 tellPlayer/askPlayer 与 Actor 防呆测试。
 */
class FrameworkConcurrencyAndSafetyTest {

    private LogicRuntime newRuntime() {
        ProtocolCatalog catalog = ProtocolCatalog.builder()
                .scanEnum(DemoMsgId.class, "com.haiwaidao.game.gameNexus.demo.proto").build();
        EventBus events = new EventBus();
        HandlerRegistry handlers = new HandlerRegistry(catalog);
        return new LogicRuntime(LogicRuntime.Config.defaults(1), catalog, handlers, events,
                new InMemoryDataStore(), List.of());
    }

    @Test
    void actorSerializesConcurrentTellsAndBackpressuresWhenFull() throws Exception {
        ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor();
        try {
            Actor actor = new Actor("test-serial", 10_000, exec);
            int total = 2_000;
            CountDownLatch done = new CountDownLatch(total);
            int[] counter = {0};
            for (int i = 0; i < total; i++) {
                assertTrue(actor.tell(() -> {
                    counter[0]++;
                    done.countDown();
                }));
            }
            assertTrue(done.await(10, TimeUnit.SECONDS));
            assertEquals(total, counter[0]);

            // 测试有界邮箱背压：容量为 2，阻塞首个任务后塞满邮箱，后续 tell 返回 false
            Actor bounded = new Actor("test-bounded", 2, exec);
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            assertTrue(bounded.tell(() -> {
                entered.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                }
            }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(bounded.tell(() -> {}));
            assertTrue(bounded.tell(() -> {}));
            assertFalse(bounded.tell(() -> {}), "邮箱满时应返回 false 触发背压");
            release.countDown();
        } finally {
            exec.shutdown();
        }
    }

    @Test
    void playerAssertInActorBlocksCrossThreadAccess() throws Exception {
        try (LogicRuntime runtime = newRuntime()) {
            int shardId = 1;
            long playerId = 90001L;
            AtomicReference<Player> leaked = new AtomicReference<>();
            CompletableFuture<Void> got = runtime.askPlayer(shardId, playerId, shardId, p -> {
                leaked.set(p);
                return null;
            });
            got.get(5, TimeUnit.SECONDS);
            Player p = leaked.get();
            assertNotNull(p);
            assertThrows(IllegalStateException.class, () -> p.getAndMarkDirty(Wallet.class));
            assertThrows(IllegalStateException.class, () -> p.read(Wallet.class));
            assertThrows(IllegalStateException.class, () -> p.attr("k"));
        }
    }

    @Test
    void concurrentTellPlayerSerializesOfflineUpdatesWithoutLostWrites() throws Exception {
        try (LogicRuntime runtime = newRuntime()) {
            int shardId = 1;
            long playerId = 90002L;
            int concurrency = 100;
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(concurrency);
            List<Thread> threads = new ArrayList<>();
            AtomicInteger accepted = new AtomicInteger();

            for (int i = 0; i < concurrency; i++) {
                threads.add(Thread.ofVirtual().start(() -> {
                    try {
                        start.await();
                        boolean ok = runtime.tellPlayer(shardId, playerId, shardId, p -> {
                            Wallet w = p.getAndMarkDirty(Wallet.class);
                            w.gold += 10;
                            done.countDown();
                        });
                        if (ok) {
                            accepted.incrementAndGet();
                        }
                    } catch (InterruptedException ignored) {
                    }
                }));
            }
            start.countDown();
            for (Thread t : threads) {
                t.join(5_000);
            }
            assertTrue(done.await(10, TimeUnit.SECONDS));
            assertEquals(concurrency, accepted.get());

            long finalGold = runtime.askPlayer(shardId, playerId, shardId, p -> p.read(Wallet.class).gold)
                    .get(5, TimeUnit.SECONDS);
            assertEquals(concurrency * 10L, finalGold);
        }
    }

    @Test
    void strictModeRejectsSelfAndCrossActorAwait() throws Exception {
        ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor();
        com.haiwaidao.game.gameNexus.core.actor.ActorGuardMode old = Actor.guardMode();
        Actor.setGuardMode(com.haiwaidao.game.gameNexus.core.actor.ActorGuardMode.DEV);
        try {
            Actor a = new Actor("strict-a", 64, exec);
            Actor b = new Actor("strict-b", 64, exec);
            // 自等待抛 IllegalStateException
            Exception selfEx = a.ask(() -> {
                try {
                    a.await(() -> 1, java.time.Duration.ofSeconds(1));
                    return null;
                } catch (Exception e) {
                    return e;
                }
            }).get(5, TimeUnit.SECONDS);
            assertInstanceOf(IllegalStateException.class, selfEx);

            // 跨 Actor 等待抛 IllegalStateException
            Exception crossEx = a.ask(() -> {
                try {
                    b.await(() -> 2, java.time.Duration.ofSeconds(1));
                    return null;
                } catch (Exception e) {
                    return e;
                }
            }).get(5, TimeUnit.SECONDS);
            assertInstanceOf(IllegalStateException.class, crossEx);
        } finally {
            Actor.setGuardMode(old);
            exec.shutdown();
        }
    }

    @Test
    void lenientModeInlinesSelfAwaitAndSystemMessageBypassesFullBizMailbox() throws Exception {
        ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor();
        com.haiwaidao.game.gameNexus.core.actor.ActorGuardMode old = Actor.guardMode();
        Actor.setGuardMode(com.haiwaidao.game.gameNexus.core.actor.ActorGuardMode.RELEASE);
        try {
            // LENIENT 模式下自等待内联执行不死锁
            Actor a = new Actor("lenient-a", 64, exec);
            Integer val = a.ask(() -> a.await(() -> 42, java.time.Duration.ofSeconds(1))).get(5, TimeUnit.SECONDS);
            assertEquals(42, val);

            // 业务邮箱满时，tellSystem 依然可以投递并优先执行
            Actor bounded = new Actor("sys-priority", 1, exec);
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch sysDone = new CountDownLatch(1);
            assertTrue(bounded.tell(() -> {
                entered.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                }
            }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(bounded.tell(() -> {}));
            assertFalse(bounded.tell(() -> {}), "业务邮箱应已满");
            bounded.tellSystem(sysDone::countDown);
            release.countDown();
            assertTrue(sysDone.await(5, TimeUnit.SECONDS), "系统消息应不受业务邮箱满影响");
        } finally {
            Actor.setGuardMode(old);
            exec.shutdown();
        }
    }
}
