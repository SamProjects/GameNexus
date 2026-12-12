package com.haiwaidao.game.gameNexus.demo;

import com.haiwaidao.game.gameNexus.cluster.LocalClusterStore;
import com.haiwaidao.game.gameNexus.cluster.ShardOwner;
import com.haiwaidao.game.gameNexus.cluster.gateway.GatewayNode;
import com.haiwaidao.game.gameNexus.cluster.gateway.TokenCodec;
import com.haiwaidao.game.gameNexus.cluster.logic.Coordinator;
import com.haiwaidao.game.gameNexus.cluster.logic.LogicNode;
import com.haiwaidao.game.gameNexus.core.error.FrameworkErrors;
import com.haiwaidao.game.gameNexus.core.event.EventBus;
import com.haiwaidao.game.gameNexus.core.protocol.ProtocolCatalog;
import com.haiwaidao.game.gameNexus.core.runtime.HandlerRegistry;
import com.haiwaidao.game.gameNexus.core.runtime.LogicRuntime;
import com.haiwaidao.game.gameNexus.data.InMemoryDataStore;
import com.haiwaidao.game.gameNexus.demo.proto.*;
import com.haiwaidao.game.gameNexus.net.NettyLoops;
import com.haiwaidao.game.gameNexus.net.ws.WsServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 1 网关 + 2 Logic 节点，验证：分片按需激活、迁移/排空期间客户端连接不断、数据随分片迁移保持。
 */
class ClusterMigrationTest {

    private static final String SECRET = "test-secret-0123456789";
    private static final int SID = 7;

    private final LocalClusterStore store = new LocalClusterStore();
    private final InMemoryDataStore data = new InMemoryDataStore();
    private final NettyLoops loops = new NettyLoops(4);
    private final ProtocolCatalog catalog = ProtocolCatalog.builder()
            .scanEnum(DemoMsgId.class, "com.haiwaidao.game.gameNexus.demo.proto").build();
    private final TokenCodec tokens = new TokenCodec(SECRET);
    private final List<AutoCloseable> closeables = new ArrayList<>();
    private LogicNode logic1;
    private LogicNode logic2;
    private GatewayNode gateway;

    @BeforeEach
    void setUp() {
        logic1 = logic(1);
        logic2 = logic(2);
        WsServer.Options ws = new WsServer.Options("127.0.0.1", 0, "/ws", 64 * 1024, 60, 100, 64 * 1024, 512 * 1024);
        gateway = new GatewayNode(new GatewayNode.Options(100, "127.0.0.1", ws, DemoMsgId.HeartBeat_VALUE,
                Set.of(DemoMsgId.Login_VALUE), Duration.ofSeconds(10), 5000, 2.0, Duration.ofSeconds(3)),
                store, loops, new DemoAuthProvider(SECRET), null);
        closeables.add(gateway);
    }

    private LogicNode logic(int id) {
        EventBus events = new EventBus();
        events.register(new ShardStatsListener());
        HandlerRegistry handlers = new HandlerRegistry(catalog);
        handlers.register(new DemoController(events));
        LogicRuntime runtime = new LogicRuntime(new LogicRuntime.Config(id, 1024, 8192, Duration.ofSeconds(30),
                Duration.ofSeconds(1), Duration.ofMinutes(5), 1000, Duration.ofMillis(200)),
                catalog, handlers, events, data, List.of(new LoggingLifecycle()));
        Coordinator.Options co = new Coordinator.Options(Duration.ofSeconds(3), 2.0, 4, false, 300, 0.3);
        LogicNode n = new LogicNode(new LogicNode.Options(id, "127.0.0.1", "127.0.0.1", 0,
                Duration.ofMillis(200), Duration.ofSeconds(3), co), runtime, store, loops);
        closeables.add(0, n);
        return n;
    }

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable c : closeables) {
            c.close();
        }
        loops.close();
    }

    private TestClient login(long playerId) throws Exception {
        TestClient c = new TestClient(gateway.wsPort());
        TestClient.Packet p = c.call(DemoMsgId.Login_VALUE,
                LoginReq.newBuilder().setToken(tokens.sign(playerId, SID, System.currentTimeMillis() + 60_000)).build());
        assertEquals(0, p.code());
        assertEquals(playerId, LoginResp.parseFrom(p.body()).getPlayerId());
        return c;
    }

    private int echoNode(TestClient c) throws Exception {
        TestClient.Packet p = c.call(DemoMsgId.Echo_VALUE, EchoReq.newBuilder().setText("hi").build());
        assertEquals(0, p.code());
        return EchoResp.parseFrom(p.body()).getNodeId();
    }

    private long addGold(TestClient c, int amount) throws Exception {
        TestClient.Packet p = c.call(DemoMsgId.AddGold_VALUE, AddGoldReq.newBuilder().setAmount(amount).build());
        assertEquals(0, p.code());
        return AddGoldResp.parseFrom(p.body()).getGold();
    }

    private static void await(BooleanSupplier cond, String what) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                fail("等待超时: " + what);
            }
            Thread.sleep(50);
        }
    }

    @Test
    void rejectsUnauthenticatedAndBadToken() throws Exception {
        try (TestClient c = new TestClient(gateway.wsPort())) {
            assertEquals(FrameworkErrors.UNAUTHORIZED, c.call(DemoMsgId.Echo_VALUE, EchoReq.getDefaultInstance()).code());
            assertEquals(FrameworkErrors.UNAUTHORIZED,
                    c.call(DemoMsgId.Login_VALUE, LoginReq.newBuilder().setToken("forged.token").build()).code());
            // 心跳由网关本地应答，无需登录
            assertEquals(0, c.call(DemoMsgId.HeartBeat_VALUE, HeartBeatReq.getDefaultInstance()).code());
        }
    }

    @Test
    void businessErrorCodeAndPush() throws Exception {
        try (TestClient c = login(1)) {
            assertEquals(DemoController.ERR_BAD_AMOUNT,
                    c.call(DemoMsgId.AddGold_VALUE, AddGoldReq.newBuilder().setAmount(-1).build()).code());
            assertEquals(3, addGold(c, 3));
            TestClient.Packet push = c.push(2000);
            assertNotNull(push, "应收到 GoldPush 推送");
            assertEquals(DemoMsgId.GoldPush_VALUE, push.msgId());
            assertEquals(3, GoldPush.parseFrom(push.body()).getGold());
        }
    }

    @Test
    void migrationIsSeamlessForConnectedPlayer() throws Exception {
        try (TestClient c = login(42)) {
            int first = echoNode(c);
            assertEquals(10, addGold(c, 10));

            int target = first == 1 ? 2 : 1;
            assertTrue(Coordinator.migrate(store, SID, target));
            await(() -> {
                ShardOwner o = store.owner(SID);
                return o.nodeId() == target && !o.migrating();
            }, "分片迁移完成");

            // 同一条 ws 连接，请求已由新节点处理，数据已随迁移写回并在新节点加载
            assertEquals(target, echoNode(c));
            assertEquals(15, addGold(c, 5));
            ShardInfoResp info = ShardInfoResp.parseFrom(c.call(DemoMsgId.ShardInfo_VALUE, ShardInfoReq.getDefaultInstance()).body());
            assertEquals(SID, info.getShardId());
            assertEquals(1, info.getOnline());
            assertEquals(15, info.getTotalGoldAdded());
            assertTrue(c.isOpen(), "迁移过程中连接不应断开");
            assertEquals(0, (first == 1 ? logic1 : logic2).runtime().loadedPlayers(), "旧节点应已释放玩家");
        }
    }

    @Test
    void requestsDuringMigrationAreQueuedNotLost() throws Exception {
        try (TestClient c = login(43)) {
            int first = echoNode(c);
            int target = first == 1 ? 2 : 1;
            assertTrue(Coordinator.migrate(store, SID, target));
            // 迁移进行中持续发请求：全部成功、金币连续累加
            long gold = 0;
            for (int i = 0; i < 50; i++) {
                gold = addGold(c, 1);
            }
            assertEquals(50, gold);
            await(() -> store.owner(SID).nodeId() == target, "迁移完成");
            assertEquals(target, echoNode(c));
            assertEquals(51, addGold(c, 1));
        }
    }

    @Test
    void drainingNodeHandsOffAllShards() throws Exception {
        try (TestClient a = login(100); TestClient b = new TestClient(gateway.wsPort())) {
            // 第二个玩家在另一个服
            TestClient.Packet p = b.call(DemoMsgId.Login_VALUE, LoginReq.newBuilder()
                    .setToken(tokens.sign(200, 8, System.currentTimeMillis() + 60_000)).build());
            assertEquals(0, p.code());
            addGold(a, 1);
            addGold(b, 2);

            LogicNode victim = logic1.runtime().activeShards().isEmpty() ? logic2 : logic1;
            LogicNode survivor = victim == logic1 ? logic2 : logic1;
            victim.drain(true);
            await(victim::drained, "节点排空");
            await(() -> store.owner(SID).nodeId() == survivor.runtime().nodeId()
                    || !store.owner(SID).owned(), "分片转移");

            assertEquals(survivor.runtime().nodeId(), echoNode(a));
            assertEquals(survivor.runtime().nodeId(), echoNode(b));
            assertEquals(2, addGold(a, 1));
            assertEquals(4, addGold(b, 2));
            assertTrue(a.isOpen() && b.isOpen());
        }
    }

    @Test
    void duplicateLoginKicksOldSession() throws Exception {
        TestClient old = login(77);
        try (TestClient fresh = login(77)) {
            assertTrue(old.awaitClosed(5000), "旧连接应被顶号断开");
            assertEquals(0, fresh.call(DemoMsgId.Echo_VALUE, EchoReq.getDefaultInstance()).code());
        } finally {
            old.close();
        }
    }
}
