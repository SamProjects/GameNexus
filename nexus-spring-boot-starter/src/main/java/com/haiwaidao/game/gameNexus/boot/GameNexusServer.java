package com.haiwaidao.game.gameNexus.boot;

import com.haiwaidao.game.gameNexus.cluster.ClusterStore;
import com.haiwaidao.game.gameNexus.cluster.gateway.AuthProvider;
import com.haiwaidao.game.gameNexus.cluster.gateway.GatewayNode;
import com.haiwaidao.game.gameNexus.cluster.gateway.ShardResolver;
import com.haiwaidao.game.gameNexus.cluster.logic.Coordinator;
import com.haiwaidao.game.gameNexus.cluster.logic.LogicNode;
import com.haiwaidao.game.gameNexus.core.annotation.GameController;
import com.haiwaidao.game.gameNexus.core.annotation.Subscribe;
import com.haiwaidao.game.gameNexus.core.event.EventBus;
import com.haiwaidao.game.gameNexus.core.protocol.ProtocolCatalog;
import com.haiwaidao.game.gameNexus.core.runtime.HandlerRegistry;
import com.haiwaidao.game.gameNexus.core.runtime.LogicRuntime;
import com.haiwaidao.game.gameNexus.core.runtime.spi.DataStore;
import com.haiwaidao.game.gameNexus.core.runtime.spi.PlayerLifecycle;
import com.haiwaidao.game.gameNexus.net.NettyLoops;
import com.haiwaidao.game.gameNexus.net.ws.WsServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.support.AopUtils;
import org.springframework.context.ApplicationContext;
import org.springframework.context.SmartLifecycle;

import java.lang.reflect.Method;
import java.util.List;

/**
 * 按角色启动 Logic 节点 / 网关节点；Spring 容器关闭时先停网关、再停 Logic（写回全部数据）。
 */
public class GameNexusServer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(GameNexusServer.class);

    private final NexusProperties props;
    private final ApplicationContext ctx;
    private final ProtocolCatalog catalog;
    private final ClusterStore store;
    private final DataStore dataStore;
    private final NettyLoops loops;
    private final EventBus events = new EventBus();

    private volatile LogicNode logicNode;
    private volatile GatewayNode gatewayNode;
    private volatile boolean running;

    public GameNexusServer(NexusProperties props, ApplicationContext ctx, ProtocolCatalog catalog,
                           ClusterStore store, DataStore dataStore, NettyLoops loops) {
        this.props = props;
        this.ctx = ctx;
        this.catalog = catalog;
        this.store = store;
        this.dataStore = dataStore;
        this.loops = loops;
    }

    @Override
    public void start() {
        NexusProperties.Role role = props.getNode().getRole();
        registerSubscribers();
        if (role == NexusProperties.Role.LOGIC || role == NexusProperties.Role.ALL) {
            startLogic();
        }
        if (role == NexusProperties.Role.GATEWAY || role == NexusProperties.Role.ALL) {
            startGateway();
        }
        running = true;
    }

    private void registerSubscribers() {
        for (String name : ctx.getBeanDefinitionNames()) {
            Class<?> type = ctx.getType(name);
            if (type == null) {
                continue;
            }
            Class<?> user = AopUtils.isAopProxy(type) ? AopUtils.getTargetClass(type) : type;
            for (Method m : user.getMethods()) {
                if (m.isAnnotationPresent(Subscribe.class)) {
                    events.register(ctx.getBean(name));
                    break;
                }
            }
        }
    }

    private void startLogic() {
        NexusProperties.Logic l = props.getLogic();
        HandlerRegistry handlers = new HandlerRegistry(catalog);
        ctx.getBeansWithAnnotation(GameController.class).values().forEach(handlers::register);
        List<PlayerLifecycle> lifecycles = ctx.getBeanProvider(PlayerLifecycle.class).orderedStream().toList();
        LogicRuntime runtime = new LogicRuntime(new LogicRuntime.Config(props.getNode().getId(),
                l.getPlayerMailbox(), l.getShardMailbox(), l.getOfflineGrace(), l.getFlushInterval(),
                l.getIdleShardTimeout(), l.getMaxOfflinePlayers(), l.getTickInterval()),
                catalog, handlers, events, dataStore, lifecycles);
        Coordinator.Options co = new Coordinator.Options(props.getCluster().getNodeTtl(), l.getPerShardWeight(),
                l.getMaxConcurrentMigrations(), l.isRebalance(), l.getRebalanceMinDiff(), l.getRebalanceRatio());
        logicNode = new LogicNode(new LogicNode.Options(props.getNode().getId(), l.getBindHost(),
                props.getNode().getAdvertiseHost(), l.getPort(), java.time.Duration.ofSeconds(2),
                props.getCluster().getNodeTtl(), co), runtime, store, loops);
    }

    private void startGateway() {
        NexusProperties.Gateway g = props.getGateway();
        AuthProvider auth = ctx.getBeanProvider(AuthProvider.class).getIfAvailable(() -> {
            throw new IllegalStateException("网关需要一个 AuthProvider Bean（登录令牌校验由游戏实现）");
        });
        ShardResolver resolver = ctx.getBeanProvider(ShardResolver.class).getIfAvailable(() -> ShardResolver.HOME);
        // 单进程模式下网关与 Logic 共用编号空间：网关号 = 节点号 + 10000
        int gatewayId = props.getNode().getRole() == NexusProperties.Role.ALL
                ? props.getNode().getId() + 10_000 : props.getNode().getId();
        WsServer.Options ws = new WsServer.Options(g.getBindHost(), g.getWsPort(), g.getWsPath(), g.getMaxFrameBytes(),
                g.getReadIdleSeconds(), g.getMaxPacketsPerSecond(), 64 * 1024, 512 * 1024);
        gatewayNode = new GatewayNode(new GatewayNode.Options(gatewayId, props.getNode().getAdvertiseHost(), ws,
                g.getHeartbeatMsgId(), g.getLoginMsgIds(), g.getPendingTimeout(), g.getMaxPendingPerShard(),
                props.getLogic().getPerShardWeight(), props.getCluster().getNodeTtl()), store, loops, auth, resolver);
    }

    @Override
    public void stop() {
        running = false;
        if (gatewayNode != null) {
            gatewayNode.close();
        }
        if (logicNode != null) {
            log.info("Logic 节点停机：释放分片并写回数据…");
            logicNode.close();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    public LogicNode logicNode() {
        return logicNode;
    }

    public GatewayNode gatewayNode() {
        return gatewayNode;
    }

    public EventBus events() {
        return events;
    }

    public ProtocolCatalog catalog() {
        return catalog;
    }
}
