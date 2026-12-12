package com.haiwaidao.game.gameNexus.boot;

import com.google.protobuf.ProtocolMessageEnum;
import com.haiwaidao.game.gameNexus.cluster.ClusterStore;
import com.haiwaidao.game.gameNexus.cluster.LocalClusterStore;
import com.haiwaidao.game.gameNexus.cluster.RedisClusterStore;
import com.haiwaidao.game.gameNexus.core.event.EventBus;
import com.haiwaidao.game.gameNexus.core.protocol.ProtocolCatalog;
import com.haiwaidao.game.gameNexus.core.runtime.spi.DataStore;
import com.haiwaidao.game.gameNexus.data.ComponentCodec;
import com.haiwaidao.game.gameNexus.data.InMemoryDataStore;
import com.haiwaidao.game.gameNexus.data.JdbcDataStore;
import com.haiwaidao.game.gameNexus.net.NettyLoops;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;

import javax.sql.DataSource;

/**
 * GameNexus 自动装配：引入 starter + 配置 gamenexus.* 即可启动。
 * 所有 Bean 均可被业务覆盖（@ConditionalOnMissingBean）。
 */
@AutoConfiguration(afterName = "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration")
@EnableConfigurationProperties(NexusProperties.class)
public class NexusAutoConfiguration {

    @Bean
    public static GameControllerScanner gameControllerScanner() {
        return new GameControllerScanner();
    }

    @Bean
    @ConditionalOnMissingBean
    public com.haiwaidao.game.gameNexus.core.config.ConfigStore configStore() {
        return new com.haiwaidao.game.gameNexus.core.config.ConfigStore();
    }

    @Bean
    @ConditionalOnMissingBean
    public ProtocolCatalog protocolCatalog(NexusProperties props, ObjectProvider<ProtocolCatalogCustomizer> customizers) {
        com.haiwaidao.game.gameNexus.core.actor.Actor.setGuardMode(props.getActor().getGuardMode());
        com.haiwaidao.game.gameNexus.core.actor.Actor.setSlowTaskThresholdMillis(props.getActor().getSlowTaskThresholdMs());
        ProtocolCatalog.Builder b = ProtocolCatalog.builder();
        String idEnum = props.getProtocol().getIdEnum();
        if (idEnum != null && !idEnum.isBlank()) {
            try {
                Class<?> c = Class.forName(idEnum, true, Thread.currentThread().getContextClassLoader());
                @SuppressWarnings("unchecked")
                Class<? extends ProtocolMessageEnum> e = (Class<? extends ProtocolMessageEnum>) c;
                b.scanEnum(e, props.getProtocol().getMessagePackages());
            } catch (ClassNotFoundException ex) {
                throw new IllegalStateException("找不到协议号枚举 " + idEnum, ex);
            }
        }
        customizers.orderedStream().forEach(c -> c.customize(b));
        return b.build();
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public ClusterStore clusterStore(NexusProperties props) {
        NexusProperties.Cluster c = props.getCluster();
        return switch (c.getStore().toLowerCase()) {
            case "redis" -> new RedisClusterStore(c.getRedisUri(), c.getNamespace());
            case "local" -> new LocalClusterStore();
            default -> throw new IllegalStateException("未知 gamenexus.cluster.store: " + c.getStore());
        };
    }

    @Bean
    @ConditionalOnMissingBean
    public ComponentCodec componentCodec() {
        return new ComponentCodec();
    }

    @Bean
    @ConditionalOnMissingBean
    public DataStore dataStore(NexusProperties props, ComponentCodec codec, ObjectProvider<DataSource> dataSource) {
        NexusProperties.Data d = props.getData();
        if ("jdbc".equalsIgnoreCase(d.getStore())) {
            DataSource ds = dataSource.getIfAvailable(() -> {
                throw new IllegalStateException("gamenexus.data.store=jdbc 需要配置 spring.datasource");
            });
            JdbcDataStore s = new JdbcDataStore(ds, codec, d.getTable());
            if (d.isCreateTable()) {
                s.createTableIfAbsent(d.getBlobType());
            }
            return s;
        }
        return new InMemoryDataStore(codec);
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public NettyLoops nettyLoops(NexusProperties props) {
        int n = props.getNode().getIoThreads();
        return new NettyLoops(n > 0 ? n : Runtime.getRuntime().availableProcessors() * 2);
    }

    @Bean
    @ConditionalOnMissingBean
    public GameNexusServer gameNexusServer(NexusProperties props, ApplicationContext ctx, ProtocolCatalog catalog,
                                           ClusterStore store, DataStore dataStore, NettyLoops loops) {
        return new GameNexusServer(props, ctx, catalog, store, dataStore, loops);
    }

    /** 业务代码可注入 EventBus 发布事件 */
    @Bean
    public EventBus nexusEventBus(GameNexusServer server) {
        return server.events();
    }
}
