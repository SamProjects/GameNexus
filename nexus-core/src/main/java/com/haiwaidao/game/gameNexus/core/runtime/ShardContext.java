package com.haiwaidao.game.gameNexus.core.runtime;

import com.google.protobuf.Message;

import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * 分片（一个服 / 一组合服）上下文。服级系统（排行、公会、拍卖、世界聊天）的状态挂在这里，
 * 在分片 Actor 中串行访问。
 */
public interface ShardContext {

    int shardId();

    /** 当前承载本分片的 Logic 节点号 */
    int nodeId();

    /** 当前持有的分片 epoch（每次换主 +1） */
    long epoch();

    /** 本分片当前在本节点上的在线人数 */
    int onlineCount();

    /** 本分片在本节点上已加载的玩家（含离线宽限期内的）；只读快照 */
    Collection<PlayerRef> players();

    PlayerRef player(long playerId);

    /** 分片级持久化组件（仅限分片 Actor 中访问），取出即标脏。 */
    <T extends DataEntity> T getAndMarkDirty(Class<T> type);

    /** 分片级内存状态（不持久化，分片卸载即释放；仅限分片 Actor 中访问）。 */
    <T> T state(Class<T> type, Supplier<T> factory);

    /** 在分片 Actor 中执行。 */
    boolean tell(Runnable task);

    <T> CompletableFuture<T> ask(Supplier<T> task);

    /** 广播给本分片所有在线玩家。 */
    void broadcast(Message msg);

    /**
     * 在目标玩家 Actor 内串行执行操作（支持在线与离线玩家：离线时按需加载，修改的 DataEntity 自动标脏写回）。
     */
    boolean tellPlayer(long playerId, int sid, java.util.function.Consumer<Player> action);

    /**
     * 在目标玩家 Actor 内串行执行操作并返回结果（支持在线与离线玩家）。
     */
    <T> CompletableFuture<T> askPlayer(long playerId, int sid, java.util.function.Function<Player, T> action);
}
