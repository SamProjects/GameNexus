package com.haiwaidao.game.gameNexus.core.runtime;

import com.google.protobuf.Message;
import com.haiwaidao.game.gameNexus.core.actor.Actor;

import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * 玩家的线程安全引用：可在任意线程/Actor 中使用（如分片 Actor 中的排行、公会系统）。
 * 修改玩家数据请用 {@link #tell}/{@link #ask} 切到玩家 Actor 内执行。
 */
public final class PlayerRef {

    private final long id;
    private final int sid;
    private final int shardId;
    private final Actor actor;
    private final Player player;
    private final LogicRuntime node;

    PlayerRef(long id, int sid, int shardId, Actor actor, Player player, LogicRuntime node) {
        this.id = id;
        this.sid = sid;
        this.shardId = shardId;
        this.actor = actor;
        this.player = player;
        this.node = node;
    }

    public long id() {
        return id;
    }

    public int sid() {
        return sid;
    }

    public int shardId() {
        return shardId;
    }

    public boolean online() {
        return player.session != null && !player.unloaded;
    }

    public void push(Message msg) {
        PlayerSession s = player.session;
        if (s != null) {
            node.send(s, 0, msg, 0);
        }
    }

    /** 在玩家 Actor 中执行；玩家已卸载或邮箱满返回 false。 */
    public boolean tell(Consumer<Player> action) {
        if (player.unloaded) {
            return false;
        }
        return actor.tell(() -> {
            if (!player.unloaded) {
                action.accept(player);
            }
        });
    }

    public <T> CompletableFuture<T> ask(Function<Player, T> fn) {
        return actor.ask(() -> {
            if (player.unloaded) {
                throw new IllegalStateException("player unloaded: " + id);
            }
            return fn.apply(player);
        });
    }
}
