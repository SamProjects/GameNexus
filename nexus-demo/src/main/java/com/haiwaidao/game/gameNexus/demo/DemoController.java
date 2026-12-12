package com.haiwaidao.game.gameNexus.demo;

import com.haiwaidao.game.gameNexus.core.annotation.GameController;
import com.haiwaidao.game.gameNexus.core.annotation.MsgHandler;
import com.haiwaidao.game.gameNexus.core.error.GameException;
import com.haiwaidao.game.gameNexus.core.event.EventBus;
import com.haiwaidao.game.gameNexus.core.runtime.Player;
import com.haiwaidao.game.gameNexus.core.runtime.RequestContext;
import com.haiwaidao.game.gameNexus.core.runtime.ShardContext;
import com.haiwaidao.game.gameNexus.demo.proto.*;

/**
 * 示例协议处理：没有任何协议号常量、没有注册代码。
 */
@GameController
public class DemoController {

    /** 业务错误码示例 */
    public static final int ERR_BAD_AMOUNT = 1001;

    private final EventBus events;

    public DemoController(EventBus events) {
        this.events = events;
    }

    /** 登录：网关已校验令牌并绑定玩家，这里只组装登录数据。 */
    @MsgHandler
    public LoginResp login(Player player, LoginReq req, RequestContext ctx) {
        Wallet w = player.getAndMarkDirty(Wallet.class);
        w.loginCount++;
        return LoginResp.newBuilder()
                .setPlayerId(player.id())
                .setSid(player.sid())
                .setNodeId(nodeId(player))
                .setGold(w.gold)
                .build();
    }

    @MsgHandler
    public EchoResp echo(Player player, EchoReq req) {
        return EchoResp.newBuilder().setText(req.getText()).setNodeId(nodeId(player)).build();
    }

    @MsgHandler
    public AddGoldResp addGold(Player player, AddGoldReq req) {
        GameException.check(req.getAmount() > 0, ERR_BAD_AMOUNT);
        Wallet w = player.getAndMarkDirty(Wallet.class);
        w.gold += req.getAmount();
        player.push(GoldPush.newBuilder().setGold(w.gold).build());
        events.publish(new GoldAddedEvent(player, req.getAmount()));
        return AddGoldResp.newBuilder().setGold(w.gold).build();
    }

    /** 服级协议：在分片 Actor 中执行。 */
    @MsgHandler(target = MsgHandler.ExecTarget.SHARD)
    public ShardInfoResp shardInfo(ShardContext shard, ShardInfoReq req) {
        return ShardInfoResp.newBuilder()
                .setShardId(shard.shardId())
                .setOnline(shard.onlineCount())
                .setTotalGoldAdded(shard.getAndMarkDirty(ShardStats.class).totalGoldAdded)
                .build();
    }

    private static int nodeId(Player player) {
        return player.shard().nodeId();
    }
}
