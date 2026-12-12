package com.haiwaidao.game.gameNexus.demo;

import com.haiwaidao.game.gameNexus.core.annotation.Subscribe;
import com.haiwaidao.game.gameNexus.core.runtime.ShardContext;
import org.springframework.stereotype.Component;

/**
 * 事件监听示例：玩家 Actor 中发布的事件，在这里切换到分片 Actor 累计服级统计。
 */
@Component
public class ShardStatsListener {

    @Subscribe
    public void onGoldAdded(GoldAddedEvent e) {
        ShardContext shard = e.player().shard();
        int amount = e.amount();
        shard.tell(() -> shard.getAndMarkDirty(ShardStats.class).totalGoldAdded += amount);
    }
}
