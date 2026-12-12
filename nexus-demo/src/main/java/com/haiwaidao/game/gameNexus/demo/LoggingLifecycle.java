package com.haiwaidao.game.gameNexus.demo;

import com.haiwaidao.game.gameNexus.core.runtime.Player;
import com.haiwaidao.game.gameNexus.core.runtime.spi.PlayerLifecycle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** 生命周期钩子示例。 */
@Component
public class LoggingLifecycle implements PlayerLifecycle {

    private static final Logger log = LoggerFactory.getLogger(LoggingLifecycle.class);

    @Override
    public void onAttach(Player player, boolean resumed) {
        log.info("{} {} @node {}", player, resumed ? "会话恢复(迁移)" : "登录", player.shard().nodeId());
    }

    @Override
    public void onDetach(Player player) {
        log.info("{} 离线", player);
    }

    @Override
    public void onUnload(Player player) {
        log.info("{} 从节点 {} 卸载", player, player.shard().nodeId());
    }
}
