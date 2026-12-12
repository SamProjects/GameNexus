package com.haiwaidao.game.gameNexus.demo;

import com.haiwaidao.game.gameNexus.core.runtime.DataEntity;

/** 示例玩家组件：普通 POJO，自动持久化。 */
public class Wallet implements DataEntity {
    public long gold;
    public int loginCount;
}
