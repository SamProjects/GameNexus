package com.haiwaidao.game.gameNexus.demo;

import com.haiwaidao.game.gameNexus.core.runtime.Player;

public record GoldAddedEvent(Player player, int amount) {
}
