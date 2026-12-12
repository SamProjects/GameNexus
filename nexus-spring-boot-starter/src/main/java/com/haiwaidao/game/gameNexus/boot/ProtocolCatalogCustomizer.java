package com.haiwaidao.game.gameNexus.boot;

import com.haiwaidao.game.gameNexus.core.protocol.ProtocolCatalog;

/**
 * 对协议目录做补充登记（不符合命名约定的协议、额外的协议号枚举等）。声明为 Bean 即生效。
 */
@FunctionalInterface
public interface ProtocolCatalogCustomizer {
    void customize(ProtocolCatalog.Builder builder);
}
