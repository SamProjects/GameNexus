package com.haiwaidao.game.gameNexus.core.annotation;

import java.lang.annotation.*;

/**
 * 协议处理方法。
 *
 * <p>参数（顺序任意，均可选）：请求消息、{@code Player}、{@code PlayerRef}、{@code ShardContext}、
 * {@code RequestContext}。返回值：响应消息 / void / {@code CompletionStage<响应>}。</p>
 *
 * <p>协议号默认由请求消息类型推断（见 ProtocolCatalog），也可用 {@link #value()} 指定。</p>
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface MsgHandler {

    /** 协议号；-1 表示由请求参数类型推断。 */
    int value() default -1;

    /** 在哪个 Actor 中执行。 */
    ExecTarget target() default ExecTarget.PLAYER;

    enum ExecTarget {
        /** 玩家 Actor：可修改该玩家数据（默认） */
        PLAYER,
        /** 分片 Actor：服级系统（排行、公会、拍卖等），不可直接修改 Player，只能拿到 PlayerRef */
        SHARD
    }
}
