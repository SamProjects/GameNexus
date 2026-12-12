package com.haiwaidao.game.gameNexus.core.annotation;

import java.lang.annotation.*;

/**
 * 标记协议处理类。Spring 环境下同时是一个组件（被 starter 的组件扫描发现），
 * 其中的 {@link MsgHandler} 方法自动注册到分发器。
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface GameController {
}
