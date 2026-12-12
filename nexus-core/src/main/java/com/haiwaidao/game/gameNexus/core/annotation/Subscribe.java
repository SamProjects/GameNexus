package com.haiwaidao.game.gameNexus.core.annotation;

import java.lang.annotation.*;

/**
 * 事件监听方法：唯一参数为事件类型，在发布者所在线程（通常是玩家 Actor）中同步执行。
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface Subscribe {
    /** 越小越先执行 */
    int order() default 0;
}
