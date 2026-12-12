package com.haiwaidao.game.gameNexus.data;

import java.lang.annotation.*;

/**
 * 组件在存储中的名字（默认为类的简单名）。重命名/移动类时用它保持存储兼容。
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface ComponentName {
    String value();
}
