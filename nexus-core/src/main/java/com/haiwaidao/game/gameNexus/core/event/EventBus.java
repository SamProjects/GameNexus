package com.haiwaidao.game.gameNexus.core.event;

import com.haiwaidao.game.gameNexus.core.annotation.Subscribe;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Method;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 进程内同步事件总线。监听器在发布者线程中执行（玩家事件即在玩家 Actor 中），
 * 因此监听器可以安全修改事件里携带的 Player。监听器异常被记录，不影响其他监听器。
 */
public final class EventBus {

    private static final Logger log = LoggerFactory.getLogger(EventBus.class);

    private record Listener(Object bean, MethodHandle handle, int order, String desc) {
    }

    private final Map<Class<?>, List<Listener>> byType = new ConcurrentHashMap<>();
    /** 事件类型 → 解析后的监听器（含父类/接口），首次发布时计算 */
    private final Map<Class<?>, List<Listener>> resolved = new ConcurrentHashMap<>();

    public void register(Object bean) {
        for (Method m : bean.getClass().getMethods()) {
            Subscribe sub = m.getAnnotation(Subscribe.class);
            if (sub == null) {
                continue;
            }
            if (m.getParameterCount() != 1) {
                throw new IllegalStateException("@Subscribe 方法必须只有一个参数: " + m);
            }
            try {
                m.setAccessible(true);
                MethodHandle h = MethodHandles.lookup().unreflect(m).bindTo(bean);
                Listener l = new Listener(bean, h, sub.order(), m.toString());
                byType.computeIfAbsent(m.getParameterTypes()[0],
                        k -> new java.util.concurrent.CopyOnWriteArrayList<>()).add(l);
            } catch (IllegalAccessException e) {
                throw new IllegalStateException(e);
            }
        }
        resolved.clear();
    }

    /** 注销指定 bean 上的所有事件监听器，防止动态对象内存泄漏。 */
    public void unregister(Object bean) {
        if (bean == null) {
            return;
        }
        byType.values().forEach(list -> list.removeIf(l -> l.bean() == bean));
        resolved.clear();
    }

    public void publish(Object event) {
        for (Listener l : listeners(event.getClass())) {
            try {
                l.handle.invoke(event);
            } catch (Throwable e) {
                log.error("事件监听异常 {} <- {}", l.desc, event.getClass().getSimpleName(), e);
            }
        }
    }

    private List<Listener> listeners(Class<?> type) {
        return resolved.computeIfAbsent(type, t -> {
            List<Listener> out = new ArrayList<>();
            byType.forEach((k, v) -> {
                if (k.isAssignableFrom(t)) {
                    out.addAll(v);
                }
            });
            out.sort(Comparator.comparingInt(Listener::order));
            return List.copyOf(out);
        });
    }
}
