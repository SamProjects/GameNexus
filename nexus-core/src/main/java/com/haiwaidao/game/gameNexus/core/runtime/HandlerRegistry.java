package com.haiwaidao.game.gameNexus.core.runtime;

import com.google.protobuf.Message;
import com.haiwaidao.game.gameNexus.core.annotation.MsgHandler;
import com.haiwaidao.game.gameNexus.core.protocol.ProtocolCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletionStage;

/**
 * 扫描 {@link MsgHandler} 方法并建立 msgId → 处理器 的表。启动期构建，运行期只读。
 */
public final class HandlerRegistry {

    private static final Logger log = LoggerFactory.getLogger(HandlerRegistry.class);

    enum ArgKind { REQUEST, PLAYER, PLAYER_REF, SHARD, CONTEXT }

    record Handler(int msgId, MsgHandler.ExecTarget target, MethodHandle invoker, ArgKind[] args,
                   boolean async, String desc) {
    }

    private final ProtocolCatalog catalog;
    private final Map<Integer, Handler> handlers = new HashMap<>();

    public HandlerRegistry(ProtocolCatalog catalog) {
        this.catalog = catalog;
    }

    public void register(Object bean) {
        Class<?> cls = bean.getClass();
        for (Method m : cls.getMethods()) {
            MsgHandler ann = m.getAnnotation(MsgHandler.class);
            if (ann != null) {
                register(bean, m, ann);
            }
        }
    }

    private void register(Object bean, Method m, MsgHandler ann) {
        Class<?>[] ps = m.getParameterTypes();
        ArgKind[] kinds = new ArgKind[ps.length];
        Class<?> reqType = null;
        for (int i = 0; i < ps.length; i++) {
            Class<?> p = ps[i];
            if (Message.class.isAssignableFrom(p)) {
                kinds[i] = ArgKind.REQUEST;
                reqType = p;
            } else if (p == Player.class) {
                kinds[i] = ArgKind.PLAYER;
            } else if (p == PlayerRef.class) {
                kinds[i] = ArgKind.PLAYER_REF;
            } else if (p == ShardContext.class) {
                kinds[i] = ArgKind.SHARD;
            } else if (p == RequestContext.class) {
                kinds[i] = ArgKind.CONTEXT;
            } else {
                throw new IllegalStateException("不支持的处理方法参数类型 " + p.getName() + " : " + m);
            }
        }
        if (ann.target() == MsgHandler.ExecTarget.SHARD) {
            for (ArgKind k : kinds) {
                if (k == ArgKind.PLAYER) {
                    throw new IllegalStateException("target=SHARD 的处理方法不能注入 Player（请用 PlayerRef）: " + m);
                }
            }
        }
        int msgId = ann.value();
        if (msgId < 0) {
            if (reqType == null) {
                throw new IllegalStateException("无法推断协议号（没有请求消息参数），请指定 @MsgHandler(value): " + m);
            }
            msgId = catalog.idOf(reqType);
            if (msgId < 0) {
                throw new IllegalStateException("请求类型未在协议目录中登记: " + reqType.getName() + " @ " + m);
            }
        }
        if (catalog.request(msgId) == null) {
            throw new IllegalStateException("协议号 " + msgId + " 没有登记请求消息类型: " + m);
        }
        if (reqType != null && catalog.request(msgId).type() != reqType) {
            throw new IllegalStateException("协议号 " + msgId + " 的请求类型是 "
                    + catalog.request(msgId).type().getName() + "，与方法参数不符: " + m);
        }
        Class<?> ret = m.getReturnType();
        boolean async = CompletionStage.class.isAssignableFrom(ret);
        if (!async && ret != void.class && !Message.class.isAssignableFrom(ret)) {
            throw new IllegalStateException("处理方法返回值必须是 protobuf 消息 / void / CompletionStage: " + m);
        }
        MethodHandle h;
        try {
            m.setAccessible(true);
            h = MethodHandles.lookup().unreflect(m).bindTo(bean).asSpreader(Object[].class, ps.length);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
        String desc = bean.getClass().getSimpleName() + "#" + m.getName();
        Handler old = handlers.putIfAbsent(msgId, new Handler(msgId, ann.target(), h, kinds, async, desc));
        if (old != null) {
            throw new IllegalStateException("协议号 " + msgId + " 重复注册: " + old.desc() + " / " + desc);
        }
        log.debug("注册协议处理 {} -> {}", msgId, desc);
    }

    Handler get(int msgId) {
        return handlers.get(msgId);
    }

    public int size() {
        return handlers.size();
    }
}
