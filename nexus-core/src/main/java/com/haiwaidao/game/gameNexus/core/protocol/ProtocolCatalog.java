package com.haiwaidao.game.gameNexus.core.protocol;

import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import com.google.protobuf.ProtocolMessageEnum;

import java.util.*;

/**
 * 协议目录：msgId ↔ 消息类型 ↔ 解析器。
 *
 * <p>默认按命名约定从协议号枚举自动生成，无需手写任何映射：
 * 枚举常量 {@code Login = 10001} 会在给定包中查找 {@code LoginReq}（请求）、
 * {@code LoginResp}（响应）、{@code Login}（推送/通知）。
 * 不符合约定的协议用 {@link Builder#request}/{@link Builder#push} 显式登记。</p>
 *
 * <p>构建完成后不可变，线程安全。</p>
 */
public final class ProtocolCatalog {

    public record MessageType(int msgId, Class<? extends Message> type, Parser<? extends Message> parser) {
    }

    private final Map<Integer, MessageType> requests;
    private final Map<Class<?>, Integer> idByClass;

    private ProtocolCatalog(Map<Integer, MessageType> requests, Map<Class<?>, Integer> idByClass) {
        this.requests = Map.copyOf(requests);
        this.idByClass = Map.copyOf(idByClass);
    }

    public static Builder builder() {
        return new Builder();
    }

    /** 请求消息类型；未登记返回 null。 */
    public MessageType request(int msgId) {
        return requests.get(msgId);
    }

    /** 任意已登记消息类（请求/响应/推送）的协议号；未登记返回 -1。 */
    public int idOf(Class<?> type) {
        Integer id = idByClass.get(type);
        return id == null ? -1 : id;
    }

    public int requireIdOf(Class<?> type) {
        int id = idOf(type);
        if (id < 0) {
            throw new IllegalStateException("消息未登记协议号: " + type.getName()
                    + "（检查协议号枚举命名约定或使用 ProtocolCatalogCustomizer 显式登记）");
        }
        return id;
    }

    public int size() {
        return idByClass.size();
    }

    public static final class Builder {
        private final Map<Integer, MessageType> requests = new HashMap<>();
        private final Map<Class<?>, Integer> idByClass = new HashMap<>();
        private ClassLoader classLoader = Thread.currentThread().getContextClassLoader();

        public Builder classLoader(ClassLoader cl) {
            this.classLoader = cl;
            return this;
        }

        /**
         * 按命名约定扫描协议号枚举。
         *
         * @param idEnum   protobuf 生成的协议号枚举（如 MsgId）
         * @param packages 生成的消息类所在 Java 包（java_multiple_files=true 时即 java_package）；
         *                 未开启 multiple_files 时传入外部类全名 + "$"
         */
        public Builder scanEnum(Class<? extends ProtocolMessageEnum> idEnum, Collection<String> packages) {
            Object[] constants = idEnum.getEnumConstants();
            if (constants == null) {
                throw new IllegalArgumentException(idEnum + " 不是枚举");
            }
            for (Object c : constants) {
                String name = ((Enum<?>) c).name();
                if ("UNRECOGNIZED".equals(name)) {
                    continue;
                }
                int id = ((ProtocolMessageEnum) c).getNumber();
                if (id <= 0) {
                    continue;
                }
                Class<? extends Message> req = find(packages, name + "Req");
                Class<? extends Message> resp = find(packages, name + "Resp");
                Class<? extends Message> plain = find(packages, name);
                if (req != null) {
                    request(id, req);
                }
                if (resp != null) {
                    bind(resp, id);
                }
                if (plain != null) {
                    bind(plain, id);
                }
            }
            return this;
        }

        public Builder scanEnum(Class<? extends ProtocolMessageEnum> idEnum, String... packages) {
            return scanEnum(idEnum, Arrays.asList(packages));
        }

        /** 显式登记请求消息（同时作为分发入口）。 */
        public Builder request(int msgId, Class<? extends Message> type) {
            MessageType old = requests.put(msgId, new MessageType(msgId, type, parserOf(type)));
            if (old != null && old.type() != type) {
                throw new IllegalStateException("协议号 " + msgId + " 重复: " + old.type().getName() + " / " + type.getName());
            }
            bind(type, msgId);
            return this;
        }

        /** 显式登记响应/推送消息。 */
        public Builder push(int msgId, Class<? extends Message> type) {
            bind(type, msgId);
            return this;
        }

        private void bind(Class<? extends Message> type, int msgId) {
            Integer old = idByClass.putIfAbsent(type, msgId);
            if (old != null && old != msgId) {
                throw new IllegalStateException(type.getName() + " 同时对应协议号 " + old + " 与 " + msgId);
            }
        }

        public ProtocolCatalog build() {
            return new ProtocolCatalog(requests, idByClass);
        }

        @SuppressWarnings("unchecked")
        private Class<? extends Message> find(Collection<String> packages, String simpleName) {
            for (String pkg : packages) {
                String fqcn = pkg.endsWith("$") ? pkg + simpleName : pkg + "." + simpleName;
                try {
                    Class<?> c = Class.forName(fqcn, false, classLoader);
                    if (Message.class.isAssignableFrom(c)) {
                        return (Class<? extends Message>) c;
                    }
                } catch (ClassNotFoundException ignored) {
                    // 约定未命中，继续
                }
            }
            return null;
        }

        @SuppressWarnings("unchecked")
        private static Parser<? extends Message> parserOf(Class<? extends Message> type) {
            try {
                Message def = (Message) type.getMethod("getDefaultInstance").invoke(null);
                return (Parser<? extends Message>) def.getParserForType();
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException("无法获取解析器: " + type.getName(), e);
            }
        }
    }
}
