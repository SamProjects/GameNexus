package com.haiwaidao.game.gameNexus.data;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.haiwaidao.game.gameNexus.core.runtime.DataEntity;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 组件编解码：默认 JSON（按字段，不依赖 getter/setter；新增字段向后兼容）。
 * 需要更紧凑可替换为 protobuf / kryo 等实现。
 */
public class ComponentCodec {

    private final ObjectMapper mapper;
    private final ConcurrentHashMap<Class<?>, String> names = new ConcurrentHashMap<>();

    public ComponentCodec() {
        this(new ObjectMapper()
                .setVisibility(PropertyAccessor.ALL, JsonAutoDetect.Visibility.NONE)
                .setVisibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY)
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
                .configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false));
    }

    public ComponentCodec(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public String nameOf(Class<?> type) {
        return names.computeIfAbsent(type, t -> {
            ComponentName n = t.getAnnotation(ComponentName.class);
            return n != null ? n.value() : t.getSimpleName();
        });
    }

    public byte[] encode(DataEntity c) {
        try {
            return mapper.writeValueAsBytes(c);
        } catch (IOException e) {
            throw new UncheckedIOException("组件序列化失败: " + c.getClass().getName(), e);
        }
    }

    public <T extends DataEntity> T decode(byte[] data, Class<T> type) {
        try {
            return mapper.readValue(data, type);
        } catch (IOException e) {
            throw new UncheckedIOException("组件反序列化失败: " + type.getName(), e);
        }
    }
}
