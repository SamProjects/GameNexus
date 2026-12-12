package com.haiwaidao.game.gameNexus.data;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.haiwaidao.game.gameNexus.core.runtime.DataEntity;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Gzip 压缩组件编解码器：继承 {@link ComponentCodec}，
 * 透明压缩/解压（兼容未压缩的旧数据），显著降低百级组件场景下的数据库存储体积与网络带宽。
 */
public class GzipComponentCodec extends ComponentCodec {

    public GzipComponentCodec() {
        super();
    }

    public GzipComponentCodec(ObjectMapper mapper) {
        super(mapper);
    }

    private static final int MIN_COMPRESS_BYTES = 512;

    @Override
    public byte[] encode(DataEntity component) {
        byte[] raw = super.encode(component);
        if (raw.length < MIN_COMPRESS_BYTES) {
            return raw;
        }
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream(raw.length / 2 + 16);
             GZIPOutputStream gz = new GZIPOutputStream(bos)) {
            gz.write(raw);
            gz.finish();
            return bos.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("Gzip 压缩组件失败: " + component.getClass().getSimpleName(), e);
        }
    }

    @Override
    public <T extends DataEntity> T decode(byte[] data, Class<T> type) {
        if (data != null && data.length >= 2 && data[0] == (byte) 0x1f && data[1] == (byte) 0x8b) {
            try (GZIPInputStream gz = new GZIPInputStream(new ByteArrayInputStream(data))) {
                data = gz.readAllBytes();
            } catch (IOException e) {
                throw new IllegalStateException("Gzip 解压组件失败: " + type.getSimpleName(), e);
            }
        }
        return super.decode(data, type);
    }
}
