package io.github.ggbnffj.holdfast.springboot.internal;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.port.JsonCodec;

import java.util.Objects;

/**
 * JSON 端口的 Jackson 2 适配：starter 里唯一的 Jackson 接触点。
 *
 * 职责说明：
 * 编码与解码都委托给线程安全的 ObjectMapper；失败时转成带类型名的 IllegalArgumentException，
 * 不把 Jackson 的异常类型泄漏到内核。内核本身不依赖 Jackson。
 *
 * 约束说明：
 * 属于 starter 内部，不在公开面上。ObjectMapper 的配置由宿主或自动装配决定。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class JacksonJsonCodec implements JsonCodec {

    /** 编码失败时的说明前缀。 */
    private static final String ENCODE_FAILED = "JSON 编码失败：";

    /** 解码失败时的说明前缀。 */
    private static final String DECODE_FAILED = "JSON 解码失败：";

    /** Jackson 的对象映射器。 */
    private final ObjectMapper mapper;

    /**
     * 用对象映射器构造。
     *
     * @param mapper 对象映射器
     */
    public JacksonJsonCodec(ObjectMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper, "对象映射器不能为空");
    }

    /**
     * 把一个对象编码成 JSON 文本。接口说明见 JSON 端口。
     *
     * @param value 要编码的对象
     * @return JSON 文本
     */
    @Override
    public String encode(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException exception) {
            String type = value == null ? "null" : value.getClass().getName();
            throw new IllegalArgumentException(ENCODE_FAILED + type, exception);
        }
    }

    /**
     * 把 JSON 文本解码成目标类型。接口说明见 JSON 端口。
     *
     * @param json JSON 文本
     * @param type 目标类型
     * @param <T>  目标类型
     * @return 解码结果
     */
    @Override
    public <T> T decode(String json, Class<T> type) {
        try {
            return mapper.readValue(json, type);
        } catch (JsonProcessingException exception) {
            throw new IllegalArgumentException(DECODE_FAILED + type.getName(), exception);
        }
    }
}
