package io.github.ggbnffj.holdfast.model.openai;

import java.net.URI;
import java.util.Objects;

/**
 * OpenAI 兼容渠道的配置：一个服务地址、一个模型名与可选的密钥。
 *
 * 职责说明：
 * 地址是渠道的根地址，例如 https://api.example.com/v1，适配器在它后面接上聊天补全端点。
 * 密钥为空表示请求不带鉴权头，适用于内网网关或测试服务。密钥只在发起请求时使用，不写进日志与异常。
 *
 * 约束说明：
 * 地址必须是绝对的 http 或 https 地址；模型名不能为空白。后续票面会在这个配置上补充凭据提供者、
 * 超时、端点列表与渠道并发，本类型保持只描述一个端点所需的字段。
 *
 * @param baseUri 渠道根地址
 * @param model   模型名
 * @param apiKey  密钥，可以为空
 * @author liushuo
 * @date 2026/12/06
 */
public record OpenAiModelConfig(URI baseUri, String model, String apiKey) {

    /** 地址缺失时报告的原因。 */
    private static final String BASE_REQUIRED = "模型服务地址不能为空";

    /** 地址不是 http 或 https 时报告的原因。 */
    private static final String BASE_SCHEME = "模型服务地址必须是 http 或 https 地址";

    /** 模型名缺失或为空白时报告的原因。 */
    private static final String MODEL_REQUIRED = "模型名不能为空白";

    /** 密钥已设置时在文本形式里显示的内容。 */
    private static final String KEY_PRESENT = "已设置";

    /** 密钥没有设置时在文本形式里显示的内容。 */
    private static final String KEY_ABSENT = "未设置";

    /**
     * 校验地址与模型名。
     */
    public OpenAiModelConfig {
        Objects.requireNonNull(baseUri, BASE_REQUIRED);
        Objects.requireNonNull(model, MODEL_REQUIRED);
        if (model.isBlank()) {
            throw new IllegalArgumentException(MODEL_REQUIRED);
        }
        String scheme = baseUri.getScheme();
        boolean supported = scheme != null
                && ("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme));
        if (!supported) {
            throw new IllegalArgumentException(BASE_SCHEME);
        }
    }

    /**
     * 配置的文本形式：密钥只说明是否设置，不输出内容。
     *
     * @return 不含密钥的文本形式
     */
    @Override
    public String toString() {
        String keyState = apiKey == null || apiKey.isBlank() ? KEY_ABSENT : KEY_PRESENT;
        return "OpenAiModelConfig[baseUri=" + baseUri + ", model=" + model + ", apiKey=" + keyState + "]";
    }
}
