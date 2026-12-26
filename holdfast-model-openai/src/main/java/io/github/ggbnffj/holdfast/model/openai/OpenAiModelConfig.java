package io.github.ggbnffj.holdfast.model.openai;

import java.net.URI;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * OpenAI 兼容渠道的配置：一个服务地址、一个模型名与可选的密钥，以及可选的生成参数。
 *
 * 职责说明：
 * 每个地址是渠道的一个根地址，例如 https://api.example.com/v1，适配器在它后面接上聊天补全端点；
 * 列表里可以有多个可互换的端点，按顺序优先使用。密钥为空表示请求不带鉴权头，适用于内网网关或测试服务。
 * 密钥只在发起请求时使用，不写进日志与异常。渠道名用于向凭据提供者与单价表索引。
 * 思考强度、温度与最大输出是可选参数，为空时请求体不出现对应字段，保持扩展前的行为。
 *
 * 约束说明：
 * 至少有一个端点，每个地址都必须是绝对的 http 或 https 地址；渠道名与模型名不能为空白。
 * 思考强度只接受 none/low/high/max，大小写与首尾空白会被归一；温度必须是零到二之间的有限值；最大输出必须是正整数。
 * 旧的只带渠道、端点、模型与密钥的构造保留，等价于三项生成参数都未配置。
 *
 * @param channel         渠道名
 * @param endpoints       可互换的端点根地址，按优先级排列
 * @param model           模型名
 * @param apiKey          密钥，可以为空
 * @param reasoningEffort 思考强度，可以为空
 * @param temperature     采样温度，可以为空
 * @param maxOutputTokens 最大输出 token 数，可以为空
 * @author liushuo
 * @date 2026/12/06
 */
public record OpenAiModelConfig(String channel, List<URI> endpoints, String model, String apiKey,
        String reasoningEffort, Double temperature, Integer maxOutputTokens) {

    /** 地址缺失时报告的原因。 */
    private static final String BASE_REQUIRED = "模型服务地址不能为空";

    /** 地址不是 http 或 https 时报告的原因。 */
    private static final String BASE_SCHEME = "模型服务地址必须是 http 或 https 地址";

    /** 模型名缺失或为空白时报告的原因。 */
    private static final String MODEL_REQUIRED = "模型名不能为空白";

    /** 渠道名缺失或为空白时报告的原因。 */
    private static final String CHANNEL_REQUIRED = "渠道名不能为空白";

    /** 端点列表为空时报告的原因。 */
    private static final String ENDPOINTS_REQUIRED = "至少需要一个模型端点";

    /** 密钥已设置时在文本形式里显示的内容。 */
    private static final String KEY_PRESENT = "已设置";

    /** 密钥没有设置时在文本形式里显示的内容。 */
    private static final String KEY_ABSENT = "未设置";

    /** 思考强度的允许值。 */
    private static final List<String> REASONING_EFFORTS = List.of("none", "low", "high", "max");

    /** 思考强度不合法时报告的原因。 */
    private static final String REASONING_UNSUPPORTED = "reasoning_effort 只能是 none/low/high/max 之一：";

    /** 温度不在范围内时报告的原因。 */
    private static final String TEMPERATURE_RANGE = "temperature 必须在 0 到 2 之间：";

    /** 最大输出不是正整数时报告的原因。 */
    private static final String MAX_OUTPUT_POSITIVE = "max_tokens 必须是正整数：";

    /**
     * 只给一个地址、模型与密钥的便捷构造：渠道名取模型名，适用于只有一个渠道的测试与简单接入。
     *
     * @param baseUri 渠道根地址
     * @param model   模型名
     * @param apiKey  密钥，可以为空
     */
    public OpenAiModelConfig(URI baseUri, String model, String apiKey) {
        this(model, List.of(baseUri), model, apiKey);
    }

    /**
     * 给渠道名、一个地址、模型与密钥的便捷构造。
     *
     * @param channel 渠道名
     * @param baseUri 渠道根地址
     * @param model   模型名
     * @param apiKey  密钥，可以为空
     */
    public OpenAiModelConfig(String channel, URI baseUri, String model, String apiKey) {
        this(channel, List.of(baseUri), model, apiKey);
    }

    /**
     * 只给渠道、端点、模型与密钥的便捷构造，不带生成参数。
     *
     * @param channel   渠道名
     * @param endpoints 端点根地址，按优先级排列
     * @param model     模型名
     * @param apiKey    密钥，可以为空
     */
    public OpenAiModelConfig(String channel, List<URI> endpoints, String model, String apiKey) {
        this(channel, endpoints, model, apiKey, null, null, null);
    }

    /**
     * 校验渠道名、端点列表、模型名与可选生成参数。
     */
    public OpenAiModelConfig {
        Objects.requireNonNull(channel, CHANNEL_REQUIRED);
        Objects.requireNonNull(endpoints, ENDPOINTS_REQUIRED);
        Objects.requireNonNull(model, MODEL_REQUIRED);
        if (channel.isBlank()) {
            throw new IllegalArgumentException(CHANNEL_REQUIRED);
        }
        if (model.isBlank()) {
            throw new IllegalArgumentException(MODEL_REQUIRED);
        }
        if (endpoints.isEmpty()) {
            throw new IllegalArgumentException(ENDPOINTS_REQUIRED);
        }
        endpoints = List.copyOf(endpoints);
        for (URI endpoint : endpoints) {
            Objects.requireNonNull(endpoint, BASE_REQUIRED);
            String scheme = endpoint.getScheme();
            boolean supported = scheme != null
                    && ("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme));
            if (!supported) {
                throw new IllegalArgumentException(BASE_SCHEME);
            }
        }
        reasoningEffort = normalizeReasoningEffort(reasoningEffort);
        if (temperature != null && (!Double.isFinite(temperature) || temperature < 0.0 || temperature > 2.0)) {
            throw new IllegalArgumentException(TEMPERATURE_RANGE + temperature);
        }
        if (maxOutputTokens != null && maxOutputTokens <= 0) {
            throw new IllegalArgumentException(MAX_OUTPUT_POSITIVE + maxOutputTokens);
        }
    }

    /**
     * 归一思考强度：空值或空白视为未配置，其余转小写并校验是否在允许值里。
     *
     * @param value 原始思考强度
     * @return 归一后的思考强度，未配置时为空
     */
    private static String normalizeReasoningEffort(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String normalized = value.strip().toLowerCase(Locale.ROOT);
        if (!REASONING_EFFORTS.contains(normalized)) {
            throw new IllegalArgumentException(REASONING_UNSUPPORTED + value);
        }
        return normalized;
    }

    /**
     * 第一个端点的根地址，便于只配置一个地址的调用方读取。
     *
     * @return 第一个端点
     */
    public URI baseUri() {
        return endpoints.get(0);
    }

    /**
     * 配置的文本形式：密钥只说明是否设置，不输出内容。
     *
     * @return 不含密钥的文本形式
     */
    @Override
    public String toString() {
        String keyState = apiKey == null || apiKey.isBlank() ? KEY_ABSENT : KEY_PRESENT;
        return "OpenAiModelConfig[channel=" + channel + ", endpoints=" + endpoints + ", model=" + model
                + ", apiKey=" + keyState + ", reasoningEffort=" + reasoningEffort
                + ", temperature=" + temperature + ", maxOutputTokens=" + maxOutputTokens + "]";
    }
}
