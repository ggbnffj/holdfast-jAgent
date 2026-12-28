package io.github.ggbnffj.holdfast.port;

import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * 模型渠道的有效配置描述符：一次运行钉住的渠道行为参数，不含凭据与端点地址。
 *
 * 职责说明：
 * 记录实际模型标识、三项生成参数及其省略状态、输入预算与投影策略版本，供配置快照规范化哈希、
 * 跨实例接管按钉住的值还原模型端口与输入投影预算。凭据由凭据提供者按渠道名解析，端点由适配器按当前
 * 配置提供，二者都不进入本描述符、快照、哈希材料或诊断信息。
 *
 * 约束说明：
 * 属于公开面里的端口词汇，只依赖 JDK 与端口包。模型名为空表示这份渠道配置未知（旧快照或未登记的旧装配），
 * 此时生成参数也标为未知而不是用当前默认值冒充；模型名已知时，思考强度归一为小写、温度限定在零到二之间的
 * 有限值、最大输出为正整数，三项为空表示显式省略，零温度仍是具体值。上下文窗口与字符预算必须是正数，
 * 投影策略版本不能为空白。
 *
 * @param channel                  渠道名
 * @param model                    实际模型名，未知时为空
 * @param reasoningEffort          思考强度：none/low/high/max，未配置时为空
 * @param temperature              采样温度，未配置时为空；零是具体值
 * @param maxOutputTokens          最大输出 token 数，未配置时为空
 * @param contextWindowTokens      上下文窗口 token 数，未知时为空
 * @param inputCharBudget          模型输入字符预算，未知时为空
 * @param projectionStrategyVersion 输入投影策略版本，未知时为空
 * @author liushuo
 * @date 2026/12/26
 */
public record ModelChannelConfig(String channel, String model, String reasoningEffort, Double temperature,
        Integer maxOutputTokens, Integer contextWindowTokens, Integer inputCharBudget,
        String projectionStrategyVersion) {

    /** 当前输入投影策略版本，投影规则变化时递增，配置快照哈希据此区分行为变化。 */
    public static final String CURRENT_PROJECTION_STRATEGY_VERSION = "1";

    /** 每个上下文窗口 token 对应的模型输入字符数，中文场景按两字符一个 token 估算。 */
    private static final double CHARS_PER_TOKEN = 2.0D;

    /** 渠道名缺失或为空白时报告的原因。 */
    private static final String CHANNEL_REQUIRED = "模型渠道名不能为空白";

    /** 模型名已知但为空白时报告的原因。 */
    private static final String MODEL_REQUIRED = "模型名不能为空白：";

    /** 思考强度的允许值。 */
    private static final List<String> REASONING_EFFORTS = List.of("none", "low", "high", "max");

    /** 思考强度不合法时报告的原因。 */
    private static final String REASONING_UNSUPPORTED = "reasoning_effort 只能是 none/low/high/max 之一：";

    /** 温度不在范围内时报告的原因。 */
    private static final String TEMPERATURE_RANGE = "temperature 必须在 0 到 2 之间：";

    /** 最大输出不是正整数时报告的原因。 */
    private static final String MAX_OUTPUT_POSITIVE = "max_tokens 必须是正整数：";

    /** 模型已知却缺少上下文窗口时报告的原因。 */
    private static final String CONTEXT_WINDOW_REQUIRED = "模型渠道配置缺少上下文窗口：";

    /** 模型已知却缺少字符预算时报告的原因。 */
    private static final String CHAR_BUDGET_REQUIRED = "模型渠道配置缺少输入字符预算：";

    /** 模型已知却缺少投影策略版本时报告的原因。 */
    private static final String PROJECTION_REQUIRED = "模型渠道配置缺少投影策略版本：";

    /** 上下文窗口不是正数时报告的原因。 */
    private static final String CONTEXT_WINDOW_INVALID = "上下文窗口必须是正数：";

    /** 字符预算不是正数时报告的原因。 */
    private static final String CHAR_BUDGET_INVALID = "输入字符预算必须是正数：";

    /** 模型未知却带了生成参数时报告的原因。 */
    private static final String UNKNOWN_WITH_PARAMS = "模型未知的渠道配置不能携带生成参数：";

    /**
     * 校验渠道名、模型标识、生成参数、输入预算与投影策略版本，并归一思考强度与零温度。
     */
    public ModelChannelConfig {
        Objects.requireNonNull(channel, CHANNEL_REQUIRED);
        if (channel.isBlank()) {
            throw new IllegalArgumentException(CHANNEL_REQUIRED);
        }
        if (contextWindowTokens != null && contextWindowTokens <= 0) {
            throw new IllegalArgumentException(CONTEXT_WINDOW_INVALID + contextWindowTokens);
        }
        if (inputCharBudget != null && inputCharBudget <= 0) {
            throw new IllegalArgumentException(CHAR_BUDGET_INVALID + inputCharBudget);
        }
        if (projectionStrategyVersion != null) {
            if (projectionStrategyVersion.isBlank()) {
                projectionStrategyVersion = null;
            } else {
                projectionStrategyVersion = projectionStrategyVersion.strip();
            }
        }
        if (model == null) {
            if (reasoningEffort != null || temperature != null || maxOutputTokens != null) {
                throw new IllegalArgumentException(UNKNOWN_WITH_PARAMS + channel);
            }
        } else {
            if (model.isBlank()) {
                throw new IllegalArgumentException(MODEL_REQUIRED + channel);
            }
            reasoningEffort = normalizeReasoningEffort(reasoningEffort);
            if (temperature != null) {
                if (!Double.isFinite(temperature) || temperature < 0.0 || temperature > 2.0) {
                    throw new IllegalArgumentException(TEMPERATURE_RANGE + temperature);
                }
                if (temperature == 0.0) {
                    temperature = 0.0;
                }
            }
            if (maxOutputTokens != null && maxOutputTokens <= 0) {
                throw new IllegalArgumentException(MAX_OUTPUT_POSITIVE + maxOutputTokens);
            }
            if (contextWindowTokens == null) {
                throw new IllegalArgumentException(CONTEXT_WINDOW_REQUIRED + channel);
            }
            if (inputCharBudget == null) {
                throw new IllegalArgumentException(CHAR_BUDGET_REQUIRED + channel);
            }
            if (projectionStrategyVersion == null) {
                throw new IllegalArgumentException(PROJECTION_REQUIRED + channel);
            }
        }
    }

    /**
     * 一份未知的渠道配置：只知道渠道名，模型、生成参数与输入预算都标为未知。
     *
     * @param channel 渠道名
     * @return 未知的渠道配置
     */
    public static ModelChannelConfig unknown(String channel) {
        return new ModelChannelConfig(channel, null, null, null, null, null, null, null);
    }

    /**
     * 按上下文窗口的 token 数换算模型输入的初始字符预算。
     *
     * @param contextWindowTokens 上下文窗口的 token 数
     * @return 字符预算
     * @throws IllegalArgumentException token 数不是正数
     */
    public static int charBudget(int contextWindowTokens) {
        if (contextWindowTokens <= 0) {
            throw new IllegalArgumentException("上下文窗口必须是正数，实际是 " + contextWindowTokens);
        }
        return (int) (contextWindowTokens * CHARS_PER_TOKEN);
    }

    /**
     * 这份配置是否记录了实际模型标识；为 false 时生成参数、输入预算等按未知处理。
     *
     * @return 已知时为 true
     */
    public boolean known() {
        return model != null;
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
}
