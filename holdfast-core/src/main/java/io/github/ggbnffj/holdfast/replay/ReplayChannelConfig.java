package io.github.ggbnffj.holdfast.replay;

import io.github.ggbnffj.holdfast.port.ModelChannelConfig;

import java.util.Objects;

/**
 * 回放报告里的一个渠道配置来源：渠道名、来源类别与实际生效的渠道配置。
 *
 * 职责说明：
 * 报告按运行实际引用的每个渠道列出这份来源，宿主据此区分历史可还原值、本次明确选择的候选值与未知字段，
 * 不把候选结果误当作原始结果，也不把当前默认值当作历史事实。来源为未知时配置描述符是未知配置，各字段为空。
 *
 * 约束说明：
 * 属于公开面里的回放报告词汇，只依赖 JDK 与端口包。渠道名必须与配置描述符的渠道名一致，不携带凭据或端点地址。
 *
 * @param channel 渠道名
 * @param source  配置来源
 * @param config  实际生效的渠道配置；来源为未知时是未知配置，各字段为空
 * @author liushuo
 * @date 2026/12/27
 */
public record ReplayChannelConfig(String channel, ReplayConfigSource source, ModelChannelConfig config) {

    /** 渠道名缺失或为空白时报告的原因。 */
    private static final String CHANNEL_REQUIRED = "回放报告的渠道名不能为空白";

    /** 渠道名与配置描述符不一致时报告的原因。 */
    private static final String CHANNEL_MISMATCH = "回放报告的渠道名与配置描述符不一致：";

    /**
     * 校验渠道名、来源与配置描述符存在，且渠道名与配置描述符一致。
     */
    public ReplayChannelConfig {
        Objects.requireNonNull(channel, CHANNEL_REQUIRED);
        if (channel.isBlank()) {
            throw new IllegalArgumentException(CHANNEL_REQUIRED);
        }
        Objects.requireNonNull(source, "回放配置来源不能为空");
        Objects.requireNonNull(config, "渠道配置不能为空");
        if (!channel.equals(config.channel())) {
            throw new IllegalArgumentException(CHANNEL_MISMATCH + channel + " / " + config.channel());
        }
    }
}
