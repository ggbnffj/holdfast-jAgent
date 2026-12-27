package io.github.ggbnffj.holdfast.internal.runtime;

import java.util.Objects;

/**
 * 运行钉住的配置在当前实例上无法还原：原因与渠道都是固定取值，运行据此以恢复失败结束。
 *
 * 职责说明：
 * 钉住配置的解析器在发起任何外部模型调用前抛出本异常，运行尝试把运行收口为已登记的结束原因
 * FinishCause.RECOVERY_FAILED，日志与回放预检说明只用这里定义的原因文本。
 * 异常只携带原因枚举、渠道名与投影策略版本，不携带凭据、端点地址或模型端口。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。消息文本由原因枚举给出，调用方不要拼接额外正文。
 *
 * @author liushuo
 * @date 2026/12/27
 */
final class PinnedConfigException extends IllegalStateException {

    /** 序列化版本。 */
    private static final long serialVersionUID = 1L;

    /** 无法还原的原因。 */
    private final transient Reason reason;

    /** 无法还原的渠道名。 */
    private final transient String channel;

    /**
     * 用原因与渠道构造；请通过本类的静态工厂创建，保证原因与说明的搭配固定。
     *
     * @param reason  无法还原的原因
     * @param channel 渠道名
     * @param detail  补充说明，可以为空；只允许放投影策略版本这类非敏感取值
     */
    private PinnedConfigException(Reason reason, String channel, String detail) {
        super(reason.text(channel, detail));
        this.reason = Objects.requireNonNull(reason, "原因不能为空");
        this.channel = Objects.requireNonNull(channel, "渠道名不能为空");
    }

    /**
     * 无法还原的原因。
     *
     * @return 原因
     */
    Reason reason() {
        return reason;
    }

    /**
     * 无法还原的渠道名。
     *
     * @return 渠道名
     */
    String channel() {
        return channel;
    }

    /**
     * 渠道不可还原：已下线、没有登记工厂，或工厂无法按钉住值重建。
     *
     * @param channel 渠道名
     * @param detail  补充说明，可以为空
     * @return 异常
     */
    static PinnedConfigException unavailable(String channel, String detail) {
        return new PinnedConfigException(Reason.CHANNEL_UNAVAILABLE, channel, detail);
    }

    /**
     * 快照没有记录渠道有效配置，当前实例的配置已知。
     *
     * @param channel 渠道名
     * @return 异常
     */
    static PinnedConfigException channelUnknown(String channel) {
        return new PinnedConfigException(Reason.CHANNEL_UNKNOWN, channel, null);
    }

    /**
     * 快照没有记录输入预算，当前实例的预算已知。
     *
     * @param channel 渠道名
     * @return 异常
     */
    static PinnedConfigException budgetUnknown(String channel) {
        return new PinnedConfigException(Reason.BUDGET_UNKNOWN, channel, null);
    }

    /**
     * 快照没有记录投影策略版本，当前实例的版本已知。
     *
     * @param channel 渠道名
     * @return 异常
     */
    static PinnedConfigException projectionUnknown(String channel) {
        return new PinnedConfigException(Reason.PROJECTION_UNKNOWN, channel, null);
    }

    /**
     * 快照记录的投影策略版本不是当前实现能还原的版本。
     *
     * @param channel 渠道名
     * @param version 钉住的投影策略版本
     * @return 异常
     */
    static PinnedConfigException projectionUnsupported(String channel, String version) {
        return new PinnedConfigException(Reason.PROJECTION_UNSUPPORTED, channel, version);
    }

    /**
     * 候选渠道配置未知：宿主显式指定了候选值，但候选值没有实际模型标识，无法实时调用。
     *
     * @param channel 渠道名
     * @return 异常
     */
    static PinnedConfigException candidateUnknown(String channel) {
        return new PinnedConfigException(Reason.CANDIDATE_UNKNOWN, channel, null);
    }

    /**
     * 候选渠道配置无法还原：当前配置不同、没有登记工厂，或工厂无法按候选值重建。
     *
     * @param channel 渠道名
     * @param detail  补充说明，可以为空
     * @return 异常
     */
    static PinnedConfigException candidateUnavailable(String channel, String detail) {
        return new PinnedConfigException(Reason.CANDIDATE_UNAVAILABLE, channel, detail);
    }

    /**
     * 候选渠道配置的投影策略版本不是当前实现能还原的版本。
     *
     * @param channel 渠道名
     * @param version 候选的投影策略版本
     * @return 异常
     */
    static PinnedConfigException candidateProjectionUnsupported(String channel, String version) {
        return new PinnedConfigException(Reason.CANDIDATE_PROJECTION_UNSUPPORTED, channel, version);
    }

    /**
     * 钉住配置无法还原的原因，每项对应一句固定的说明文本。
     *
     * @author liushuo
     * @date 2026/12/27
     */
    enum Reason {
        /** 快照没有记录渠道有效配置，而当前实例的配置已知，无法证明历史值。 */
        CHANNEL_UNKNOWN("配置快照缺少渠道有效配置，无法证明历史值："),

        /** 渠道已不在当前实例上，或没有登记渠道工厂、工厂无法按钉住值重建端口。 */
        CHANNEL_UNAVAILABLE("无法按钉住的配置还原模型渠道："),

        /** 快照没有记录输入预算，而当前实例的预算已知，无法证明历史值。 */
        BUDGET_UNKNOWN("配置快照缺少渠道输入预算，无法证明历史值："),

        /** 快照没有记录投影策略版本，而当前实例的版本已知，无法证明历史值。 */
        PROJECTION_UNKNOWN("配置快照缺少投影策略版本，无法证明历史值："),

        /** 快照记录的投影策略版本不是当前实现能还原的版本。 */
        PROJECTION_UNSUPPORTED("无法按钉住的投影策略版本还原："),

        /** 宿主显式指定的候选渠道配置没有实际模型标识，无法实时调用。 */
        CANDIDATE_UNKNOWN("候选渠道配置未知，无法实时调用："),

        /** 没有登记渠道工厂，或工厂无法按候选值重建端口。 */
        CANDIDATE_UNAVAILABLE("无法按候选配置还原模型渠道："),

        /** 候选的投影策略版本不是当前实现能还原的版本。 */
        CANDIDATE_PROJECTION_UNSUPPORTED("无法按候选投影策略版本还原：");

        /** 说明文本的前半段。 */
        private final String prefix;

        /**
         * 用说明前缀构造。
         *
         * @param prefix 说明文本的前半段
         */
        Reason(String prefix) {
            this.prefix = prefix;
        }

        /**
         * 拼出完整的说明：前缀、渠道名，以及括在括号里的补充说明。
         *
         * @param channel 渠道名
         * @param detail  补充说明，可以为空
         * @return 说明文本
         */
        String text(String channel, String detail) {
            return detail == null || detail.isBlank() ? prefix + channel : prefix + channel + "（" + detail + "）";
        }
    }
}
