package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.Objects;

/**
 * 一次模型尝试的记账：用量、耗时、首字时刻与结局。
 *
 * 职责说明：
 * 每次调用模型端口都生成一份，包括失败、取消与压缩时的摘要调用。用量在失败与中止时通常为零，
 * 因为供应商没有报用量；报告仍然照发，运行层据此记尝试次数与成本。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。首字毫秒数为零表示没有收到任何片段。
 *
 * @param usage            这次尝试的用量
 * @param elapsedMillis    从发起到结束的毫秒数
 * @param firstTokenMillis 从发起到第一个片段的毫秒数，没有片段时为零
 * @param status           这次尝试的结局
 * @param failure          错误类别，正常完成与取消时为空
 * @author liushuo
 * @date 2026/12/06
 */
public record ModelCallReport(Usage usage, long elapsedMillis, long firstTokenMillis, ModelCallStatus status,
        ModelErrorCategory failure) {

    /** 耗时或首字时刻为负数时报告的原因。 */
    private static final String NEGATIVE = "模型尝试的耗时不能为负数";

    /**
     * 校验用量、结局与耗时。
     */
    public ModelCallReport {
        Objects.requireNonNull(usage, "用量不能为空");
        Objects.requireNonNull(status, "尝试结局不能为空");
        if (elapsedMillis < 0L || firstTokenMillis < 0L) {
            throw new IllegalArgumentException(NEGATIVE);
        }
    }
}
