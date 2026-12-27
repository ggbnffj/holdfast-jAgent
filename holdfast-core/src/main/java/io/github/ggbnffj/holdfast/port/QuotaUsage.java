package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.Objects;

/**
 * 配额用量：一个作用域在一个周期内的累计消耗。
 *
 * 职责说明：
 * 按作用域与周期起点记录运行次数与 token 数，供受理写库前的原子预占、过期回收的退还与运行结束结算。
 * 周期由宿主决定，内核只透传；退还与结算都按预占凭据自己保存的原作用域与原周期调整。
 *
 * 约束说明：
 * 作用域与周期起点唯一。计数与更新时间必填，计数不能为负数。
 *
 * @param scopeRef    作用域引用，配额键的一部分
 * @param callerRef   调用者标识
 * @param periodStart 周期起点
 * @param runs        本周期已占用的运行次数
 * @param tokens      本周期已占用的 token 数
 * @param updatedAt   更新时间
 * @author liushuo
 * @date 2026/12/08
 */
public record QuotaUsage(String scopeRef, String callerRef, Instant periodStart, int runs, long tokens,
        Instant updatedAt) {

    /** 作用域或调用者为空白时报告的原因。 */
    private static final String BLANK = "作用域与调用者标识不能为空白";

    /** 计数为负数时报告的原因。 */
    private static final String NEGATIVE = "配额用量不能为负数";

    /**
     * 校验各组成部分存在，计数非负。
     */
    public QuotaUsage {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        Objects.requireNonNull(callerRef, "调用者标识不能为空");
        Objects.requireNonNull(periodStart, "周期起点不能为空");
        Objects.requireNonNull(updatedAt, "更新时间不能为空");
        if (scopeRef.isBlank() || callerRef.isBlank()) {
            throw new IllegalArgumentException(BLANK);
        }
        if (runs < 0 || tokens < 0L) {
            throw new IllegalArgumentException(NEGATIVE);
        }
    }
}
