package io.github.ggbnffj.holdfast.approval;

import io.github.ggbnffj.holdfast.port.ApprovalStatus;

import java.time.Instant;
import java.util.Objects;

/**
 * 审批决定：对一次审批请求的最终裁定。
 *
 * 职责说明：
 * 决定只表达批准、拒绝或过期，不携带改过的参数；批准不等于执行，执行前仍要过闸并做放行提交。
 * 审批人、决定、理由与时间一起进入审批决定条目，供审计与回放。
 *
 * 约束说明：
 * 审批人、决定与决定时间必填，理由可以为空字符串；决定不能是待确认。
 *
 * @param approverRef 审批人标识
 * @param decision    最终结论：已批准、已拒绝或已过期
 * @param reason      决定理由，可以为空
 * @param decidedAt   决定时间
 * @author liushuo
 * @date 2026/12/08
 */
public record ApprovalDecision(String approverRef, ApprovalStatus decision, String reason, Instant decidedAt) {

    /** 组成部分缺失或决定仍是待确认时报告的原因。 */
    private static final String INVALID = "审批人、决定与决定时间必填，决定不能是待确认";

    /**
     * 校验组成部分存在，决定已经离开待确认。
     */
    public ApprovalDecision {
        Objects.requireNonNull(approverRef, INVALID);
        Objects.requireNonNull(decision, INVALID);
        Objects.requireNonNull(decidedAt, INVALID);
        reason = reason == null ? "" : reason;
        if (approverRef.isBlank() || !decision.decided()) {
            throw new IllegalArgumentException(INVALID);
        }
    }
}
