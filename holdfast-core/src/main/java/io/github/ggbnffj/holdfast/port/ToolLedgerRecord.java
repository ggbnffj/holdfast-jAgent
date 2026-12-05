package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 工具台账行：一次工具调用是否可能已执行的记录。
 *
 * 职责说明：
 * 台账行与工具调用条目在同一次提交里落库，初始状态是待派发。写工具执行前先经放行提交改成派发中；
 * 结果条目落库时改成已结束并记下耗时。幂等键在整个台账里唯一，接管时按它找回原来的调用。
 *
 * 约束说明：
 * 幂等键必须与运行标识、调用标识一致；耗时不能为负数。本类型是只读值对象。
 *
 * @param runId          运行标识
 * @param callId         调用标识
 * @param toolName       工具名
 * @param riskLevel      风险等级
 * @param replaySafe     结果未知时能否重放
 * @param status         台账状态
 * @param idempotencyKey 工具幂等键，台账内唯一
 * @param durationMillis 调用耗时毫秒数，未执行时为 0
 * @author liushuo
 * @date 2026/12/06
 */
public record ToolLedgerRecord(RunId runId, String callId, String toolName, RiskLevel riskLevel,
        boolean replaySafe, ToolLedgerStatus status, ToolIdempotencyKey idempotencyKey, long durationMillis) {

    /** 组成部分缺失时报告的原因。 */
    private static final String REQUIRED = "运行标识、调用标识、工具名、风险等级、状态与幂等键都不能为空";

    /** 文本项为空白时报告的原因。 */
    private static final String BLANK = "调用标识与工具名不能为空白";

    /** 耗时是负数时报告的原因。 */
    private static final String NEGATIVE_DURATION = "调用耗时不能为负数，实际是 ";

    /** 幂等键与运行或调用不一致时报告的原因。 */
    private static final String KEY_MISMATCH = "幂等键必须由本次运行的运行标识与调用标识组成";

    /**
     * 校验各组成部分存在、文本项不为空白、耗时非负，并且幂等键与运行、调用一致。
     */
    public ToolLedgerRecord {
        Objects.requireNonNull(runId, REQUIRED);
        Objects.requireNonNull(callId, REQUIRED);
        Objects.requireNonNull(toolName, REQUIRED);
        Objects.requireNonNull(riskLevel, REQUIRED);
        Objects.requireNonNull(status, REQUIRED);
        Objects.requireNonNull(idempotencyKey, REQUIRED);
        if (callId.isBlank() || toolName.isBlank()) {
            throw new IllegalArgumentException(BLANK);
        }
        if (durationMillis < 0L) {
            throw new IllegalArgumentException(NEGATIVE_DURATION + durationMillis);
        }
        if (!runId.equals(idempotencyKey.runId()) || !callId.equals(idempotencyKey.callId())) {
            throw new IllegalArgumentException(KEY_MISMATCH);
        }
    }
}
