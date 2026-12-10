package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.Objects;

/**
 * 对账记录：一次结果未知的写调用收到的人工裁决。
 *
 * 职责说明：
 * 运行、调用与工具确定一次对账，结论、裁决人、理由与时间记录最终事实。原运行的台账行保持派发中不改写，
 * 后继运行按这条记录把人工结论注入自己的条目流，或沿用原幂等键重新执行。
 *
 * 约束说明：
 * 运行与调用标识的组合唯一，只允许写入一次；重复同一结论是幂等的，不同结论按冲突拒绝。
 * 参数、幂等键、工具名、结论、裁决人与决定时间必填；理由与作用域可空。
 *
 * @param runId          原运行标识
 * @param callId         工具调用标识
 * @param toolName       工具名
 * @param parameters     调用参数，JSON 文本
 * @param idempotencyKey 原工具调用的幂等键文本
 * @param decision       人工裁决
 * @param decidedBy      裁决人标识
 * @param reason         裁决理由或人工结论，可空
 * @param scopeRef       作用域引用，宿主自行解释，可空
 * @param decidedAt      裁决时间
 * @author liushuo
 * @date 2026/12/08
 */
public record ReconciliationRecord(RunId runId, String callId, String toolName, String parameters,
        String idempotencyKey, ReconciliationDecision decision, String decidedBy, String reason, String scopeRef,
        Instant decidedAt) {

    /** 组成部分缺失时报告的原因。 */
    private static final String REQUIRED = "运行、调用、工具、参数、幂等键、裁决、裁决人与决定时间都不能为空";

    /** 文本项为空白时报告的原因。 */
    private static final String BLANK = "调用标识、工具名、幂等键与裁决人不能为空白";

    /**
     * 校验各组成部分存在，文本项非空白；理由为空时按空字符串保存。
     */
    public ReconciliationRecord {
        Objects.requireNonNull(runId, REQUIRED);
        Objects.requireNonNull(callId, REQUIRED);
        Objects.requireNonNull(toolName, REQUIRED);
        Objects.requireNonNull(parameters, REQUIRED);
        Objects.requireNonNull(idempotencyKey, REQUIRED);
        Objects.requireNonNull(decision, REQUIRED);
        Objects.requireNonNull(decidedBy, REQUIRED);
        Objects.requireNonNull(decidedAt, REQUIRED);
        if (callId.isBlank() || toolName.isBlank() || idempotencyKey.isBlank() || decidedBy.isBlank()) {
            throw new IllegalArgumentException(BLANK);
        }
        reason = reason == null ? "" : reason;
    }
}
