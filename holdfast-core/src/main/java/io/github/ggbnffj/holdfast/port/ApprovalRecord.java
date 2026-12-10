package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.Objects;

/**
 * 审批记录：一次需要人工确认的工具调用。
 *
 * 职责说明：
 * 审批只存元数据、参数与建议，不存模型完整输出。运行、调用与工具确定一次审批，审批人、决定时间与状态记录最终结论。
 * 风险等级在创建时钉住，供审批策略判断谁可以批准；决定理由随裁决一起落库，供唤醒时补写审批决定条目。
 *
 * 约束说明：
 * 运行与调用标识的组合唯一。参数、风险等级与状态必填；建议、审批人、决定时间、决定理由、截止时间与作用域可空。
 * 状态只能从待确认流转一次。
 *
 * @param runId          所属运行
 * @param callId         工具调用标识
 * @param toolName       工具名
 * @param parameters     调用参数，JSON 文本
 * @param suggestion     审批建议，可空
 * @param riskLevel      工具的风险等级
 * @param status         审批状态，取值见审批状态
 * @param approverRef    审批人标识，未决定时为空
 * @param decidedAt      决定时间，未决定时为空
 * @param decisionReason 决定理由，未决定时为空
 * @param deadline       审批截止时间，可空
 * @param scopeRef       作用域引用，宿主自行解释，可空
 * @param createdAt      创建时间
 * @author liushuo
 * @date 2026/12/08
 */
public record ApprovalRecord(RunId runId, String callId, String toolName, String parameters, String suggestion,
        RiskLevel riskLevel, String status, String approverRef, Instant decidedAt, String decisionReason,
        Instant deadline, String scopeRef, Instant createdAt) {

    /** 调用标识、工具名或状态为空白时报告的原因。 */
    private static final String BLANK = "调用标识、工具名与审批状态不能为空白";

    /**
     * 校验各组成部分存在，标识非空白。
     */
    public ApprovalRecord {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(callId, "调用标识不能为空");
        Objects.requireNonNull(toolName, "工具名不能为空");
        Objects.requireNonNull(parameters, "参数不能为空");
        Objects.requireNonNull(riskLevel, "风险等级不能为空");
        Objects.requireNonNull(status, "审批状态不能为空");
        Objects.requireNonNull(createdAt, "创建时间不能为空");
        if (callId.isBlank() || toolName.isBlank() || status.isBlank()) {
            throw new IllegalArgumentException(BLANK);
        }
    }
}
