package io.github.ggbnffj.holdfast.approval;

import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;

import java.time.Instant;
import java.util.Objects;

/**
 * 审批请求：一次待确认工具调用的不可变描述。
 *
 * 职责说明：
 * 审批策略据此判断是否需要人工确认、谁可以批准、超时怎么办。它是内存里的请求，不是存储行；
 * 存储行由审批记录表达，条目流里另有审批请求条目留痕。
 *
 * 约束说明：
 * 运行、调用、工具、参数、风险等级与创建时间必填；建议、作用域与截止时间可空。
 *
 * @param runId       所属运行
 * @param callId      工具调用标识
 * @param toolName    工具名
 * @param parameters  调用参数，JSON 文本
 * @param riskLevel   工具的风险等级
 * @param suggestion  审批建议，可空
 * @param scopeRef    作用域引用，可空
 * @param createdAt   创建时间
 * @param deadline    审批截止时间，可空
 * @author liushuo
 * @date 2026/12/08
 */
public record ApprovalRequest(RunId runId, String callId, String toolName, String parameters, RiskLevel riskLevel,
        String suggestion, String scopeRef, Instant createdAt, Instant deadline) {

    /** 调用标识或工具名为空白时报告的原因。 */
    private static final String BLANK = "调用标识与工具名不能为空白";

    /**
     * 校验各组成部分存在，标识非空白。
     */
    public ApprovalRequest {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(callId, "调用标识不能为空");
        Objects.requireNonNull(toolName, "工具名不能为空");
        Objects.requireNonNull(parameters, "参数不能为空");
        Objects.requireNonNull(riskLevel, "风险等级不能为空");
        Objects.requireNonNull(createdAt, "创建时间不能为空");
        if (callId.isBlank() || toolName.isBlank()) {
            throw new IllegalArgumentException(BLANK);
        }
    }
}
