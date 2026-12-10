package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.approval.ApprovalDecision;
import io.github.ggbnffj.holdfast.approval.ApprovalNotifier;
import io.github.ggbnffj.holdfast.approval.ApprovalRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * 默认审批通知：把审批请求与决定写进日志，供宿主在接入站内信或工单之前观察审批流。
 *
 * 职责说明：
 * 只记运行、调用、工具、审批人与结论，不记参数原文，避免把业务数据写进日志。通知失败由审批域服务隔离，
 * 本实现自身也不抛异常。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public final class LoggingApprovalNotifier implements ApprovalNotifier {

    /** 日志记录器。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(LoggingApprovalNotifier.class);

    /**
     * 记录一条待确认审批。
     *
     * @param request 审批请求
     */
    @Override
    public void requested(ApprovalRequest request) {
        Objects.requireNonNull(request, "审批请求不能为空");
        LOGGER.info("审批待确认：运行 {}，调用 {}，工具 {}，风险 {}", request.runId(), request.callId(),
                request.toolName(), request.riskLevel());
    }

    /**
     * 记录一条审批决定。
     *
     * @param request  审批请求
     * @param decision 审批决定
     */
    @Override
    public void decided(ApprovalRequest request, ApprovalDecision decision) {
        Objects.requireNonNull(request, "审批请求不能为空");
        Objects.requireNonNull(decision, "审批决定不能为空");
        LOGGER.info("审批已裁决：运行 {}，调用 {}，结论 {}，审批人 {}", request.runId(), request.callId(),
                decision.decision(), decision.approverRef());
    }
}
