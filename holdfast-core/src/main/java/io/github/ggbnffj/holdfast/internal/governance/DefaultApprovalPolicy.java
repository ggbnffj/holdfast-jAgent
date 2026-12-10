package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalRequest;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RiskLevel;

import java.util.Objects;

/**
 * 默认审批策略：写与敏感工具需要确认，原调用者可以批准，超时拒绝并继续。
 *
 * 职责说明：
 * 只读工具不需要人工确认；写与敏感工具需要确认。审批人必须是这次运行的原调用者，运行不存在时拒绝。
 * 截止时间先到按拒绝并继续收口，避免审批人缺席让运行永久挂起，也避免自动执行写操作。
 *
 * 约束说明：
 * 显式声明免确认的工具由工具管线跳过审批，不进入本策略；多级与批量审批由宿主策略在调用内核前编排。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public final class DefaultApprovalPolicy implements ApprovalPolicy {

    /** 执行存储，用来读取运行的原调用者。 */
    private final ExecutionStore store;

    /** 截止时间先到时的收口方式。 */
    private final TimeoutAction timeoutAction;

    /**
     * 用执行存储构造默认策略，超时拒绝并继续。
     *
     * @param store 执行存储
     */
    public DefaultApprovalPolicy(ExecutionStore store) {
        this(store, TimeoutAction.REJECT_AND_CONTINUE);
    }

    /**
     * 用执行存储与超时收口方式构造默认策略。
     *
     * @param store         执行存储
     * @param timeoutAction 截止时间先到时的收口方式
     */
    public DefaultApprovalPolicy(ExecutionStore store, TimeoutAction timeoutAction) {
        this.store = Objects.requireNonNull(store, "执行存储不能为空");
        this.timeoutAction = Objects.requireNonNull(timeoutAction, "超时收口方式不能为空");
    }

    /**
     * 写与敏感工具需要人工确认，只读工具不需要。接口说明见审批策略。
     *
     * @param request 审批请求
     * @return 写或敏感时为 true
     */
    @Override
    public boolean requiresApproval(ApprovalRequest request) {
        Objects.requireNonNull(request, "审批请求不能为空");
        return request.riskLevel() != RiskLevel.READ_ONLY;
    }

    /**
     * 只允许原调用者裁决。接口说明见审批策略。
     *
     * @param request     审批请求
     * @param approverRef 审批人标识
     * @return 审批人等于运行的原调用者时为 true
     */
    @Override
    public boolean canDecide(ApprovalRequest request, String approverRef) {
        Objects.requireNonNull(request, "审批请求不能为空");
        if (approverRef == null || approverRef.isBlank()) {
            return false;
        }
        RunRecord run = store.run(request.runId()).orElse(null);
        return run != null && approverRef.equals(run.callerRef());
    }

    /**
     * 按构造时给定的方式收口。接口说明见审批策略。
     *
     * @param request 审批请求
     * @return 超时收口方式
     */
    @Override
    public TimeoutAction onTimeout(ApprovalRequest request) {
        Objects.requireNonNull(request, "审批请求不能为空");
        return timeoutAction;
    }
}
