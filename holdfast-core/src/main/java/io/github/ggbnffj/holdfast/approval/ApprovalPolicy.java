package io.github.ggbnffj.holdfast.approval;

/**
 * 审批策略：宿主决定哪些调用需要确认、谁可以批准、超时怎么办的扩展点。
 *
 * 职责说明：
 * 内核在工具派发前调用它判断是否需要挂起，在裁决前调用它校验审批人，在截止时间先到时调用它决定收口方式。
 * 多级、批量与免审由宿主策略编排，内核只记录最终决策。
 *
 * 约束说明：
 * 实现必须无副作用；返回结果只影响本次调用的收口，不修改运行状态。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public interface ApprovalPolicy {

    /**
     * 这次调用是否需要人工确认。写与敏感工具在默认策略下返回 true；显式声明免确认的工具由管线跳过本方法。
     *
     * @param request 审批请求
     * @return 需要人工确认时为 true
     */
    boolean requiresApproval(ApprovalRequest request);

    /**
     * 这个审批人是否可以裁决这次请求。默认策略只允许原调用者。
     *
     * @param request     审批请求
     * @param approverRef 审批人标识
     * @return 允许裁决时为 true
     */
    boolean canDecide(ApprovalRequest request, String approverRef);

    /**
     * 截止时间先到时的收口方式。默认拒绝并继续。
     *
     * @param request 审批请求
     * @return 超时收口方式
     */
    TimeoutAction onTimeout(ApprovalRequest request);

    /**
     * 超时收口方式：拒绝并继续，或结束运行并记输入超时。
     */
    enum TimeoutAction {

        /** 拒绝并继续：审批记为已过期，工具结果按拒绝回传模型，运行继续。 */
        REJECT_AND_CONTINUE,

        /** 结束运行：审批记为已过期，运行以输入超时（INPUT_TIMEOUT）失败，不执行工具。 */
        FAIL_RUN
    }
}
