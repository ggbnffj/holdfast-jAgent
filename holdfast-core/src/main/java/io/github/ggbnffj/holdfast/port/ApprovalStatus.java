package io.github.ggbnffj.holdfast.port;

/**
 * 审批状态：一次人工确认从待确认到最终结论的状态。
 *
 * 职责说明：
 * 审批只能从待确认流转一次，进入已批准、已拒绝或已过期之后不再变化。状态属于公开面，
 * 落库时用稳定的大写代码保存，回放与审计按它辨认结论。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public enum ApprovalStatus {

    /** 待确认：等待审批人裁决，运行挂起。 */
    PENDING("PENDING"),

    /** 已批准：审批人同意执行，批准不等于执行，执行前仍要过闸与放行。 */
    APPROVED("APPROVED"),

    /** 已拒绝：审批人不同意执行，工具结果按拒绝回传模型。 */
    REJECTED("REJECTED"),

    /** 已过期：截止时间先到，按超时策略拒绝并继续或结束运行。 */
    EXPIRED("EXPIRED");

    /** 落库使用的稳定代码。 */
    private final String code;

    /**
     * 用稳定代码构造一个审批状态。
     *
     * @param code 稳定代码
     */
    ApprovalStatus(String code) {
        this.code = code;
    }

    /**
     * 审批状态的稳定代码。
     *
     * @return 代码
     */
    public String code() {
        return code;
    }

    /**
     * 是否已经离开待确认。已批准、已拒绝与已过期都属于最终结论。
     *
     * @return 不是待确认时为 true
     */
    public boolean decided() {
        return this != PENDING;
    }

    /**
     * 按代码取审批状态。
     *
     * @param code 稳定代码
     * @return 审批状态
     * @throws IllegalArgumentException 没有这个代码
     */
    public static ApprovalStatus fromCode(String code) {
        for (ApprovalStatus status : values()) {
            if (status.code.equals(code)) {
                return status;
            }
        }
        throw new IllegalArgumentException("没有这个审批状态代码：" + code);
    }
}
