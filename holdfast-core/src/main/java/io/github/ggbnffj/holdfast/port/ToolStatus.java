package io.github.ggbnffj.holdfast.port;

/**
 * 一次工具调用的状态：工具事件与工具结果条目共用这一套取值。
 *
 * 职责说明：
 * 开始事件用 RUNNING，结果条目用其余终态。参数不合法、超时与工具抛异常都各自有状态，
 * 供模型看到失败原因，供无进展判定区分。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public enum ToolStatus {

    /** 工具开始执行。 */
    RUNNING,

    /** 调用成功，结果可用。 */
    SUCCEEDED,

    /** 调用失败：工具抛异常，或结果无法序列化。 */
    FAILED,

    /** 调用超时，结果不可用。 */
    TIMEOUT,

    /** 参数结构校验失败，工具没有执行。 */
    INVALID_ARGUMENTS,

    /** 人工审批拒绝，工具没有执行。 */
    REJECTED,

    /** 运行被取消，调用被中断或没有派发，结果不可用。 */
    CANCELLED
}
