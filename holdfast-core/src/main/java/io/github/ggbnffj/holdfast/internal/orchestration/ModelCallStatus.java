package io.github.ggbnffj.holdfast.internal.orchestration;

/**
 * 一次模型尝试的结局。
 *
 * 职责说明：
 * 遥测按下这个结局分类：正常完成、带错误类别失败、被取消、超时。超时单列，因为它的错误类别也是超时，
 * 但指标需要把「等不到响应」与「供应商报超时」分开。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public enum ModelCallStatus {

    /** 模型正常给出了完成片段。 */
    COMPLETED,

    /** 模型流以错误类别终止。 */
    FAILED,

    /** 等待期间运行被取消。 */
    CANCELLED,

    /** 首字、空闲或总超时命中。 */
    TIMED_OUT
}
