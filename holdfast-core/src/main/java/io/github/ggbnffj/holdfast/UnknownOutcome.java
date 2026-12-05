package io.github.ggbnffj.holdfast;

/**
 * 不可重放的写调用结果未知时的处理方式。
 *
 * 职责说明：
 * 接管时如果台账显示写调用已经派发、但结果没有落库，并且工具声明为不可重放，就会出现结果未知。
 * 默认停下交人工，运行以待对账结束；工具也可以声明把中断作为错误结果回传模型，让模型自己决定下一步。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public enum UnknownOutcome {

    /** 停下交人工，运行以待对账结束。 */
    STOP_FOR_MANUAL,

    /** 把中断作为错误结果回传模型。 */
    HAND_BACK_TO_MODEL
}
