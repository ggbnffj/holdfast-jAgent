package io.github.ggbnffj.holdfast.port;

/**
 * 工具台账状态：回答一次工具调用是否可能已经执行。
 *
 * 职责说明：
 * 待派发表示放行提交没有发生过；对需要放行的写工具，一定没有执行；只读工具不放行，重复执行没有副作用。
 * 派发中表示放行提交已经发生，调用可能已经发出。已结束表示结果已经落库，不再继续处理。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public enum ToolLedgerStatus {

    /** 待派发：台账行已落库，还没有放行。 */
    PENDING,

    /** 派发中：放行提交已经发生，调用可能已经发出。 */
    DISPATCHING,

    /** 已结束：结果已经落库。 */
    FINISHED
}
