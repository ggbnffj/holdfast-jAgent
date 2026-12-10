package io.github.ggbnffj.holdfast.port;

/**
 * 续跑原因：运行从恢复中或挂起中回到运行时，为什么被唤醒。
 *
 * 职责说明：
 * run.resumed 条目与对应事件都带这个原因，回放与排障据此区分接管、信号到达与截止时间先到。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public enum ResumeCause {

    /** 新的持有者接管了失去持有者的运行。 */
    TAKEOVER,

    /** 等待的信号到达。 */
    SIGNAL,

    /** 等待的截止时间先到。 */
    TIMEOUT
}
