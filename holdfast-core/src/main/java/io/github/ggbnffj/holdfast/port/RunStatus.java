package io.github.ggbnffj.holdfast.port;

/**
 * 运行状态：一次运行从受理到终态之间经过的状态。
 *
 * 职责说明：
 * 状态与流转规则见设计 7.5。正常路径是排队中、运行中、收尾中，再到终态；恢复中属于接管；
 * 挂起是运行中等信号或截止时间，不占线程也不持执行权。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public enum RunStatus {

    /** 排队中：已受理，等待执行权；只存在于存储里，不占线程。 */
    QUEUED,

    /** 运行中：占着执行线程，握有会话执行权。 */
    RUNNING,

    /** 恢复中：被新持有者接管，正在重建状态。 */
    RECOVERING,

    /** 挂起中：等信号或截止时间，释放执行权与线程；只存在于存储里。 */
    WAITING,

    /** 收尾中：结果已定，等自己拥有的在途工作退出。 */
    FINISHING,

    /** 已完成：目标达成。 */
    COMPLETED,

    /** 已失败：调用失败、预算耗尽或基础设施类原因。 */
    FAILED,

    /** 已取消：用户取消。 */
    CANCELLED;

    /**
     * 是否终态。终态之后不再流转。
     *
     * @return 是终态时为 true
     */
    public boolean terminal() {
        return this == COMPLETED || this == FAILED || this == CANCELLED;
    }
}
