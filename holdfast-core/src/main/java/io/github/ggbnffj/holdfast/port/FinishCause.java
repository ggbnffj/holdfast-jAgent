package io.github.ggbnffj.holdfast.port;

/**
 * 结束原因：运行为什么结束，恢复时据此决定做什么。
 *
 * 职责说明：
 * 完整枚举见设计 13.5。每个原因对应唯一的终态，两者的对应关系只在这里写一份。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public enum FinishCause {

    /** 目标完成。 */
    GOAL_REACHED,

    /** 模型或工具调用失败，可以从安全点重试。 */
    CALL_FAILED,

    /** 渠道限流，等待超时。 */
    RATE_LIMITED,

    /** 用户取消，不续跑。 */
    CANCELLED,

    /** 预算耗尽，可以调整预算后续跑。 */
    BUDGET_EXHAUSTED,

    /** 无进展：模型在原地打转。 */
    NO_PROGRESS,

    /** 写操作被拒绝后结束。 */
    REJECTED,

    /** 不可重放的写调用结果未知，等人工对账。 */
    RECONCILIATION_REQUIRED,

    /** 被崩溃打断的次数超限。 */
    RESTART_LIMIT,

    /** 存储错误，接管后可续跑。 */
    STORAGE_FAILED,

    /** 恢复失败，版本不兼容。 */
    RECOVERY_FAILED,

    /** 等待用户输入超时，可以补充输入后用新的运行续跑。 */
    INPUT_TIMEOUT,

    /** 已受理但配额预占无法绑定到运行，确认从未执行后安全收口。 */
    QUOTA_BINDING_FAILED;

    /**
     * 这个结束原因对应的终态。
     *
     * @return 终态
     */
    public RunStatus terminalStatus() {
        if (this == GOAL_REACHED) {
            return RunStatus.COMPLETED;
        }
        if (this == CANCELLED) {
            return RunStatus.CANCELLED;
        }
        return RunStatus.FAILED;
    }
}
