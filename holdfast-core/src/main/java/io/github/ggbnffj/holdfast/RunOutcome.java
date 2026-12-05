package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.Objects;

/**
 * 最终结果：一次运行进入终态之后的结论。
 *
 * 职责说明：
 * 运行无论以完成、失败还是取消结束，结果都正常返回，区别写在状态与结束原因里。
 * 文本是最后一个回合的助手回复，没有回复时为空串。
 *
 * @param runId     运行标识
 * @param sessionId 所属会话
 * @param status    终态
 * @param cause     结束原因
 * @param text      最后一条助手回复的文本，没有时为空串
 * @param usage     整个运行的累计用量
 * @author liushuo
 * @date 2026/12/05
 */
public record RunOutcome(RunId runId, SessionId sessionId, RunStatus status, FinishCause cause, String text,
        Usage usage) {

    /** 最终结果里的运行状态不是终态时报告的原因。 */
    private static final String TERMINAL_REQUIRED = "最终结果里的运行状态必须是终态，实际是 ";

    /**
     * 校验各组成部分存在，并且状态是终态。
     */
    public RunOutcome {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        Objects.requireNonNull(status, "运行状态不能为空");
        Objects.requireNonNull(cause, "结束原因不能为空");
        Objects.requireNonNull(text, "回复文本不能为空");
        Objects.requireNonNull(usage, "用量不能为空");
        if (!status.terminal()) {
            throw new IllegalArgumentException(TERMINAL_REQUIRED + status);
        }
    }

    /**
     * 运行是否以完成结束。
     *
     * @return 目标达成时为 true
     */
    public boolean succeeded() {
        return status == RunStatus.COMPLETED;
    }
}
