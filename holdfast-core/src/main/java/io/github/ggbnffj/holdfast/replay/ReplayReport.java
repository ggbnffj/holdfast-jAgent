package io.github.ggbnffj.holdfast.replay;

import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.List;
import java.util.Objects;

/**
 * 回放报告：一次回放的条目差异、结束原因、用量、工具调用与材料匹配情况。
 *
 * 职责说明：
 * 报告只读取回放会话的事实，不改动原会话。全量回放的条目差异是断言结果；半回放与只读实跑的差异
 * 只作说明，因为真实模型的输出本来就可能不同。材料缺失、哈希不匹配或版本不兼容时，
 * 报告给出明确的失败说明，不猜、不静默降级。
 *
 * 约束说明：
 * 回放材料不足时回放标识与回放会话标识为空，仍然返回报告。工具调用列出录制或真实执行的结果来源，
 * 以及是否与回放里的结果条目配对。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public record ReplayReport(RunId originalRunId, RunId replayRunId, SessionId replaySessionId, ReplayMode mode,
        RunStatus status, FinishCause finishCause, Usage usage, boolean configHashMatched, boolean skillHashMatched,
        boolean entriesMatch, List<EntryDifference> entryDifferences, List<ToolReplay> toolCalls, long elapsedMillis,
        String failureReason) {

    /**
     * 校验回放模式、终态、结束原因与用量存在，把两个列表冻结成不可变副本。
     */
    public ReplayReport {
        Objects.requireNonNull(originalRunId, "原运行标识不能为空");
        Objects.requireNonNull(mode, "回放模式不能为空");
        Objects.requireNonNull(status, "回放终态不能为空");
        Objects.requireNonNull(finishCause, "回放结束原因不能为空");
        Objects.requireNonNull(usage, "回放用量不能为空");
        if (elapsedMillis < 0L) {
            throw new IllegalArgumentException("回放耗时不能为负数，实际是 " + elapsedMillis);
        }
        entryDifferences = entryDifferences == null ? List.of() : List.copyOf(entryDifferences);
        toolCalls = toolCalls == null ? List.of() : List.copyOf(toolCalls);
    }

    /**
     * 回放是否执行完成。材料缺失、哈希不匹配或中途失败时为 false。
     *
     * @return 没有失败说明时为 true
     */
    public boolean completed() {
        return failureReason == null;
    }

    /**
     * 一条条目差异：原运行的第几条条目与回放对应位置的规范化内容。
     *
     * @param index    条目序号，从 0 起
     * @param recorded 原运行的条目签名，缺失时为空串
     * @param replayed 回放运行的条目签名，缺失时为空串
     */
    public record EntryDifference(int index, String recorded, String replayed) {
    }

    /**
     * 一次工具调用的回放对比。
     *
     * @param callId         回放里的调用标识
     * @param toolName       工具名
     * @param arguments      参数 JSON 文本
     * @param source         结果来源：录制、真实执行或回放阻断
     * @param recordedStatus 录制结果的状态，没有录制结果时为空
     * @param replayedStatus 回放写出的结果状态
     * @param paired         是否已经与回放里的工具结果条目配对
     */
    public record ToolReplay(String callId, String toolName, String arguments, ToolResultSource source,
            ToolStatus recordedStatus, ToolStatus replayedStatus, boolean paired) {
    }

    /**
     * 工具结果的来源。
     */
    public enum ToolResultSource {

        /** 来自录制的工具结果，没有真实执行。 */
        RECORDED,

        /** 真实执行了只读工具。 */
        EXECUTED,

        /** 回放阻断，没有真实执行：写或敏感工具、未注册工具，或准备阶段被拒绝的调用。 */
        BLOCKED
    }
}
