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
 * 回放报告：一次回放的条目差异、结束原因、用量、工具调用、渠道配置来源、限制与材料匹配情况。
 *
 * 职责说明：
 * 报告只读取回放会话的事实，不改动原会话。全量回放的条目差异是断言结果；半回放与只读实跑的差异
 * 只作说明，因为真实模型的输出本来就可能不同。材料缺失、哈希不匹配或版本不兼容时，
 * 报告给出明确的失败说明，不猜、不静默降级。渠道配置来源区分历史还原、显式候选与未知，
 * 限制说明旧快照缺字段等无法完整还原的边界。
 *
 * 约束说明：
 * 回放材料不足时回放标识与回放会话标识为空，仍然返回报告。工具调用列出录制或真实执行的结果来源，
 * 以及是否与回放里的结果条目配对。渠道配置只含模型标识、生成参数与预算，不含凭据或端点地址。
 *
 * @param originalRunId      原运行标识
 * @param replayRunId        回放运行标识，材料校验失败时为空
 * @param replaySessionId    回放会话标识，材料校验失败时为空
 * @param mode               回放模式
 * @param status             回放终态
 * @param finishCause        回放结束原因
 * @param usage              回放累计用量
 * @param configHashMatched  配置快照哈希是否与运行钉住的哈希一致
 * @param skillHashMatched   技能哈希是否与配置快照一致
 * @param entriesMatch       回放条目序列是否与原运行一致
 * @param entryDifferences   条目差异列表，一致时为空
 * @param toolCalls          工具调用对比，按发生顺序
 * @param elapsedMillis      回放耗时毫秒数
 * @param failureReason      失败说明，成功时为空
 * @param channelConfigs     实际引用的每个渠道的配置来源与生效配置，旧报告为空
 * @param limitations        限制说明，例如旧快照缺少渠道有效配置，没有限制时为空
 * @author liushuo
 * @date 2026/12/08
 */
public record ReplayReport(RunId originalRunId, RunId replayRunId, SessionId replaySessionId, ReplayMode mode,
        RunStatus status, FinishCause finishCause, Usage usage, boolean configHashMatched, boolean skillHashMatched,
        boolean entriesMatch, List<EntryDifference> entryDifferences, List<ToolReplay> toolCalls, long elapsedMillis,
        String failureReason, List<ReplayChannelConfig> channelConfigs, List<String> limitations) {

    /**
     * 校验回放模式、终态、结束原因与用量存在，把四个列表冻结成不可变副本；空列表归一为空列表。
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
        channelConfigs = channelConfigs == null ? List.of() : List.copyOf(channelConfigs);
        limitations = limitations == null ? List.of() : List.copyOf(limitations);
    }

    /**
     * 不带渠道配置来源与限制说明的回放报告，兼容只关心条目差异、结束原因、用量与工具调用的旧调用方与旧报告。
     *
     * @param originalRunId     原运行标识
     * @param replayRunId       回放运行标识，材料校验失败时为空
     * @param replaySessionId   回放会话标识，材料校验失败时为空
     * @param mode              回放模式
     * @param status            回放终态
     * @param finishCause       回放结束原因
     * @param usage             回放累计用量
     * @param configHashMatched 配置快照哈希是否与运行钉住的哈希一致
     * @param skillHashMatched  技能哈希是否与配置快照一致
     * @param entriesMatch      回放条目序列是否与原运行一致
     * @param entryDifferences  条目差异列表，一致时为空
     * @param toolCalls         工具调用对比，按发生顺序
     * @param elapsedMillis     回放耗时毫秒数
     * @param failureReason     失败说明，成功时为空
     */
    public ReplayReport(RunId originalRunId, RunId replayRunId, SessionId replaySessionId, ReplayMode mode,
            RunStatus status, FinishCause finishCause, Usage usage, boolean configHashMatched, boolean skillHashMatched,
            boolean entriesMatch, List<EntryDifference> entryDifferences, List<ToolReplay> toolCalls,
            long elapsedMillis, String failureReason) {
        this(originalRunId, replayRunId, replaySessionId, mode, status, finishCause, usage, configHashMatched,
                skillHashMatched, entriesMatch, entryDifferences, toolCalls, elapsedMillis, failureReason, List.of(),
                List.of());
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
