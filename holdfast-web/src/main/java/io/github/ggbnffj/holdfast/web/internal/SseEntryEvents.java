package io.github.ggbnffj.holdfast.web.internal;

import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;

import java.util.Map;

/**
 * 把条目翻译成运行事件：断线补发与轮询兜底都从这里取事件。
 *
 * 职责说明：
 * 条目是事实源，事件是它的对外投影。只有存在对应事件的条目才翻译：运行开始与续跑、助手回复、工具调用与结果、
 * 运行结束。会话创建、用户输入与摘要压缩没有对应事件，跳过；运行结束条目按终态翻译成完成、失败或取消。
 * 取消事件不是持久事件，不带顺序号。
 *
 * 约束说明：
 * 工具结果条目只有调用标识，没有工具名；工具名从同一次连接已经看到的工具调用条目里取，取不到时用空串。
 * 最终结果的文本取这次连接已经看到或补读到的最新的助手回复。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class SseEntryEvents {

    /**
     * 工具类，不允许实例化。
     */
    private SseEntryEvents() {
    }

    /**
     * 把一条条目翻译成事件。
     *
     * @param entry         条目
     * @param toolNames     调用标识到工具名的映射
     * @param assistantText 最新的助手回复文本，没有时为空串
     * @return 事件；这条条目没有对应事件时为空
     */
    static AgentEvent toEvent(Entry entry, Map<String, String> toolNames, String assistantText) {
        EntryPayload payload = entry.payload();
        if (payload instanceof EntryPayload.RunStarted) {
            return new AgentEvent.RunStarted(entry.sessionId(), entry.seq(), entry.runId());
        }
        if (payload instanceof EntryPayload.RunResumed resumed) {
            return new AgentEvent.RunResuming(entry.sessionId(), entry.seq(), entry.runId(), resumed.cause());
        }
        if (payload instanceof EntryPayload.AssistantMessage message) {
            return new AgentEvent.MessageCompleted(entry.sessionId(), entry.seq(), entry.runId(), message.text());
        }
        if (payload instanceof EntryPayload.ToolCallRequest call) {
            return new AgentEvent.ToolStarted(entry.sessionId(), entry.seq(), entry.runId(), call.callId(),
                    call.toolName(), ToolStatus.RUNNING);
        }
        if (payload instanceof EntryPayload.ToolResult result) {
            String toolName = toolNames.getOrDefault(result.callId(), "");
            return new AgentEvent.ToolCompleted(entry.sessionId(), entry.seq(), entry.runId(), result.callId(),
                    toolName, result.status());
        }
        if (payload instanceof EntryPayload.ApprovalRequested requested) {
            return new AgentEvent.ApprovalRequested(entry.sessionId(), entry.seq(), entry.runId(),
                    requested.callId(), requested.toolName(), requested.riskLevel(), requested.deadline());
        }
        if (payload instanceof EntryPayload.ApprovalDecided decided) {
            return new AgentEvent.ApprovalDecided(entry.sessionId(), entry.seq(), entry.runId(), decided.callId(),
                    decided.status(), decided.approverRef(), decided.reason(), decided.decidedAt());
        }
        if (payload instanceof EntryPayload.RunFinished finished) {
            return finished(entry, finished, assistantText);
        }
        return null;
    }

    /**
     * 把运行结束条目翻译成终态事件。
     *
     * @param entry         结束条目
     * @param finished      结束内容
     * @param assistantText 最新的助手回复文本
     * @return 完成、失败或取消事件
     */
    private static AgentEvent finished(Entry entry, EntryPayload.RunFinished finished, String assistantText) {
        RunOutcome outcome = new RunOutcome(entry.runId(), entry.sessionId(), finished.status(), finished.cause(),
                assistantText, finished.usage());
        if (finished.status() == RunStatus.COMPLETED) {
            return new AgentEvent.RunCompleted(entry.sessionId(), entry.seq(), entry.runId(), outcome);
        }
        if (finished.status() == RunStatus.CANCELLED) {
            return new AgentEvent.RunCancelled(entry.sessionId(), entry.runId(), outcome);
        }
        return new AgentEvent.RunFailed(entry.sessionId(), entry.seq(), entry.runId(), outcome);
    }
}
