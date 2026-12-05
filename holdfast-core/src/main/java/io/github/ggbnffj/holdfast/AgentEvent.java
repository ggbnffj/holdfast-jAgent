package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.SessionId;

/**
 * 运行事件：订阅者从事件流里收到的持久事件。
 *
 * 职责说明：
 * 每个事件对应一条已落库的条目，事件标识是会话标识冒号顺序号，可以直接当断线续传的游标。
 * 持久事件至少一次投递，所以订阅者要能容忍重复。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public sealed interface AgentEvent {

    /**
     * 事件所属的会话。
     *
     * @return 会话标识
     */
    SessionId sessionId();

    /**
     * 对应条目的顺序号。
     *
     * @return 顺序号
     */
    long seq();

    /**
     * 发出事件的运行。
     *
     * @return 运行标识
     */
    RunId runId();

    /**
     * 事件标识：会话标识冒号顺序号。
     *
     * @return 事件标识
     */
    default String eventId() {
        return sessionId().value() + ":" + seq();
    }

    /**
     * 运行开始：持有者获得执行权，开始执行。对应 run.started 条目。
     *
     * @param sessionId 会话标识
     * @param seq       顺序号
     * @param runId     运行标识
     */
    record RunStarted(SessionId sessionId, long seq, RunId runId) implements AgentEvent {
    }

    /**
     * 助手回复已落库。对应 message.assistant 条目。
     *
     * @param sessionId 会话标识
     * @param seq       顺序号
     * @param runId     运行标识
     * @param text      回复的完整文本
     */
    record MessageCompleted(SessionId sessionId, long seq, RunId runId, String text) implements AgentEvent {
    }

    /**
     * 运行以完成结束。对应 run.finished 条目。
     *
     * @param sessionId 会话标识
     * @param seq       顺序号
     * @param runId     运行标识
     * @param outcome   最终结果
     */
    record RunCompleted(SessionId sessionId, long seq, RunId runId, RunOutcome outcome) implements AgentEvent {
    }

    /**
     * 运行以失败结束。对应 run.finished 条目。
     *
     * @param sessionId 会话标识
     * @param seq       顺序号
     * @param runId     运行标识
     * @param outcome   最终结果
     */
    record RunFailed(SessionId sessionId, long seq, RunId runId, RunOutcome outcome) implements AgentEvent {
    }
}
