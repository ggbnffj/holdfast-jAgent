package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolStatus;

import java.util.Objects;

/**
 * 运行事件：订阅者从事件流里收到的东西。
 *
 * 职责说明：
 * 事件分两类。持久事件对应一条已落库的条目，事件标识是会话标识冒号顺序号，可以直接当断线续传的游标，
 * 至少一次投递，所以订阅者要能容忍重复。文本增量是尽力而为的实时信号，不落库、不带顺序号，
 * 晚订阅的订阅者不会补收，最终文本以完成事件里的全文为准。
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
     * 发出事件的运行。
     *
     * @return 运行标识
     */
    RunId runId();

    /**
     * 持久事件：对应一条已落库的条目，带顺序号，可以按标识去重与续传。
     *
     * @author liushuo
     * @date 2026/12/05
     */
    sealed interface Persistent extends AgentEvent {

        /**
         * 对应条目的顺序号。
         *
         * @return 顺序号
         */
        long seq();

        /**
         * 事件标识：会话标识冒号顺序号。
         *
         * @return 事件标识
         */
        default String eventId() {
            return sessionId().value() + ":" + seq();
        }
    }

    /**
     * 模型输出文本增量，尽力而为。流式生成期间实时到达，不属于持久事件。
     *
     * @param sessionId 会话标识
     * @param runId     运行标识
     * @param text      这一段的文本
     * @author liushuo
     * @date 2026/12/05
     */
    record MessageDelta(SessionId sessionId, RunId runId, String text) implements AgentEvent {

        /** 文本增量缺失时报告的原因。 */
        private static final String TEXT_REQUIRED = "文本增量不能为空";

        /**
         * 校验文本存在。
         */
        public MessageDelta {
            Objects.requireNonNull(sessionId, "会话标识不能为空");
            Objects.requireNonNull(runId, "运行标识不能为空");
            Objects.requireNonNull(text, TEXT_REQUIRED);
        }
    }

    /**
     * 运行开始：持有者获得执行权，开始执行。对应 run.started 条目。
     *
     * @param sessionId 会话标识
     * @param seq       顺序号
     * @param runId     运行标识
     */
    record RunStarted(SessionId sessionId, long seq, RunId runId) implements Persistent {
    }

    /**
     * 运行被新的持有者接管续跑。对应 run.resumed 条目。
     *
     * @param sessionId 会话标识
     * @param seq       顺序号
     * @param runId     运行标识
     */
    record RunResuming(SessionId sessionId, long seq, RunId runId) implements Persistent {
    }

    /**
     * 助手回复已落库。对应 message.assistant 条目。
     *
     * @param sessionId 会话标识
     * @param seq       顺序号
     * @param runId     运行标识
     * @param text      回复的完整文本
     */
    record MessageCompleted(SessionId sessionId, long seq, RunId runId, String text) implements Persistent {
    }

    /**
     * 工具开始。对应 tool.call 条目。
     *
     * @param sessionId 会话标识
     * @param seq       顺序号
     * @param runId     运行标识
     * @param callId    调用标识
     * @param toolName  工具名
     * @param status    状态，开始事件是运行中
     */
    record ToolStarted(SessionId sessionId, long seq, RunId runId, String callId, String toolName, ToolStatus status)
            implements Persistent {
    }

    /**
     * 工具结束。对应 tool.result 条目。
     *
     * @param sessionId 会话标识
     * @param seq       顺序号
     * @param runId     运行标识
     * @param callId    调用标识
     * @param toolName  工具名
     * @param status    终态
     */
    record ToolCompleted(SessionId sessionId, long seq, RunId runId, String callId, String toolName, ToolStatus status)
            implements Persistent {
    }

    /**
     * 结果已定，进入收尾中：不再派发新工作，等在途工具退出。不属于持久事件，持久事实写在结束条目里。
     *
     * @param sessionId 会话标识
     * @param runId     运行标识
     * @param cause     结束原因
     */
    record RunFinishing(SessionId sessionId, RunId runId, FinishCause cause) implements AgentEvent {

        /**
         * 校验各组成部分存在。
         */
        public RunFinishing {
            Objects.requireNonNull(sessionId, "会话标识不能为空");
            Objects.requireNonNull(runId, "运行标识不能为空");
            Objects.requireNonNull(cause, "结束原因不能为空");
        }
    }

    /**
     * 运行以完成结束。对应 run.finished 条目。
     *
     * @param sessionId 会话标识
     * @param seq       顺序号
     * @param runId     运行标识
     * @param outcome   最终结果
     */
    record RunCompleted(SessionId sessionId, long seq, RunId runId, RunOutcome outcome) implements Persistent {
    }

    /**
     * 运行以失败结束。对应 run.finished 条目。
     *
     * @param sessionId 会话标识
     * @param seq       顺序号
     * @param runId     运行标识
     * @param outcome   最终结果
     */
    record RunFailed(SessionId sessionId, long seq, RunId runId, RunOutcome outcome) implements Persistent {
    }

    /**
     * 运行以取消结束。不属于持久事件：运行中的取消由持有者写 run.finished 条目，
     * 排队中的取消没有持有者，只改运行状态行。
     *
     * @param sessionId 会话标识
     * @param runId     运行标识
     * @param outcome   最终结果
     */
    record RunCancelled(SessionId sessionId, RunId runId, RunOutcome outcome) implements AgentEvent {

        /**
         * 校验各组成部分存在。
         */
        public RunCancelled {
            Objects.requireNonNull(sessionId, "会话标识不能为空");
            Objects.requireNonNull(runId, "运行标识不能为空");
            Objects.requireNonNull(outcome, "最终结果不能为空");
        }
    }
}
