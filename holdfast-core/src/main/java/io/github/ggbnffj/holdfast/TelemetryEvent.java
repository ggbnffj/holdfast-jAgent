package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.TraceContext;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;

import java.time.Instant;

/**
 * 遥测事件：内核与适配器发出的元数据事实，经有界队列异步交给监听器。
 *
 * 职责说明：
 * 事件覆盖运行生命周期、模型尝试、工具调用、存储提交、渠道等待、续租与接管、遗留调用、丢弃计数与流式宽容。
 * 事件可以带运行标识供日志与关联排查，但指标适配器不得把运行标识、调用标识或配置哈希用作指标属性。
 *
 * 约束说明：
 * 事件只带元数据：不含条目正文、模型输入输出、密钥或密钥前缀；凭据事件只带指纹的后几位。
 * 新增事件类型时同步更新公开面清单与遥测契约测试。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public sealed interface TelemetryEvent {

    /**
     * 运行已受理并排队。
     *
     * @param runId      运行标识
     * @param configHash 钉住的配置快照哈希
     */
    record RunQueued(RunId runId, ConfigSnapshotHash configHash) implements TelemetryEvent {
    }

    /**
     * 运行获得执行权并开始执行。
     *
     * @param runId           运行标识
     * @param queueWaitMillis 从受理到开始的排队毫秒数
     * @param trace           追踪上下文
     */
    record RunStarted(RunId runId, long queueWaitMillis, TraceContext trace) implements TelemetryEvent {

        /**
         * 不带追踪上下文的运行开始，兼容旧调用。
         *
         * @param runId           运行标识
         * @param queueWaitMillis 排队毫秒数
         */
        public RunStarted(RunId runId, long queueWaitMillis) {
            this(runId, queueWaitMillis, TraceContext.NONE);
        }

        /**
         * 缺失追踪上下文时按空上下文保存。
         */
        public RunStarted {
            trace = trace == null ? TraceContext.NONE : trace;
        }
    }

    /**
     * 运行挂起：等待条件已落库，运行释放执行权与线程。
     *
     * @param runId  运行标识
     * @param reason 等待原因，例如 APPROVAL、USER_INPUT、EXTERNAL_EVENT
     * @param trace  追踪上下文
     */
    record RunSuspended(RunId runId, String reason, TraceContext trace) implements TelemetryEvent {

        /**
         * 不带追踪上下文的挂起事件，兼容旧调用。
         *
         * @param runId  运行标识
         * @param reason 等待原因
         */
        public RunSuspended(RunId runId, String reason) {
            this(runId, reason, TraceContext.NONE);
        }

        /**
         * 缺失追踪上下文时按空上下文保存。
         */
        public RunSuspended {
            trace = trace == null ? TraceContext.NONE : trace;
        }
    }

    /**
     * 运行从挂起中被唤醒：信号到达或截止时间先到。
     *
     * @param runId       运行标识
     * @param cause       唤醒来源：SIGNAL 或 TIMEOUT
     * @param waitMillis  从挂起到唤醒的毫秒数
     * @param trace       追踪上下文
     */
    record RunResumed(RunId runId, String cause, long waitMillis, TraceContext trace) implements TelemetryEvent {

        /**
         * 不带追踪上下文的唤醒事件，兼容旧调用。
         *
         * @param runId      运行标识
         * @param cause      唤醒来源
         * @param waitMillis 等待毫秒数
         */
        public RunResumed(RunId runId, String cause, long waitMillis) {
            this(runId, cause, waitMillis, TraceContext.NONE);
        }

        /**
         * 缺失追踪上下文时按空上下文保存。
         */
        public RunResumed {
            trace = trace == null ? TraceContext.NONE : trace;
        }
    }

    /**
     * 挂起等待因截止时间先到而结束。
     *
     * @param runId 运行标识
     */
    record RunWaitTimedOut(RunId runId) implements TelemetryEvent {
    }

    /**
     * 运行进入收尾中：结果已定，等待在途工作退出。
     *
     * @param runId 运行标识
     */
    record RunFinishing(RunId runId) implements TelemetryEvent {
    }

    /**
     * 运行进入终态。
     *
     * @param runId          运行标识
     * @param status         终态
     * @param cause          结束原因
     * @param usage          累计用量
     * @param responseMillis 本次尝试从开始到终态的毫秒数
     * @param trace          追踪上下文
     */
    record RunFinished(RunId runId, RunStatus status, FinishCause cause, Usage usage, long responseMillis,
            TraceContext trace) implements TelemetryEvent {

        /**
         * 不带追踪上下文的终态事件，兼容旧调用。
         *
         * @param runId          运行标识
         * @param status         终态
         * @param cause          结束原因
         * @param usage          累计用量
         * @param responseMillis 响应毫秒数
         */
        public RunFinished(RunId runId, RunStatus status, FinishCause cause, Usage usage, long responseMillis) {
            this(runId, status, cause, usage, responseMillis, TraceContext.NONE);
        }

        /**
         * 缺失追踪上下文时按空上下文保存。
         */
        public RunFinished {
            trace = trace == null ? TraceContext.NONE : trace;
        }
    }

    /**
     * 一次回放开始：回放使用隔离的临时会话，普通运行事件不会混入回放流量。
     *
     * @param replayRunId   回放运行标识
     * @param originalRunId 原运行标识
     * @param mode          回放模式
     * @param trace         追踪上下文
     */
    record ReplayStarted(RunId replayRunId, RunId originalRunId, ReplayMode mode, TraceContext trace)
            implements TelemetryEvent {

        /**
         * 不带追踪上下文的回放开始，兼容旧调用。
         *
         * @param replayRunId   回放运行标识
         * @param originalRunId 原运行标识
         * @param mode          回放模式
         */
        public ReplayStarted(RunId replayRunId, RunId originalRunId, ReplayMode mode) {
            this(replayRunId, originalRunId, mode, TraceContext.NONE);
        }

        /**
         * 缺失追踪上下文时按空上下文保存。
         */
        public ReplayStarted {
            trace = trace == null ? TraceContext.NONE : trace;
        }
    }

    /**
     * 一次回放结束：带回放的终态、结束原因、用量、耗时与比对结论。
     *
     * @param replayRunId      回放运行标识
     * @param originalRunId    原运行标识
     * @param mode             回放模式
     * @param status           回放运行终态
     * @param cause            回放结束原因
     * @param usage            回放累计用量
     * @param elapsedMillis    回放耗时毫秒数
     * @param entriesMatch     执行条目序列是否一致
     * @param completed        回放是否完整执行完成
     * @param skillHashMatched 技能哈希是否与配置快照一致
     * @param trace            追踪上下文
     */
    record ReplayFinished(RunId replayRunId, RunId originalRunId, ReplayMode mode, RunStatus status,
            FinishCause cause, Usage usage, long elapsedMillis, boolean entriesMatch, boolean completed,
            boolean skillHashMatched, TraceContext trace) implements TelemetryEvent {

        /**
         * 不带追踪上下文的回放结束，兼容旧调用；技能哈希视为一致，避免把未知情况计成不匹配。
         *
         * @param replayRunId   回放运行标识
         * @param originalRunId 原运行标识
         * @param mode          回放模式
         * @param status        回放运行终态
         * @param cause         回放结束原因
         * @param usage         回放累计用量
         * @param elapsedMillis 回放耗时毫秒数
         * @param entriesMatch  执行条目序列是否一致
         * @param completed     回放是否完整执行完成
         */
        public ReplayFinished(RunId replayRunId, RunId originalRunId, ReplayMode mode, RunStatus status,
                FinishCause cause, Usage usage, long elapsedMillis, boolean entriesMatch, boolean completed) {
            this(replayRunId, originalRunId, mode, status, cause, usage, elapsedMillis, entriesMatch, completed,
                    true, TraceContext.NONE);
        }

        /**
         * 没有技能哈希结论的旧调用，按一致处理，避免把未知情况计成不匹配。
         *
         * @param replayRunId   回放运行标识
         * @param originalRunId 原运行标识
         * @param mode          回放模式
         * @param status        回放运行终态
         * @param cause         回放结束原因
         * @param usage         回放累计用量
         * @param elapsedMillis 回放耗时毫秒数
         * @param entriesMatch  执行条目序列是否一致
         * @param completed     回放是否完整执行完成
         * @param trace         追踪上下文
         */
        public ReplayFinished(RunId replayRunId, RunId originalRunId, ReplayMode mode, RunStatus status,
                FinishCause cause, Usage usage, long elapsedMillis, boolean entriesMatch, boolean completed,
                TraceContext trace) {
            this(replayRunId, originalRunId, mode, status, cause, usage, elapsedMillis, entriesMatch, completed,
                    true, trace);
        }

        /**
         * 缺失追踪上下文时按空上下文保存。
         */
        public ReplayFinished {
            trace = trace == null ? TraceContext.NONE : trace;
        }
    }

    /**
     * 一次模型尝试结束。
     *
     * @param runId            运行标识
     * @param channel          模型渠道
     * @param usage            这次尝试的用量
     * @param costMicros       成本，货币的百万分之一
     * @param elapsedMillis    从发起到结束的毫秒数
     * @param firstTokenMillis 从发起到第一个片段的毫秒数，没有片段时为零
     * @param status           尝试结局的名称
     * @param failure          错误类别名称，正常完成与取消时为空串
     * @param trace            追踪上下文
     * @param attemptNo        运行尝试序号，零表示未知
     */
    record ModelAttempt(RunId runId, String channel, Usage usage, long costMicros, long elapsedMillis,
            long firstTokenMillis, String status, String failure, TraceContext trace, int attemptNo)
            implements TelemetryEvent {

        /**
         * 不带追踪与尝试序号的模型尝试，兼容旧调用。
         *
         * @param runId            运行标识
         * @param channel          模型渠道
         * @param usage            这次尝试的用量
         * @param costMicros       成本，货币的百万分之一
         * @param elapsedMillis    从发起到结束的毫秒数
         * @param firstTokenMillis 从发起到第一个片段的毫秒数
         * @param status           尝试结局的名称
         * @param failure          错误类别名称
         */
        public ModelAttempt(RunId runId, String channel, Usage usage, long costMicros, long elapsedMillis,
                long firstTokenMillis, String status, String failure) {
            this(runId, channel, usage, costMicros, elapsedMillis, firstTokenMillis, status, failure,
                    TraceContext.NONE, 0);
        }

        /**
         * 缺失追踪上下文时按空上下文保存，尝试序号不能为负数。
         */
        public ModelAttempt {
            trace = trace == null ? TraceContext.NONE : trace;
            if (attemptNo < 0) {
                throw new IllegalArgumentException("运行尝试序号不能为负数，实际是 " + attemptNo);
            }
        }
    }

    /**
     * 一次模型尝试的输出超过内联上限被截断。
     *
     * @param runId         运行标识
     * @param originalBytes 截断前的 UTF-8 字节数
     */
    record RunAttemptTruncated(RunId runId, int originalBytes) implements TelemetryEvent {
    }

    /**
     * 一次底层模型调用开始。
     *
     * @param channel     渠道名
     * @param activeCalls 包含遗留调用在内的在途调用数
     */
    record ModelCallStarted(String channel, int activeCalls) implements TelemetryEvent {
    }

    /**
     * 一次底层模型调用退出。
     *
     * @param channel     渠道名
     * @param activeCalls 包含遗留调用在内的在途调用数
     */
    record ModelCallFinished(String channel, int activeCalls) implements TelemetryEvent {
    }

    /**
     * 取消或超时之后底层模型调用没有在时限内退出，记为遗留。
     *
     * @param channel       渠道名
     * @param elapsedMillis 取消之后已经等待的毫秒数
     * @param activeCalls   包含这次遗留在内的在途调用数
     */
    record ModelCallLeftBehind(String channel, long elapsedMillis, int activeCalls) implements TelemetryEvent {
    }

    /**
     * 一次工具调用结束。
     *
     * @param runId          运行标识
     * @param toolName       工具名
     * @param status         工具结果状态
     * @param durationMillis 调用耗时毫秒数
     * @param trace          追踪上下文
     */
    record ToolCall(RunId runId, String toolName, ToolStatus status, long durationMillis, TraceContext trace)
            implements TelemetryEvent {

        /**
         * 不带追踪上下文的工具调用，兼容旧调用。
         *
         * @param runId          运行标识
         * @param toolName       工具名
         * @param status         工具结果状态
         * @param durationMillis 调用耗时毫秒数
         */
        public ToolCall(RunId runId, String toolName, ToolStatus status, long durationMillis) {
            this(runId, toolName, status, durationMillis, TraceContext.NONE);
        }

        /**
         * 缺失追踪上下文时按空上下文保存。
         */
        public ToolCall {
            trace = trace == null ? TraceContext.NONE : trace;
        }
    }

    /**
     * 一次存储提交完成。
     *
     * @param durationMillis 提交耗时毫秒数
     * @param committed      是否过闸成功
     */
    record StoreCommit(long durationMillis, boolean committed) implements TelemetryEvent {
    }

    /**
     * 一次模型调用进入渠道等待队列。
     *
     * @param channel     渠道名
     * @param activeCalls 已经持有许可的调用数
     * @param queuedCalls 当前排队的调用数
     */
    record ChannelQueued(String channel, int activeCalls, int queuedCalls) implements TelemetryEvent {
    }

    /**
     * 一次渠道等待结束。
     *
     * @param channel      渠道名
     * @param waitedMillis 等待毫秒数
     * @param outcome      结局：acquired、timed_out 或 queue_full
     */
    record ChannelWait(String channel, long waitedMillis, String outcome) implements TelemetryEvent {
    }

    /**
     * 续租失败：令牌已经不属于本实例，或续租调用本身出错。
     *
     * @param runId 运行标识
     */
    record LeaseRenewalFailed(RunId runId) implements TelemetryEvent {
    }

    /**
     * 运行被新的持有者接管。
     *
     * @param runId         运行标识
     * @param interruptions 这次打断之后的累计次数
     */
    record RunTakenOver(RunId runId, int interruptions) implements TelemetryEvent {
    }

    /**
     * 被打断次数达到上限，运行以重试超限结束。
     *
     * @param runId 运行标识
     * @param limit 次数上限
     */
    record RestartLimitReached(RunId runId, int limit) implements TelemetryEvent {
    }

    /**
     * 工具超过宽限时间仍未退出，记为遗留。
     *
     * @param runId         运行标识
     * @param callId        调用标识
     * @param elapsedMillis 已经等待的毫秒数
     */
    record ToolLeftBehind(RunId runId, String callId, long elapsedMillis) implements TelemetryEvent {
    }

    /**
     * 事件被丢弃：遥测队列满，或 SSE 连接的发送队列满。
     *
     * @param source 来源：telemetry 或 sse
     * @param count  丢弃数量
     */
    record EventsDropped(String source, long count) implements TelemetryEvent {
    }

    /**
     * 流式解析做了一次宽容。
     *
     * @param channel 渠道名
     * @param kind    宽容种类名称
     */
    record ModelLeniency(String channel, String kind) implements TelemetryEvent {
    }

    /**
     * 预算耗尽。
     *
     * @param runId 运行标识
     * @param gate  触发的预算闸名称
     * @param used  已经使用的数量
     * @param limit 上限
     */
    record BudgetExhausted(RunId runId, String gate, long used, long limit) implements TelemetryEvent {
    }

    /**
     * 运行因无进展结束。
     *
     * @param runId        运行标识
     * @param idleTurns    连续没有新工具结果的回合数
     * @param repeatedCall 是否因为重复调用命中
     */
    record NoProgress(RunId runId, int idleTurns, boolean repeatedCall) implements TelemetryEvent {
    }

    /**
     * 取消受理：取消事实首次登记到运行行上。
     *
     * @param runId  运行标识
     * @param at     受理时刻
     * @param reason 调用方给出的原因
     */
    record CancelAccepted(RunId runId, Instant at, String reason) implements TelemetryEvent {
    }

    /**
     * 停止输出：运行在安全点停止后续输出与派发。
     *
     * @param runId 运行标识
     * @param at    停止时刻
     */
    record OutputStopped(RunId runId, Instant at) implements TelemetryEvent {
    }

    /**
     * 后台清理完成：终态已写，执行权已释放。
     *
     * @param runId         运行标识
     * @param at            清理完成时刻
     * @param leftovers     仍未退出的在途工具数
     * @param cleanupMillis 从停止输出到清理完成的毫秒数
     */
    record CleanupCompleted(RunId runId, Instant at, int leftovers, long cleanupMillis)
            implements TelemetryEvent {
    }

    /**
     * 一次人工对账裁决与它的后继运行。只带裁决与运行标识，不带参数或理由原文。
     *
     * @param originalRunId  原运行标识
     * @param decision       人工裁决的稳定代码
     * @param successorRunId 后继运行标识
     */
    record ReconciliationDecided(RunId originalRunId, String decision, RunId successorRunId)
            implements TelemetryEvent {
    }

    /**
     * 一个渠道的密钥解析完成，只报指纹的后几位。
     *
     * @param channel     渠道名
     * @param fingerprint 密钥指纹的后几位
     */
    record CredentialResolved(String channel, String fingerprint) implements TelemetryEvent {
    }

    /**
     * 一次重试已经安排。
     *
     * @param channel     渠道名
     * @param attempt     第几次重试
     * @param delayMillis 延迟毫秒数，零表示立即换端点
     * @param category    触发重试的错误类别名称
     */
    record RetryScheduled(String channel, int attempt, long delayMillis, String category)
            implements TelemetryEvent {
    }

    /**
     * 一个端点因为连续失败进入熔断。
     *
     * @param channel       渠道名
     * @param endpointIndex 端点下标
     * @param openMillis    熔断毫秒数
     */
    record CircuitOpened(String channel, int endpointIndex, long openMillis) implements TelemetryEvent {
    }

    /**
     * 一次受理因为配额被拒绝。
     *
     * @param reason 拒绝原因：RATE_LIMITED、BUDGET_EXHAUSTED 或 QUOTA_UNAVAILABLE
     */
    record QuotaRejected(String reason) implements TelemetryEvent {
    }
}
