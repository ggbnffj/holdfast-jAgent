package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ResumeCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.TraceContext;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;

import java.time.Instant;

/**
 * 运行遥测：取消协议的三个时刻、遗留调用、接管与重试超限。
 *
 * 职责说明：
 * 取消受理、停止输出、后台清理完成分别发一条事件，超过宽限仍未退出的工具单独发一条遗留事件；
 * 租约过期被接管与被打断次数超限也各发一条。一期只有日志实现；指标适配在遥测票里接到同一组事件上。
 * 事件只带元数据，不带对话正文。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。实现必须立即返回，不得阻塞运行线程。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public interface RunTelemetry {

    /** 什么也不做的实现，用于没有接入遥测的场景。 */
    RunTelemetry NONE = new RunTelemetry() {
    };

    /**
     * 登记一次运行尝试的追踪上下文与尝试序号。调度器据此给后续事件补上追踪标识；默认什么也不做。
     *
     * @param runId     运行标识
     * @param trace     追踪上下文
     * @param attemptNo 运行尝试序号，零表示未知
     */
    default void runTrace(RunId runId, TraceContext trace, int attemptNo) {
    }

    /**
     * 一次受理因为配额被拒绝。只带拒绝原因，不带作用域或运行标识。默认什么也不做。
     *
     * @param reason 拒绝原因
     */
    default void quotaRejected(String reason) {
    }

    /**
     * 运行已受理并排队。默认什么也不做。
     *
     * @param runId      运行标识
     * @param configHash 钉住的配置快照哈希
     */
    default void runQueued(RunId runId, ConfigSnapshotHash configHash) {
    }

    /**
     * 一次请求被路由：只带选中的智能体、配置版本与 A/B 分配，不带场景属性原文。默认什么也不做。
     *
     * @param runId         运行标识
     * @param agentKey      选中的智能体键
     * @param configVersion 配置版本名，可空
     * @param variant       A/B 分配标识，可空
     */
    default void requestRouted(RunId runId, String agentKey, String configVersion, String variant) {
    }

    /**
     * 一次技能加载：只带运行与技能名，不带正文。默认什么也不做。
     *
     * @param runId 运行标识
     * @param skill 技能名
     */
    default void skillLoaded(RunId runId, String skill) {
    }

    /**
     * 一次技能卸载：只带运行、技能名与原因，不带正文。默认什么也不做。
     *
     * @param runId  运行标识
     * @param skill  技能名
     * @param reason 卸载原因
     */
    default void skillUnloaded(RunId runId, String skill, String reason) {
    }

    /**
     * 一次技能加载被拒绝：只带运行与技能名，不带正文。默认什么也不做。
     *
     * @param runId 运行标识
     * @param skill 技能名
     */
    default void skillLoadRejected(RunId runId, String skill) {
    }

    /**
     * 一次回放开始：只带原运行、回放运行与模式，回放标记随运行作用域留在存储里。默认什么也不做。
     *
     * @param replayRunId   回放运行标识
     * @param originalRunId 原运行标识
     * @param mode          回放模式
     */
    default void replayStarted(RunId replayRunId, RunId originalRunId, ReplayMode mode) {
    }

    /**
     * 一次回放结束：只带元数据与比对结论，不带条目正文。材料校验在创建回放运行前失败时回放标识为空，
     * 事件仍然发出，便于按原因计数。默认什么也不做。
     *
     * @param replayRunId      回放运行标识，材料校验失败时为空
     * @param originalRunId    原运行标识
     * @param mode             回放模式
     * @param status           回放运行终态
     * @param cause            回放结束原因
     * @param usage            回放累计用量
     * @param elapsedMillis    回放耗时毫秒数
     * @param entriesMatch     执行条目序列是否一致
     * @param completed        回放是否完整执行完成
     * @param skillHashMatched 技能哈希是否与配置快照一致
     */
    default void replayFinished(RunId replayRunId, RunId originalRunId, ReplayMode mode, RunStatus status,
            FinishCause cause, Usage usage, long elapsedMillis, boolean entriesMatch, boolean completed,
            boolean skillHashMatched) {
    }

    /**
     * 运行获得执行权并开始执行。默认什么也不做。
     *
     * @param runId           运行标识
     * @param queueWaitMillis 从受理到开始的排队毫秒数
     */
    default void runStarted(RunId runId, long queueWaitMillis) {
    }

    /**
     * 运行进入收尾中。默认什么也不做。
     *
     * @param runId 运行标识
     */
    default void runFinishing(RunId runId) {
    }

    /**
     * 运行进入终态。默认什么也不做。
     *
     * @param runId          运行标识
     * @param status         终态
     * @param cause          结束原因
     * @param usage          累计用量
     * @param responseMillis 本次尝试从开始到终态的毫秒数
     */
    default void runFinished(RunId runId, RunStatus status, FinishCause cause, Usage usage, long responseMillis) {
    }

    /**
     * 一次工具调用结束。默认什么也不做。
     *
     * @param runId          运行标识
     * @param toolName       工具名
     * @param status         工具结果状态
     * @param durationMillis 调用耗时毫秒数
     */
    default void toolCall(RunId runId, String toolName, ToolStatus status, long durationMillis) {
    }

    /**
     * 一次并行工具批次：只带批大小、实际并行度与丢弃数，不带工具参数。默认什么也不做。
     *
     * 完成顺序不在这条指标里重复记录：批次内每次完成都会按完成顺序发布一条 AgentEvent.ToolCompleted，
     * 其 callId 与 status 就是完成顺序的结构化证据；这里只补批级低基数指标，避免为每个调用再记一份序号。
     *
     * @param runId       运行标识
     * @param size        批大小
     * @param parallelism 实际并行度，即本次批次同时执行的最大工具数
     * @param discarded   取消后丢弃的未完成调用数
     */
    default void toolBatch(RunId runId, int size, int parallelism, int discarded) {
    }

    /**
     * 一次存储提交完成。默认什么也不做。
     *
     * @param durationMillis 提交耗时毫秒数
     * @param committed      是否过闸成功
     */
    default void storeCommit(long durationMillis, boolean committed) {
    }

    /**
     * 运行挂起：等待条件已经落库，运行释放执行权与线程。默认什么也不做。
     *
     * @param runId  运行标识
     * @param reason 等待原因，例如 APPROVAL、USER_INPUT、EXTERNAL_EVENT
     */
    default void runSuspended(RunId runId, String reason) {
    }

    /**
     * 运行从挂起中被唤醒。默认什么也不做。
     *
     * @param runId      运行标识
     * @param cause      唤醒来源：信号到达或截止时间先到
     * @param waitMillis 从挂起到唤醒的毫秒数
     */    default void runResumed(RunId runId, ResumeCause cause, long waitMillis) {
    }

    /**
     * 挂起等待因截止时间先到而结束。默认什么也不做。
     *
     * @param runId 运行标识
     */
    default void runWaitTimedOut(RunId runId) {
    }

    /**
     * 取消受理：取消事实首次登记到运行行上。默认什么也不做。
     *
     * @param runId  运行标识
     * @param at     受理时刻
     * @param reason 调用方给出的原因
     */
    default void cancelAccepted(RunId runId, Instant at, String reason) {
    }

    /**
     * 停止输出：运行在安全点停止后续输出与派发。默认什么也不做。
     *
     * @param runId 运行标识
     * @param at    停止时刻
     */
    default void outputStopped(RunId runId, Instant at) {
    }

    /**
     * 后台清理完成：终态已写，执行权已释放。默认什么也不做。
     *
     * @param runId         运行标识
     * @param at            清理完成时刻
     * @param leftovers     仍未退出的在途工具数
     * @param cleanupMillis 从停止输出到清理完成的毫秒数
     */
    default void cleanupCompleted(RunId runId, Instant at, int leftovers, long cleanupMillis) {
    }

    /**
     * 遗留调用：工具超过宽限时间仍未退出。默认什么也不做。
     *
     * @param runId         运行标识
     * @param callId        调用标识
     * @param elapsedMillis 取消后已经等待的毫秒数
     */
    default void toolLeftBehind(RunId runId, String callId, long elapsedMillis) {
    }

    /**
     * 预算耗尽：标明是哪一道闸、已经用了多少、上限是多少。默认什么也不做。
     *
     * @param runId 运行标识
     * @param gate  触发结束的预算闸
     * @param used  已经使用的数量
     * @param limit 上限
     */
    default void budgetExhausted(RunId runId, BudgetGate gate, long used, long limit) {
    }

    /**
     * DAG 节点预算耗尽：标明触发节点、哪一道闸、已经用了多少与节点上限是多少。默认什么也不做。
     * 节点标识只作为日志字段，不得用作事件字段或低基数指标属性；公开事件沿用预算耗尽，闸门名带 node. 前缀。
     *
     * @param runId  运行标识
     * @param nodeId 触发节点标识
     * @param gate   触发结束的预算闸
     * @param used   节点已经使用的数量
     * @param limit  节点上限
     */
    default void nodeBudgetExhausted(RunId runId, String nodeId, BudgetGate gate, long used, long limit) {
    }

    /**
     * 无进展：连续多个回合没有新的工具结果，或重复发起了名称与参数都相同的工具调用。默认什么也不做。
     *
     * @param runId           运行标识
     * @param idleTurns       连续没有新工具结果的回合数
     * @param repeatedCall    是否因为重复调用命中
     */
    default void noProgress(RunId runId, int idleTurns, boolean repeatedCall) {
    }

    /**
     * 续租失败：心跳发现令牌已经不属于本实例，或续租调用本身出错。默认什么也不做。
     *
     * @param runId 运行标识
     * @param at    失败时刻
     */
    default void leaseRenewalFailed(RunId runId, Instant at) {
    }

    /**
     * 接管：接管者抢到过期租约并开始重建，次数是这次打断之后的累计值。默认什么也不做。
     *
     * @param runId         运行标识
     * @param interruptions 这次打断之后的累计次数
     */
    default void runTakenOver(RunId runId, int interruptions) {
    }

    /**
     * 重试超限：被打断次数达到上限，运行以重试超限结束。默认什么也不做。
     *
     * @param runId 运行标识
     * @param limit 次数上限
     */
    default void restartLimitReached(RunId runId, int limit) {
    }

    /**
     * 一次模型尝试结束：带用量、成本、耗时与结局。失败与中止的尝试用量为零。默认什么也不做。
     *
     * @param runId            运行标识
     * @param channel          模型渠道
     * @param usage            这次尝试的用量
     * @param costMicros       按单价表折算的成本，货币的百万分之一
     * @param elapsedMillis    从发起到结束的毫秒数
     * @param firstTokenMillis 从发起到第一个片段的毫秒数，没有片段时为零
     * @param status           尝试结局
     * @param failure          错误类别，正常完成与取消时为空
     */
    default void modelAttempt(RunId runId, String channel, Usage usage, long costMicros, long elapsedMillis,
            long firstTokenMillis, ModelCallStatus status, ModelErrorCategory failure) {
    }

    /**
     * 一次模型尝试的输出超过内联上限被截断：只记截断前的字节数，不记原文。默认什么也不做。
     *
     * @param runId         运行标识
     * @param originalBytes 截断前的 UTF-8 字节数
     */
    default void runAttemptTruncated(RunId runId, int originalBytes) {
    }

    /**
     * 一次人工对账裁决与它的后继运行：只带裁决与运行标识，不带参数或理由原文。默认什么也不做。
     *
     * @param originalRunId  原运行标识
     * @param decision       人工裁决
     * @param successorRunId 后继运行标识
     */
    default void reconciliationDecided(RunId originalRunId, ReconciliationDecision decision, RunId successorRunId) {
    }

    /**
     * 链式阶段开始。默认什么也不做。
     *
     * @param runId 运行标识
     * @param stage 阶段名
     */
    default void stageStarted(RunId runId, String stage) {
    }

    /**
     * 链式阶段结束：只带转移、原因与阶段用量，不带阶段正文。默认什么也不做。
     *
     * @param runId      运行标识
     * @param stage      阶段名
     * @param transition 转移结论
     * @param reason     转移原因
     * @param usage      阶段用量
     */
    default void stageFinished(RunId runId, String stage, String transition, String reason, Usage usage) {
    }

    /**
     * 一次阶段门槛决策：带最终决策、原因与修复次数。无效输出用 INVALID 表示。默认什么也不做。
     *
     * @param runId    运行标识
     * @param stage    阶段名
     * @param decision 决策或 INVALID
     * @param reason   原因或无效说明
     * @param repairs  修复次数，0 或 1
     */
    default void stageGateDecision(RunId runId, String stage, String decision, String reason, int repairs) {
    }

    /**
     * 一个 DAG 节点开始。默认什么也不做。
     *
     * @param runId  运行标识
     * @param nodeId 节点标识
     */
    default void nodeStarted(RunId runId, String nodeId) {
    }

    /**
     * 一个 DAG 节点结束：只带状态、用量与错误，不带输出正文。默认什么也不做。
     *
     * @param runId  运行标识
     * @param nodeId 节点标识
     * @param status 节点终态
     * @param usage  节点用量
     * @param error  错误说明，成功时为空串
     */
    default void nodeFinished(RunId runId, String nodeId, ToolStatus status, Usage usage, String error) {
    }

    /**
     * 一次 DAG 并行调度：只带本批派发数、并行度与丢弃数。默认什么也不做。
     *
     * @param runId       运行标识
     * @param dispatched  本批派发的只读节点数
     * @param parallelism 并行上限
     * @param discarded   宽限后取消的未完成节点数
     */
    default void nodeBatch(RunId runId, int dispatched, int parallelism, int discarded) {
    }

    /**
     * 一次 DAG 恢复：已完成节点跳过，待执行节点继续。跳过节点数等于已完成节点数，
     * 重跑节点数等于待执行节点数；另带一次重建检查点的耗时。默认什么也不做。
     *
     * @param runId          运行标识
     * @param completedNodes 已完成的节点数，也即本次恢复跳过的节点数
     * @param pendingNodes   待执行或可重试的节点数，也即本次恢复需要重跑的节点数
     * @param recoveryMillis 从条目重建检查点的耗时毫秒数
     */
    default void dagRecovered(RunId runId, int completedNodes, int pendingNodes, long recoveryMillis) {
    }
}
