package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;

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
     * 运行已受理并排队。默认什么也不做。
     *
     * @param runId      运行标识
     * @param configHash 钉住的配置快照哈希
     */
    default void runQueued(RunId runId, ConfigSnapshotHash configHash) {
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
     * 一次存储提交完成。默认什么也不做。
     *
     * @param durationMillis 提交耗时毫秒数
     * @param committed      是否过闸成功
     */
    default void storeCommit(long durationMillis, boolean committed) {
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
}
