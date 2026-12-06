package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

/**
 * 运行遥测的日志实现：每条事件写一行结构化日志。
 *
 * 职责说明：
 * 一期的默认实现。取消协议的三个时刻、遗留调用、接管与重试超限都记下运行标识、时刻与数量，
 * 排查清理慢与反复崩溃的问题时据此定位。只记元数据，不记对话正文。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。日志写入在运行线程上同步完成，只写少量字段。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class LoggingRunTelemetry implements RunTelemetry {

    /** 遥测日志记录器。 */
    private static final Logger LOGGER = LoggerFactory.getLogger("holdfast.run.telemetry");

    /**
     * 创建日志遥测。
     */
    LoggingRunTelemetry() {
    }

    /**
     * 运行已受理并排队。接口说明见运行遥测。
     *
     * @param runId      运行标识
     * @param configHash 配置快照哈希
     */
    @Override
    public void runQueued(RunId runId, ConfigSnapshotHash configHash) {
        LOGGER.info("run.queued runId={} configHash={}", runId.value(), configHash.value());
    }

    /**
     * 运行开始执行。接口说明见运行遥测。
     *
     * @param runId           运行标识
     * @param queueWaitMillis 排队毫秒数
     */
    @Override
    public void runStarted(RunId runId, long queueWaitMillis) {
        LOGGER.info("run.started runId={} queueWaitMillis={}", runId.value(), queueWaitMillis);
    }

    /**
     * 运行进入收尾中。接口说明见运行遥测。
     *
     * @param runId 运行标识
     */
    @Override
    public void runFinishing(RunId runId) {
        LOGGER.info("run.finishing runId={}", runId.value());
    }

    /**
     * 运行进入终态。接口说明见运行遥测。
     *
     * @param runId          运行标识
     * @param status         终态
     * @param cause          结束原因
     * @param usage          累计用量
     * @param responseMillis 本次尝试的响应毫秒数
     */
    @Override
    public void runFinished(RunId runId, RunStatus status, FinishCause cause, Usage usage, long responseMillis) {
        LOGGER.info("run.finished runId={} status={} cause={} inputTokens={} outputTokens={} responseMillis={}",
                runId.value(), status, cause, usage.inputTokens(), usage.outputTokens(), responseMillis);
    }

    /**
     * 一次工具调用结束。接口说明见运行遥测。
     *
     * @param runId          运行标识
     * @param toolName       工具名
     * @param status         结果状态
     * @param durationMillis 耗时毫秒数
     */
    @Override
    public void toolCall(RunId runId, String toolName, ToolStatus status, long durationMillis) {
        LOGGER.info("run.tool.call runId={} toolName={} status={} durationMillis={}", runId.value(), toolName, status,
                durationMillis);
    }

    /**
     * 一次存储提交完成。接口说明见运行遥测。
     *
     * @param durationMillis 提交耗时毫秒数
     * @param committed      是否过闸成功
     */
    @Override
    public void storeCommit(long durationMillis, boolean committed) {
        LOGGER.debug("store.commit durationMillis={} committed={}", durationMillis, committed);
    }

    /**
     * 取消受理。接口说明见运行遥测。
     *
     * @param runId  运行标识
     * @param at     受理时刻
     * @param reason 取消原因
     */
    @Override
    public void cancelAccepted(RunId runId, Instant at, String reason) {
        LOGGER.info("run.cancel.accepted runId={} at={} reason={}", runId.value(), at, reason);
    }

    /**
     * 停止输出。接口说明见运行遥测。
     *
     * @param runId 运行标识
     * @param at    停止时刻
     */
    @Override
    public void outputStopped(RunId runId, Instant at) {
        LOGGER.info("run.cancel.output-stopped runId={} at={}", runId.value(), at);
    }

    /**
     * 后台清理完成。接口说明见运行遥测。
     *
     * @param runId         运行标识
     * @param at            清理完成时刻
     * @param leftovers     遗留工具数
     * @param cleanupMillis 清理耗时毫秒数
     */
    @Override
    public void cleanupCompleted(RunId runId, Instant at, int leftovers, long cleanupMillis) {
        LOGGER.info("run.cancel.cleanup-completed runId={} at={} leftovers={} cleanupMillis={}", runId.value(), at,
                leftovers, cleanupMillis);
    }

    /**
     * 遗留调用。接口说明见运行遥测。
     *
     * @param runId         运行标识
     * @param callId        调用标识
     * @param elapsedMillis 已等待毫秒数
     */
    @Override
    public void toolLeftBehind(RunId runId, String callId, long elapsedMillis) {
        LOGGER.warn("run.cancel.tool-left-behind runId={} callId={} elapsedMillis={}", runId.value(), callId,
                elapsedMillis);
    }

    /**
     * 预算耗尽。接口说明见运行遥测。
     *
     * @param runId 运行标识
     * @param gate  预算闸
     * @param used  已使用量
     * @param limit 上限
     */
    @Override
    public void budgetExhausted(RunId runId, BudgetGate gate, long used, long limit) {
        LOGGER.warn("run.budget.exhausted runId={} gate={} used={} limit={}", runId.value(), gate.code(), used, limit);
    }

    /**
     * 无进展。接口说明见运行遥测。
     *
     * @param runId        运行标识
     * @param idleTurns    连续空闲回合数
     * @param repeatedCall 是否重复调用
     */
    @Override
    public void noProgress(RunId runId, int idleTurns, boolean repeatedCall) {
        LOGGER.warn("run.no-progress runId={} idleTurns={} repeatedCall={}", runId.value(), idleTurns, repeatedCall);
    }

    /**
     * 接管。接口说明见运行遥测。
     *
     * @param runId         运行标识
     * @param interruptions 这次打断之后的累计次数
     */
    @Override
    public void runTakenOver(RunId runId, int interruptions) {
        LOGGER.info("run.takeover runId={} interruptions={}", runId.value(), interruptions);
    }

    /**
     * 重试超限。接口说明见运行遥测。
     *
     * @param runId 运行标识
     * @param limit 次数上限
     */
    @Override
    public void restartLimitReached(RunId runId, int limit) {
        LOGGER.warn("run.restart-limit runId={} limit={}", runId.value(), limit);
    }

    /**
     * 一次模型尝试结束。接口说明见运行遥测。
     *
     * @param runId            运行标识
     * @param channel          模型渠道
     * @param usage            这次尝试的用量
     * @param costMicros       成本，货币的百万分之一
     * @param elapsedMillis    耗时毫秒数
     * @param firstTokenMillis 首字毫秒数
     * @param status           尝试结局
     * @param failure          错误类别
     */
    @Override
    public void modelAttempt(RunId runId, String channel, Usage usage, long costMicros, long elapsedMillis,
            long firstTokenMillis, ModelCallStatus status, ModelErrorCategory failure) {
        LOGGER.info("run.model.attempt runId={} channel={} status={} inputTokens={} outputTokens={} costMicros={} "
                        + "elapsedMillis={} firstTokenMillis={} failure={}", runId.value(), channel, status,
                usage.inputTokens(), usage.outputTokens(), costMicros, elapsedMillis, firstTokenMillis, failure);
    }
}
