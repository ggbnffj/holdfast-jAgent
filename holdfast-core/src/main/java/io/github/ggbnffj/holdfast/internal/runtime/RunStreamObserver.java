package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallLimits;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallReport;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelStreamObserver;
import io.github.ggbnffj.holdfast.port.CancellationToken;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.SessionId;

import java.util.Objects;

/**
 * 一次运行的流式观察者：把模型输出变成实时事件与延迟落库的进度。
 *
 * 职责说明：
 * 每收到一段文本就发出一个 MessageDelta 事件并记进进度缓冲；模型暂时没有输出时，按落库间隔给进度一次
 * 写入机会。事件发布只入队，所以运行的线程不被订阅者拖住；进度写入走单独的只含 UpdateProgress 的提交。
 * 取消之后不再推送文本增量，也不再写进度。
 *
 * 约束说明：
 * 只在运行的线程上被调用。落库间隔为零时空闲周期也是零，阻塞等模型输出，不写进度。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class RunStreamObserver implements ModelStreamObserver {

    /** 运行句柄持有的信号。 */
    private final RunSignals signals;

    /** 事件所属的会话。 */
    private final SessionId sessionId;

    /** 发出事件的运行。 */
    private final RunId runId;

    /** 生成中文本的延迟落库。 */
    private final ProgressPersistence progress;

    /** 这个运行的取消令牌。 */
    private final CancellationToken cancellation;

    /** 模型尝试的记账接缝。 */
    private final ModelAttemptMonitor monitor;

    /** 这次尝试的记录。 */
    private final RunAttemptRecorder.Attempt attempt;

    /**
     * 用信号、会话、运行、进度、取消令牌、尝试记账与尝试记录构造。
     *
     * @param signals      运行句柄持有的信号
     * @param sessionId    会话标识
     * @param runId        运行标识
     * @param progress     生成中文本的延迟落库
     * @param cancellation 取消令牌
     * @param monitor      模型尝试的记账接缝
     * @param attempt      这次尝试的记录
     */
    RunStreamObserver(RunSignals signals, SessionId sessionId, RunId runId, ProgressPersistence progress,
            CancellationToken cancellation, ModelAttemptMonitor monitor, RunAttemptRecorder.Attempt attempt) {
        this.signals = Objects.requireNonNull(signals, "信号不能为空");
        this.sessionId = Objects.requireNonNull(sessionId, "会话标识不能为空");
        this.runId = Objects.requireNonNull(runId, "运行标识不能为空");
        this.progress = Objects.requireNonNull(progress, "进度不能为空");
        this.cancellation = Objects.requireNonNull(cancellation, "取消令牌不能为空");
        this.monitor = Objects.requireNonNull(monitor, "尝试记账不能为空");
        this.attempt = Objects.requireNonNull(attempt, "尝试记录不能为空");
    }

    /**
     * 收到一段文本：实时推送，并记进进度缓冲。接口说明见 ModelStreamObserver。
     *
     * @param text 文本增量
     */
    @Override
    public void onDelta(String text) {
        if (cancellation.isCancelled()) {
            return;
        }
        attempt.append(text);
        signals.publish(new AgentEvent.MessageDelta(sessionId, runId, text));
        progress.append(text);
    }

    /**
     * 距离下一次检查进度最久可以等多少毫秒。接口说明见 ModelStreamObserver。
     *
     * @return 毫秒数；零表示没有待写内容或只推不存，可以一直等模型输出
     */
    @Override
    public long idleMillis() {
        return progress.millisUntilDue();
    }

    /**
     * 模型暂时没有输出：到了间隔就把进度写一次。接口说明见 ModelStreamObserver。
     */
    @Override
    public void onIdle() {
        if (cancellation.isCancelled()) {
            progress.stop();
            return;
        }
        progress.flushIfDue();
    }

    /**
     * 运行是否已经请求取消。接口说明见模型流观察者。
     *
     * @return 已请求取消时为 true
     */
    @Override
    public boolean cancelled() {
        return cancellation.isCancelled();
    }

    /**
     * 这一次模型调用的三种超时。接口说明见模型流观察者。
     *
     * @return 超时配置
     */
    @Override
    public ModelCallLimits limits() {
        return monitor.limits();
    }

    /**
     * 内核的单调时钟读数。接口说明见模型流观察者。
     *
     * @return 纳秒数
     */
    @Override
    public long nanoTime() {
        return monitor.nanoTime();
    }

    /**
     * 一次模型尝试结束。接口说明见模型流观察者。
     *
     * @param report 尝试记账
     */
    @Override
    public void attemptFinished(ModelCallReport report) {
        attempt.finish(report);
        monitor.attemptFinished(report);
    }
}
