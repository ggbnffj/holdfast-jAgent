package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.TelemetryListener;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * 遥测调度器：把事件放进有界队列，由后台线程批量交给全部监听器。
 *
 * 职责说明：
 * 内核与内置端点通过本类的发射入口入队，运行线程只做一次非阻塞的 offer，绝不被监听器拖住。
 * 后台线程一次取一批事件，逐个监听器调用批量方法；某个监听器抛异常只记日志，其余监听器照跑。
 * 队列满时丢弃明细并累加丢弃计数，下一次成功入队时先补发一条丢弃汇总事件。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。关闭时停止接收、尽量排空队列后结束后台线程；重复关闭无副作用。
 * 监听器不得依赖调用顺序之外的状态，也不得把运行标识用作指标属性。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class TelemetryDispatcher implements RunTelemetry, TelemetryEmitter, AutoCloseable {

    /** 调度器日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(TelemetryDispatcher.class);

    /** 一次最多取多少条事件。 */
    private static final int BATCH_SIZE = 256;

    /** 空闲时等待的毫秒数。 */
    private static final long POLL_MILLIS = 200L;

    /** 关闭时等待后台线程退出的毫秒数。 */
    private static final long CLOSE_WAIT_MILLIS = 2000L;

    /** 后台线程名。 */
    private static final String THREAD_NAME = "holdfast-telemetry";

    /** 构造线程的方法引用，统一交给后台线程启动。 */
    private static final Function<Runnable, Thread> THREAD_CREATOR = Thread::new;

    /** 监听器处理异常时的说明。 */
    private static final String LISTENER_FAILED = "遥测监听器处理事件时出错，已跳过这个监听器";

    /** 丢弃汇总事件的来源名。 */
    private static final String TELEMETRY_SOURCE = "telemetry";

    /** 有界事件队列。 */
    private final BlockingQueue<TelemetryEvent> queue;

    /** 全部监听器，含默认的日志监听器。 */
    private final List<TelemetryListener> listeners;

    /** 是否还在接收事件。 */
    private final AtomicBoolean running = new AtomicBoolean(true);

    /** 队列满时丢弃的事件数，等待下一次成功入队时汇报。 */
    private final AtomicLong dropped = new AtomicLong();

    /** 运行标识到追踪上下文与尝试序号的映射，用于给后续事件补上追踪标识。 */
    private final Map<RunId, Trace> traces = new ConcurrentHashMap<>();

    /** 后台投递线程。 */
    private final Thread worker;

    /**
     * 用监听器与队列容量构造。
     *
     * @param listeners 宿主与适配器提供的监听器
     * @param capacity  队列容量，必须是正数
     */
    public TelemetryDispatcher(List<TelemetryListener> listeners, int capacity) {
        Objects.requireNonNull(listeners, "监听器列表不能为空");
        if (capacity <= 0) {
            throw new IllegalArgumentException("遥测队列容量必须是正数，实际是 " + capacity);
        }
        this.queue = new ArrayBlockingQueue<>(capacity);
        List<TelemetryListener> all = new ArrayList<>(listeners.size() + 1);
        all.addAll(listeners);
        all.add(new LoggingTelemetryListener());
        this.listeners = List.copyOf(all);
        this.worker = THREAD_CREATOR.apply(this::drain);
        this.worker.setName(THREAD_NAME);
        this.worker.setDaemon(true);
        this.worker.start();
    }

    /**
     * 发射一个事件；队列满时丢弃并累加计数，不阻塞调用线程。
     *
     * @param event 遥测事件
     */
    @Override
    public void emit(TelemetryEvent event) {
        if (event == null || !running.get()) {
            return;
        }
        if (!queue.offer(event)) {
            dropped.incrementAndGet();
        }
    }

    /**
     * 当前尚未汇报的丢弃数。供测试与诊断使用。
     *
     * @return 丢弃数
     */
    public long droppedCount() {
        return dropped.get();
    }

    /**
     * 停止接收并排空队列，等待后台线程退出。重复调用无副作用。
     */
    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        if (worker == Thread.currentThread()) {
            return;
        }
        worker.interrupt();
        try {
            worker.join(CLOSE_WAIT_MILLIS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 后台投递：批量取事件，交给每个监听器；单条异常不影响其他监听器。
     */
    private void drain() {
        while (running.get() || !queue.isEmpty() || dropped.get() > 0L) {
            TelemetryEvent first;
            try {
                first = queue.poll(POLL_MILLIS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException exception) {
                if (!running.get() && queue.isEmpty() && dropped.get() == 0L) {
                    return;
                }
                continue;
            }
            if (first == null) {
                reportDropped();
                continue;
            }
            List<TelemetryEvent> batch = new ArrayList<>(BATCH_SIZE);
            reportDroppedInto(batch);
            batch.add(first);
            queue.drainTo(batch, BATCH_SIZE - 1);
            deliver(batch);
        }
    }

    /**
     * 把尚未汇报的丢弃数作为一条汇总事件发出去。
     */
    private void reportDropped() {
        List<TelemetryEvent> batch = new ArrayList<>(1);
        reportDroppedInto(batch);
        if (!batch.isEmpty()) {
            deliver(batch);
        }
    }

    /**
     * 把尚未汇报的丢弃数放进一批事件的开头。
     *
     * @param batch 一批事件
     */
    private void reportDroppedInto(List<TelemetryEvent> batch) {
        long missed = dropped.getAndSet(0L);
        if (missed > 0L) {
            batch.add(new TelemetryEvent.EventsDropped(TELEMETRY_SOURCE, missed));
        }
    }

    /**
     * 把一批事件交给全部监听器。
     *
     * @param batch 一批事件
     */
    private void deliver(List<TelemetryEvent> batch) {
        for (TelemetryListener listener : listeners) {
            try {
                listener.onBatch(batch);
            } catch (RuntimeException exception) {
                LOGGER.error(LISTENER_FAILED + "：{}（{} 条事件）", listener.getClass().getName(), batch.size(),
                        exception);
            }
        }
    }

    /**
     * 登记一次运行尝试的追踪上下文。后续运行、模型、工具、审批与回放事件据此补上追踪标识。
     *
     * @param runId     运行标识
     * @param trace     追踪上下文
     * @param attemptNo 运行尝试序号，零表示未知
     */
    @Override
    public void runTrace(RunId runId, TraceContext trace, int attemptNo) {
        if (runId == null) {
            return;
        }
        traces.put(runId, new Trace(trace == null ? TraceContext.NONE : trace, Math.max(0, attemptNo)));
    }

    /**
     * 一次受理因为配额被拒绝。接口说明见运行遥测。
     *
     * @param reason 拒绝原因
     */
    @Override
    public void quotaRejected(String reason) {
        emit(new TelemetryEvent.QuotaRejected(reason));
    }

    /**
     * 读一个运行的追踪上下文，没有登记时返回空上下文。
     *
     * @param runId 运行标识
     * @return 追踪上下文
     */
    private TraceContext traceOf(RunId runId) {
        Trace trace = runId == null ? null : traces.get(runId);
        return trace == null ? TraceContext.NONE : trace.context();
    }

    /**
     * 读一个运行的尝试序号，没有登记时返回零。
     *
     * @param runId 运行标识
     * @return 尝试序号
     */
    private int attemptOf(RunId runId) {
        Trace trace = runId == null ? null : traces.get(runId);
        return trace == null ? 0 : trace.attemptNo();
    }

    /**
     * 运行已受理并排队。接口说明见运行遥测。
     *
     * @param runId      运行标识
     * @param configHash 配置快照哈希
     */
    @Override
    public void runQueued(RunId runId, ConfigSnapshotHash configHash) {
        emit(new TelemetryEvent.RunQueued(runId, configHash));
    }

    /**
     * 一次回放开始。接口说明见运行遥测。
     *
     * @param replayRunId   回放运行标识
     * @param originalRunId 原运行标识
     * @param mode          回放模式
     */
    @Override
    public void replayStarted(RunId replayRunId, RunId originalRunId, ReplayMode mode) {
        emit(new TelemetryEvent.ReplayStarted(replayRunId, originalRunId, mode, traceOf(replayRunId)));
    }

    /**
     * 一次回放结束。接口说明见运行遥测。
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
    @Override
    public void replayFinished(RunId replayRunId, RunId originalRunId, ReplayMode mode, RunStatus status,
            FinishCause cause, Usage usage, long elapsedMillis, boolean entriesMatch, boolean completed,
            boolean skillHashMatched) {
        emit(new TelemetryEvent.ReplayFinished(replayRunId, originalRunId, mode, status, cause, usage, elapsedMillis,
                entriesMatch, completed, skillHashMatched, traceOf(replayRunId)));
        if (replayRunId != null) {
            traces.remove(replayRunId);
        }
    }

    /**
     * 运行开始执行。接口说明见运行遥测。
     *
     * @param runId           运行标识
     * @param queueWaitMillis 排队毫秒数
     */
    @Override
    public void runStarted(RunId runId, long queueWaitMillis) {
        emit(new TelemetryEvent.RunStarted(runId, queueWaitMillis, traceOf(runId)));
    }

    /**
     * 运行进入收尾中。接口说明见运行遥测。
     *
     * @param runId 运行标识
     */
    @Override
    public void runFinishing(RunId runId) {
        emit(new TelemetryEvent.RunFinishing(runId));
    }

    /**
     * 运行进入终态。接口说明见运行遥测。
     *
     * @param runId          运行标识
     * @param status         终态
     * @param cause          结束原因
     * @param usage          累计用量
     * @param responseMillis 响应毫秒数
     */
    @Override
    public void runFinished(RunId runId, RunStatus status, FinishCause cause, Usage usage, long responseMillis) {
        emit(new TelemetryEvent.RunFinished(runId, status, cause, usage, responseMillis, traceOf(runId)));
        traces.remove(runId);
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
        emit(new TelemetryEvent.ToolCall(runId, toolName, status, durationMillis, traceOf(runId)));
    }

    /**
     * 一次存储提交完成。接口说明见运行遥测。
     *
     * @param durationMillis 提交耗时毫秒数
     * @param committed      是否过闸成功
     */
    @Override
    public void storeCommit(long durationMillis, boolean committed) {
        emit(new TelemetryEvent.StoreCommit(durationMillis, committed));
    }

    /**
     * 运行挂起。接口说明见运行遥测。
     *
     * @param runId  运行标识
     * @param reason 等待原因
     */
    @Override
    public void runSuspended(RunId runId, String reason) {
        emit(new TelemetryEvent.RunSuspended(runId, reason, traceOf(runId)));
    }

    /**
     * 运行从挂起中被唤醒。接口说明见运行遥测。
     *
     * @param runId      运行标识
     * @param cause      唤醒来源
     * @param waitMillis 等待毫秒数
     */
    @Override
    public void runResumed(RunId runId, ResumeCause cause, long waitMillis) {
        emit(new TelemetryEvent.RunResumed(runId, cause.name(), waitMillis, traceOf(runId)));
    }

    /**
     * 等待因截止时间先到而结束。接口说明见运行遥测。
     *
     * @param runId 运行标识
     */
    @Override
    public void runWaitTimedOut(RunId runId) {
        emit(new TelemetryEvent.RunWaitTimedOut(runId));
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
        emit(new TelemetryEvent.CancelAccepted(runId, at, reason));
    }

    /**
     * 停止输出。接口说明见运行遥测。
     *
     * @param runId 运行标识
     * @param at    停止时刻
     */
    @Override
    public void outputStopped(RunId runId, Instant at) {
        emit(new TelemetryEvent.OutputStopped(runId, at));
    }

    /**
     * 后台清理完成。接口说明见运行遥测。
     *
     * @param runId         运行标识
     * @param at            清理完成时刻
     * @param leftovers     遗留工具数
     * @param cleanupMillis 清理毫秒数
     */
    @Override
    public void cleanupCompleted(RunId runId, Instant at, int leftovers, long cleanupMillis) {
        emit(new TelemetryEvent.CleanupCompleted(runId, at, leftovers, cleanupMillis));
    }

    /**
     * 遗留工具。接口说明见运行遥测。
     *
     * @param runId         运行标识
     * @param callId        调用标识
     * @param elapsedMillis 已等待毫秒数
     */
    @Override
    public void toolLeftBehind(RunId runId, String callId, long elapsedMillis) {
        emit(new TelemetryEvent.ToolLeftBehind(runId, callId, elapsedMillis));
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
        emit(new TelemetryEvent.BudgetExhausted(runId, gate.code(), used, limit));
    }

    /**
     * DAG 节点预算耗尽。接口说明见运行遥测。
     * 公开事件沿用预算耗尽，闸门名带 node. 前缀与整次运行的预算区分，节点标识只进日志，不进事件。
     *
     * @param runId  运行标识
     * @param nodeId 触发节点标识
     * @param gate   预算闸
     * @param used   节点已使用量
     * @param limit  节点上限
     */
    @Override
    public void nodeBudgetExhausted(RunId runId, String nodeId, BudgetGate gate, long used, long limit) {
        emit(new TelemetryEvent.BudgetExhausted(runId, BudgetScope.NODE.code() + "." + gate.code(), used, limit));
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
        emit(new TelemetryEvent.NoProgress(runId, idleTurns, repeatedCall));
    }

    /**
     * 续租失败。接口说明见运行遥测。
     *
     * @param runId 运行标识
     * @param at    失败时刻
     */
    @Override
    public void leaseRenewalFailed(RunId runId, Instant at) {
        emit(new TelemetryEvent.LeaseRenewalFailed(runId));
    }

    /**
     * 接管。接口说明见运行遥测。
     *
     * @param runId         运行标识
     * @param interruptions 累计打断次数
     */
    @Override
    public void runTakenOver(RunId runId, int interruptions) {
        emit(new TelemetryEvent.RunTakenOver(runId, interruptions));
    }

    /**
     * 重试超限。接口说明见运行遥测。
     *
     * @param runId 运行标识
     * @param limit 次数上限
     */
    @Override
    public void restartLimitReached(RunId runId, int limit) {
        emit(new TelemetryEvent.RestartLimitReached(runId, limit));
    }

    /**
     * 一次模型尝试结束。接口说明见运行遥测。
     *
     * @param runId            运行标识
     * @param channel          渠道名
     * @param usage            用量
     * @param costMicros       成本
     * @param elapsedMillis    耗时毫秒数
     * @param firstTokenMillis 首字毫秒数
     * @param status           尝试结局
     * @param failure          错误类别
     */
    @Override
    public void modelAttempt(RunId runId, String channel, Usage usage, long costMicros, long elapsedMillis,
            long firstTokenMillis, ModelCallStatus status, ModelErrorCategory failure) {
        emit(new TelemetryEvent.ModelAttempt(runId, channel, usage, costMicros, elapsedMillis, firstTokenMillis,
                status.name(), failure == null ? "" : failure.name(), traceOf(runId), attemptOf(runId)));
    }

    /**
     * 一次模型尝试的输出被截断。接口说明见运行遥测。
     *
     * @param runId         运行标识
     * @param originalBytes 截断前的字节数
     */
    @Override
    public void runAttemptTruncated(RunId runId, int originalBytes) {
        emit(new TelemetryEvent.RunAttemptTruncated(runId, originalBytes));
    }

    /**
     * 一次人工对账裁决与它的后继运行。接口说明见运行遥测。
     *
     * @param originalRunId  原运行标识
     * @param decision       人工裁决
     * @param successorRunId 后继运行标识
     */
    @Override
    public void reconciliationDecided(RunId originalRunId, ReconciliationDecision decision, RunId successorRunId) {
        emit(new TelemetryEvent.ReconciliationDecided(originalRunId, decision.code(), successorRunId));
    }

    /**
     * 一次运行的追踪上下文与尝试序号。
     *
     * @param context   追踪上下文
     * @param attemptNo 尝试序号
     */
    private record Trace(TraceContext context, int attemptNo) {
    }
}
