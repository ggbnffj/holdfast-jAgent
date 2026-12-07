package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.UnknownOutcome;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.internal.governance.Holder;
import io.github.ggbnffj.holdfast.internal.governance.ToolCatalog;
import io.github.ggbnffj.holdfast.internal.governance.ToolExecution;
import io.github.ggbnffj.holdfast.internal.governance.ToolInvocation;
import io.github.ggbnffj.holdfast.internal.orchestration.ContextCompactor;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallLimits;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallReport;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelStreamObserver;
import io.github.ggbnffj.holdfast.internal.orchestration.TurnResult;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.internal.state.Run;
import io.github.ggbnffj.holdfast.internal.state.SessionState;
import io.github.ggbnffj.holdfast.port.CancellationToken;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunInputRecord;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 一次运行尝试：取得执行权，以持有者的身份把运行从头走到尾。
 *
 * 职责说明：
 * 获权是一次带条件的更新，拿到令牌后先复核运行仍在排队中。随后从一次过闸提交开始：
 * 写会话创建、运行开始与用户条目，并把运行流转到运行中。之后每个回合调用一次模型：
 * 模型给出结论就写助手条目；模型发起工具调用就把助手条目与全部工具调用条目一次提交，
 * 再逐个执行工具、各写一条工具结果条目，然后进入下一个回合。
 * 每个回合结束前取走收件箱里的插话，落成标记为插话的用户条目，并在下一回合之前注入模型输入；
 * 结论回合之后仍有插话时继续下一回合，没有插话才收尾。
 * 收尾时写结束条目、进入终态并让出执行权。每次提交成功之后才发布对应的事件、确认内存视图。
 * 让出执行权、归还并发许可之后由内核接力，去找这个会话下一个排队中的运行。
 *
 * 取消协议：
 * 安全点检查内存取消令牌，并顺带读一次运行行上的取消标志，跨实例广播丢失时最晚在下一个安全点发现。
 * 已取消就不再派发工具、不再输出。收尾先进入收尾中，给在途工具一段宽限时间退出；超过宽限的记为遗留，
 * 继续占用并发许可，工具真正退出后才归还。每个尚未返回的调用补一条「已取消」结果，迟到结果一律丢弃。
 *
 * 压缩：
 * 回合结束时估算下一次请求的规模，超过上下文窗口减预留空间时先生成摘要条目再继续；模型端口报上下文超长时
 * 同样先压缩，再把同一个回合重试一次。摘要调用走模型端口，用量记入运行；摘要生成失败时本次请求不发出，
 * 运行以调用失败结束。
 *
 * 约束说明：
 * 过闸被拒意味着本实例已经失去执行权，立刻停在安全点：不再提交，也不释放别人的执行权。
 * 异常终止时同样停手，运行保持已经落库的状态，等租约到期后由接管方处理。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class RunAttempt {

    /** 运行尝试的日志记录器，记录获权失败、模型调用失败与异常终止。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(RunAttempt.class);

    /** 不属于任何回合的条目所用的回合序号。 */
    private static final int OUTSIDE_TURNS = 0;

    /** 第一个回合的序号。 */
    private static final int FIRST_TURN = 1;

    /** 助手回合提交里除工具调用之外的写入数：助手条目、运行计数与清除进度。 */
    private static final int ASSISTANT_COMMIT_WRITES = 3;

    /** 每个工具调用在助手回合提交里的写入数：工具调用条目与台账行。 */
    private static final int TOOL_CALL_WRITES = 2;

    /** 毫秒换算。 */
    private static final long NANOS_PER_MILLI = 1_000_000L;

    /** 第一次提交最多有四个写入。 */
    private static final int OPENING_CAPACITY = 4;

    /** 读取获权时的条目从第一条开始。 */
    private static final long FIRST_SEQ = 0L;

    /** 获取执行权时存储出错。 */
    private static final String ACQUIRE_FAILED = "获取执行权时存储出错，运行保持排队中";

    /** 过闸被拒时报告给句柄的原因。 */
    private static final String RIGHT_LOST = "过闸提交被拒，本实例已经失去执行权，运行停在安全点";

    /** 心跳续租发现执行权已经换人时记录的原因。 */
    private static final String LEASE_LOST = "心跳续租发现执行权已经换人，本实例立即自停";

    /** 获权之后运行已经不在排队中。 */
    private static final String RUN_CHANGED = "取得执行权之后运行已经不在排队中，已让出执行权";

    /** 运行异常终止时记录的说明。 */
    private static final String ATTEMPT_CRASHED = "运行异常终止，保持已经落库的状态，等租约到期后由接管方处理";

    /** 命中存储错误时记录的说明。 */
    private static final String STORAGE_FAILED_LOG = "命中存储错误，运行立即停手；收尾失败时留给接管路径：{}";

    /** 存储失败时补写工具结果的说明。 */
    private static final String STORAGE_TOOL_RESULT = "存储错误，工具结果未知";

    /** 模型调用失败时记录的说明。 */
    private static final String MODEL_FAILED = "模型调用失败，运行以调用失败结束";

    /** 压缩失败时记录的说明。 */
    private static final String COMPACTION_FAILED = "压缩失败，本次请求不发出，运行以调用失败结束";

    /** 恢复失败时记录的说明。 */
    private static final String RECOVERY_FAILED_LOG = "恢复失败，运行以恢复失败结束：{}";

    /** 上下文窗口里为下一回合预留空间的比例分母。 */
    private static final int RESERVE_DIVISOR = 4;

    /** 压缩之后近期条目占可用窗口的比例分母。 */
    private static final int RETENTION_DIVISOR = 2;

    /** 比例算出来的 token 预算至少留一个。 */
    private static final int MIN_BUDGET_TOKENS = 1;

    /** 会话行找不到时报告的原因。 */
    private static final String SESSION_ABSENT = "会话不存在：";

    /** 被取消的调用补写的结果正文。 */
    private static final String CANCELLED_RESULT = "运行已取消，本次调用没有返回结果";

    /** 不可重放写调用结果未知时回传模型的错误结果正文。 */
    private static final String UNKNOWN_OUTCOME_RESULT =
            "写调用结果未知：接管时发现这次调用已经派发但结果没有落库，是否生效需人工核对";

    /** 发起这次尝试的内核。 */
    private final Kernel kernel;

    /** 运行标识。 */
    private final RunId runId;

    /** 执行权所属的会话。 */
    private final SessionId sessionId;

    /** 受理时记在运行上的调用者标识，随每次工具调用显式传给工具。 */
    private final String callerRef;

    /** 运行句柄持有的信号。 */
    private final RunSignals signals;

    /** 这个运行的内存取消令牌。 */
    private final RunCancellation cancellation;

    /** 本次尝试开始的单调时钟读数，用于终态事件的响应耗时。 */
    private final long attemptStartedNanos;

    /** 心跳是否已经报告失去执行权，由心跳线程写、运行线程读。 */
    private volatile boolean executionRightLost;

    /** 最后一条已提交的助手回复文本，取消收尾时放进最终结果。 */
    private String lastAssistantText = "";

    /** 停止输出时刻是否已经记入遥测。 */
    private boolean outputStopped;

    /** 并发许可是否已经交给遗留工具，退出后再归还。 */
    private boolean permitDeferred;

    /**
     * 用内核、运行记录与信号构造。
     *
     * @param kernel  内核
     * @param record  开始尝试时读到的运行记录
     * @param signals 运行句柄持有的信号
     */
    RunAttempt(Kernel kernel, RunRecord record, RunSignals signals) {
        this.kernel = Objects.requireNonNull(kernel, "内核不能为空");
        this.runId = Objects.requireNonNull(record, "运行记录不能为空").runId();
        this.sessionId = record.sessionId();
        this.callerRef = record.callerRef();
        this.signals = Objects.requireNonNull(signals, "信号不能为空");
        this.cancellation = signals.cancellation();
        this.attemptStartedNanos = kernel.clock().nanoTime();
    }

    /**
     * 执行这次尝试：争取执行权，拿到就把一问一答走完。
     */
    void execute() {
        HolderToken token = HolderToken.issue();
        boolean acquired;
        try {
            acquired = kernel.store().acquire(sessionId, runId, token, kernel.lease());
        } catch (StorageException exception) {
            LOGGER.error(ACQUIRE_FAILED, exception);
            signals.fail(exception);
            return;
        } catch (RuntimeException exception) {
            LOGGER.error(ACQUIRE_FAILED, exception);
            return;
        }
        if (!acquired) {
            return;
        }
        kernel.heartbeat().hold(runId, sessionId, token, this::leaseLost);
        try {
            if (kernel.shuttingDown()) {
                release(token);
                return;
            }
            RunRecord current = kernel.store().run(runId).orElse(null);
            if (current == null) {
                release(token);
                signals.fail(new IllegalStateException(RUN_CHANGED));
                return;
            }
            if (current.status() == RunStatus.CANCELLED) {
                release(token);
                signals.complete(cancelledOutcome(current));
                return;
            }
            if (current.status() != RunStatus.QUEUED) {
                release(token);
                signals.fail(new IllegalStateException(RUN_CHANGED));
                return;
            }
            kernel.telemetry().runStarted(runId, queueWaitMillis(current));
            List<Entry> stored = kernel.store().entries(sessionId, FIRST_SEQ);
            if (hasRunStarted(stored)) {
                recover(current, token, stored, false);
            } else {
                run(current, token, stored);
            }
        } catch (StorageException exception) {
            storageFailed(exception, token);
        } catch (RuntimeException exception) {
            LOGGER.error(ATTEMPT_CRASHED, exception);
            signals.fail(exception);
        } finally {
            kernel.heartbeat().release(runId);
        }
    }

    /**
     * 接管一次已经过期的执行权：取得令牌由内核完成之后从这里进入。先登记心跳，再按运行状态决定直接结束还是重建续跑。
     * 没有接手（运行已结束、已换人或实例正在停机）时主动释放执行权，让巡检下一轮再试。
     *
     * @param token 内核抢到的持有者令牌
     */
    void takeover(HolderToken token) {
        kernel.heartbeat().hold(runId, sessionId, token, this::leaseLost);
        boolean handedOff = false;
        try {
            handedOff = takeoverAcquired(token);
        } catch (StorageException exception) {
            storageFailed(exception, token);
        } catch (RuntimeException exception) {
            LOGGER.error(ATTEMPT_CRASHED, exception);
            signals.fail(exception);
        } finally {
            kernel.heartbeat().release(runId);
            if (!handedOff) {
                release(token);
            }
        }
    }

    /**
     * 从条目里找出当前运行还没有配对结果的工具调用。
     *
     * @param entries 会话条目
     * @return 调用标识到工具调用的映射，按出现顺序
     */
    private Map<String, EntryPayload.ToolCallRequest> openToolCalls(List<Entry> entries) {
        Map<String, EntryPayload.ToolCallRequest> open = new LinkedHashMap<>();
        for (Entry entry : entries) {
            if (!entry.runId().equals(runId)) {
                continue;
            }
            if (entry.payload() instanceof EntryPayload.ToolCallRequest call) {
                open.put(call.callId(), call);
            }
            if (entry.payload() instanceof EntryPayload.ToolResult result) {
                open.remove(result.callId());
            }
        }
        return open;
    }

    /**
     * 存储错误：立即停手。运行中尽量写一条存储失败的终态并释放执行权；恢复中或收尾中不改状态，留给租约
     * 过期后的接管路径处理；若失败的提交其实已经落成终态，按已经落库的结果完成句柄，不再写一次。
     *
     * @param failure 存储错误
     * @param token   这次尝试持有的令牌
     */
    private void storageFailed(StorageException failure, HolderToken token) {
        LOGGER.error(STORAGE_FAILED_LOG, failure.getMessage(), failure);
        try {
            RunRecord current = kernel.store().run(runId).orElse(null);
            if (current != null && current.status().terminal()) {
                completeFromStore(current);
                return;
            }
            if (current != null && current.status() == RunStatus.RUNNING) {
                Run stopped = Run.restore(current).beginFinishing()
                        .settle(FinishCause.STORAGE_FAILED, kernel.clock().now());
                List<Entry> existing = kernel.store().entries(sessionId, FIRST_SEQ);
                SessionState state = SessionState.load(sessionId, existing);
                Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(), reason -> {
                }, kernel.telemetry()::storeCommit);
                Map<String, EntryPayload.ToolCallRequest> openCalls = openToolCalls(existing);
                List<ExecutionStore.Write> writes = new ArrayList<>();
                List<Entry> results = new ArrayList<>();
                for (EntryPayload.ToolCallRequest call : openCalls.values()) {
                    Entry result = state.propose(runId, OUTSIDE_TURNS, new EntryPayload.ToolResult(call.callId(),
                            ToolStatus.FAILED, STORAGE_TOOL_RESULT, false));
                    results.add(result);
                    writes.add(new ExecutionStore.AppendEntry(result));
                }
                Entry entry = state.propose(runId, OUTSIDE_TURNS,
                        new EntryPayload.RunFinished(RunStatus.FAILED, FinishCause.STORAGE_FAILED,
                                stopped.record().usage()));
                writes.add(new ExecutionStore.AppendEntry(entry));
                writes.add(new ExecutionStore.UpdateRun(stopped.record()));
                writes.add(new ExecutionStore.UpdateProgress(""));
                writes.add(new ExecutionStore.ReleaseExecutionRight());
                if (holder.commit(writes)) {
                    state.confirm();
                    for (Entry result : results) {
                        EntryPayload.ToolResult payload = (EntryPayload.ToolResult) result.payload();
                        EntryPayload.ToolCallRequest call = openCalls.get(payload.callId());
                        signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId,
                                payload.callId(), call.toolName(), ToolStatus.FAILED));
                        kernel.telemetry().toolCall(runId, call.toolName(), ToolStatus.FAILED, 0L);
                    }
                    kernel.telemetry().runFinishing(runId);
                    kernel.telemetry().runFinished(runId, RunStatus.FAILED, FinishCause.STORAGE_FAILED,
                            stopped.record().usage(), elapsedMillis(attemptStartedNanos));
                    RunOutcome outcome = new RunOutcome(runId, sessionId, RunStatus.FAILED,
                            FinishCause.STORAGE_FAILED, "", stopped.record().usage());
                    signals.publish(new AgentEvent.RunFailed(sessionId, entry.seq(), runId, outcome));
                    signals.complete(outcome);
                    kernel.relay(sessionId);
                    return;
                }
            }
        } catch (RuntimeException again) {
            failure.addSuppressed(again);
        }
        signals.fail(failure);
    }

    /**
     * 失败的提交其实已经在存储里落成终态：按落库的运行记录与最后一条结束条目补发事件并完成句柄。
     *
     * @param current 终态的运行记录
     */
    private void completeFromStore(RunRecord current) {
        List<Entry> entries;
        try {
            entries = kernel.store().entries(sessionId, FIRST_SEQ);
        } catch (RuntimeException exception) {
            entries = List.of();
        }
        long seq = OUTSIDE_TURNS;
        for (Entry entry : entries) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.RunFinished) {
                seq = entry.seq();
            }
        }
        RunOutcome outcome = new RunOutcome(runId, sessionId, current.status(), current.finishCause(),
                lastAssistantText(entries), current.usage());
        if (current.status() == RunStatus.CANCELLED) {
            signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
        } else if (current.status() == RunStatus.COMPLETED) {
            signals.publish(new AgentEvent.RunCompleted(sessionId, seq, runId, outcome));
        } else {
            signals.publish(new AgentEvent.RunFailed(sessionId, seq, runId, outcome));
        }
        signals.complete(outcome);
        kernel.telemetry().runFinished(runId, current.status(), current.finishCause(), current.usage(),
                elapsedMillis(attemptStartedNanos));
        kernel.relay(sessionId);
    }

    /**
     * 取得令牌之后复核运行状态：收尾中直接走结束路径，运行中或恢复中重建续跑，其余情况交还执行权。
     *
     * @param token 持有者令牌
     * @return 已经结算或已经失去执行权时为 true，仍需要调用方释放时为 false
     */
    private boolean takeoverAcquired(HolderToken token) {
        if (kernel.shuttingDown()) {
            return false;
        }
        RunRecord current = kernel.store().run(runId).orElse(null);
        if (current == null || current.status().terminal()) {
            return false;
        }
        if (current.status() == RunStatus.FINISHING) {
            finishFinishingCrash(current, token);
            return true;
        }
        if (current.status() != RunStatus.RUNNING && current.status() != RunStatus.RECOVERING) {
            return false;
        }
        recover(current, token, kernel.store().entries(sessionId, FIRST_SEQ), true);
        return true;
    }

    /**
     * 从存储重建并续跑：先流转到恢复中，再核对配置快照、工具参数结构与条目结构版本；
     * 把已落库的半截回答写成中止条目，追加运行续跑条目并进入运行中，然后从已落库的回合之后继续主循环。
     *
     * 崩溃接管才计一次被打断并检查重试上限；优雅停机写回排队的运行只是换一个持有者，不计数。
     * 台账里未结的调用按状态与工具属性分流：待派发照常派发；派发中且只读或声明可重放的重跑，沿用原调用标识；
     * 派发中、写且不可重放的结果未知，默认停下交人工、运行以待对账结束，工具声明回传模型的写成错误结果。
     *
     * @param current     恢复前的运行记录
     * @param token       持有者令牌
     * @param stored      会话里已经落库的条目
     * @param interrupted 这次是不是崩溃接管，是时计一次被打断
     */
    private void recover(RunRecord current, HolderToken token, List<Entry> stored, boolean interrupted) {
        Run recovering = interrupted ? Run.restore(current).interrupted() : Run.restore(current);
        if (recovering.record().status() != RunStatus.RECOVERING) {
            recovering = recovering.beginRecovery();
        }
        SessionState state = SessionState.load(sessionId, stored);
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(),
                reason -> cancellation.cancel(reason, kernel.clock().now()), kernel.telemetry()::storeCommit);
        if (!holder.commit(List.of(new ExecutionStore.UpdateRun(recovering.record())))) {
            lost();
            return;
        }
        if (interrupted) {
            kernel.telemetry().runTakenOver(runId, recovering.record().interruptions());
        }
        ConfigSnapshot snapshot = kernel.store().configSnapshot(current.configHash()).orElse(null);
        if (snapshot == null) {
            failRecovery(recovering, state, holder, "配置快照取不回：" + current.configHash().value());
            return;
        }
        AgentDefinition definition;
        Map<String, String> schemaHashes;
        try {
            definition = ConfigSnapshots.definition(snapshot);
            kernel.model(definition.modelChannel());
            schemaHashes = ConfigSnapshots.snapshot(definition, kernel.toolSpecs(definition)).toolSchemaHashes();
        } catch (RuntimeException exception) {
            failRecovery(recovering, state, holder, String.valueOf(exception.getMessage()));
            return;
        }
        if (!schemaHashes.equals(snapshot.toolSchemaHashes())) {
            failRecovery(recovering, state, holder, "工具参数结构已经变化");
            return;
        }
        if (!kernel.store().entriesCompatible(sessionId)) {
            failRecovery(recovering, state, holder, "条目结构版本不可迁移");
            return;
        }

        int turnNo = current.turnCount() + 1;
        String partial = kernel.store().progress(runId).orElse("");
        if (!partial.isEmpty()) {
            Entry aborted = state.propose(runId, turnNo, new EntryPayload.AssistantMessage(partial, Usage.NONE,
                    FinishReason.ABORTED));
            if (!holder.commit(List.of(new ExecutionStore.AppendEntry(aborted),
                    new ExecutionStore.UpdateProgress("")))) {
                lost();
                return;
            }
            state.confirm();
        }
        if (interrupted && recovering.record().interruptions() >= kernel.restartLimit()) {
            kernel.telemetry().restartLimitReached(runId, kernel.restartLimit());
            stopRecovery(recovering, state, holder, FinishCause.RESTART_LIMIT);
            return;
        }
        RecoveryPlan plan = planRecovery(recovering, state, holder);
        if (!plan.proceed()) {
            return;
        }

        Run running = recovering.resume();
        Entry resumed = state.propose(runId, OUTSIDE_TURNS, new EntryPayload.RunResumed());
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(resumed),
                new ExecutionStore.UpdateRun(running.record())))) {
            lost();
            return;
        }
        state.confirm();
        signals.publish(new AgentEvent.RunResuming(sessionId, resumed.seq(), runId));

        ToolReplay replay = replayOpenToolCalls(running, plan.calls(), state, definition, holder);
        if (!replay.proceed()) {
            return;
        }

        int contextWindow = kernel.contextWindow(definition.modelChannel());
        ModelInputAssembler assembler = new ModelInputAssembler(ModelInputAssembler.charBudget(contextWindow));
        RunBudget budget = RunBudget.restore(running.record(), definition, state.entries());
        loop(running, state, holder, definition, assembler, budget, turnNo, replay.rejectedWrite());
    }

    /**
     * 收尾中崩溃的运行不再续跑：取消请求还在就以已取消结束，否则以恢复失败结束。结果已定，直接走结束路径。
     *
     * @param current 收尾中的运行记录
     * @param token   持有者令牌
     */
    private void finishFinishingCrash(RunRecord current, HolderToken token) {
        boolean cancelled = kernel.store().cancelRequested(runId);
        FinishCause cause = cancelled ? FinishCause.CANCELLED : FinishCause.RECOVERY_FAILED;
        Run finished = Run.restore(current).interrupted().settle(cause, kernel.clock().now());
        SessionState state = SessionState.load(sessionId, kernel.store().entries(sessionId, FIRST_SEQ));
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(),
                reason -> cancellation.cancel(reason, kernel.clock().now()), kernel.telemetry()::storeCommit);
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(finished.record().status(), cause, finished.record().usage()));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(entry),
                new ExecutionStore.UpdateRun(finished.record()), new ExecutionStore.UpdateProgress(""),
                new ExecutionStore.ReleaseExecutionRight()))) {
            lost();
            return;
        }
        state.confirm();
        kernel.telemetry().runFinished(runId, finished.record().status(), cause, finished.record().usage(),
                elapsedMillis(attemptStartedNanos));
        kernel.telemetry().runTakenOver(runId, finished.record().interruptions());
        RunOutcome outcome = new RunOutcome(runId, sessionId, finished.record().status(), cause,
                cancelled ? lastAssistantText(state.entries()) : "", finished.record().usage());
        if (cancelled) {
            signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
        } else {
            signals.publish(new AgentEvent.RunFailed(sessionId, entry.seq(), runId, outcome));
        }
        signals.complete(outcome);
        kernel.releaseRun(runId);
        kernel.relay(sessionId);
    }

    /**
     * 恢复失败：把恢复中的运行直接推进到失败终态，写结束条目并释放执行权。不猜测、不续跑。
     *
     * @param recovering 恢复中的运行
     * @param state      会话状态
     * @param holder     持有者
     * @param detail     失败原因
     */
    private void failRecovery(Run recovering, SessionState state, Holder holder, String detail) {
        LOGGER.warn(RECOVERY_FAILED_LOG, detail);
        stopRecovery(recovering, state, holder, FinishCause.RECOVERY_FAILED);
    }

    /**
     * 恢复中直接结束：待对账与重试超限走这里。写结束条目、进入终态并释放执行权。
     *
     * @param recovering 恢复中的运行
     * @param state      会话状态
     * @param holder     持有者
     * @param cause      结束原因
     */
    private void stopRecovery(Run recovering, SessionState state, Holder holder, FinishCause cause) {
        Run stopped = recovering.recoverySettled(cause, kernel.clock().now());
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(RunStatus.FAILED, cause, stopped.record().usage()));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(entry),
                new ExecutionStore.UpdateRun(stopped.record()), new ExecutionStore.UpdateProgress(""),
                new ExecutionStore.ReleaseExecutionRight()))) {
            lost();
            return;
        }
        state.confirm();
        kernel.telemetry().runFinishing(runId);
        kernel.telemetry().runFinished(runId, RunStatus.FAILED, cause, stopped.record().usage(),
                elapsedMillis(attemptStartedNanos));
        RunOutcome outcome = new RunOutcome(runId, sessionId, RunStatus.FAILED, cause, "",
                stopped.record().usage());
        signals.publish(new AgentEvent.RunFailed(sessionId, entry.seq(), runId, outcome));
        signals.complete(outcome);
        kernel.releaseRun(runId);
        kernel.relay(sessionId);
    }

    /**
     * 这批条目里有没有本次运行的开始条目。有就说明它不是全新受理，接管者应当重建续跑而不是再写一次开场。
     *
     * @param stored 已落库的条目
     * @return 已经写过运行开始条目时为 true
     */
    private boolean hasRunStarted(List<Entry> stored) {
        return stored.stream().anyMatch(entry -> entry.runId().equals(runId)
                && entry.payload() instanceof EntryPayload.RunStarted);
    }

    /**
     * 恢复时先按台账做决定：待派发、派发中且只读或声明可重放的重新执行；派发中、写且不可重放的
     * 结果未知，默认停下交人工，工具声明回传模型的写成错误结果。决定在恢复中做完，执行在重建完成后进行。
     *
     * @param recovering 恢复中的运行
     * @param state      会话状态
     * @param holder     持有者
     * @return 计划，proceed 为 false 时运行已经结束或已经失去执行权
     */
    private RecoveryPlan planRecovery(Run recovering, SessionState state, Holder holder) {
        Map<String, ToolLedgerRecord> open = new HashMap<>();
        for (ToolLedgerRecord record : kernel.store().toolCalls(runId)) {
            if (record.status() != ToolLedgerStatus.FINISHED) {
                open.put(record.callId(), record);
            }
        }
        if (open.isEmpty()) {
            return new RecoveryPlan(true, List.of());
        }
        Set<Integer> truncatedTurns = new HashSet<>();
        for (Entry entry : state.entries()) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.AssistantMessage message
                    && message.finishReason() == FinishReason.LENGTH) {
                truncatedTurns.add(entry.turnNo());
            }
        }
        List<RecoveryCall> calls = new ArrayList<>(open.size());
        for (Entry entry : state.entries()) {
            if (!entry.runId().equals(runId)
                    || !(entry.payload() instanceof EntryPayload.ToolCallRequest call)) {
                continue;
            }
            ToolLedgerRecord ledger = open.remove(call.callId());
            if (ledger == null) {
                continue;
            }
            boolean truncated = truncatedTurns.contains(entry.turnNo());
            if (resultUnknown(ledger)) {
                UnknownOutcome outcome = kernel.tools().unknownOutcomeOf(call.toolName())
                        .orElse(UnknownOutcome.STOP_FOR_MANUAL);
                if (outcome == UnknownOutcome.STOP_FOR_MANUAL) {
                    stopRecovery(recovering, state, holder, FinishCause.RECONCILIATION_REQUIRED);
                    return new RecoveryPlan(false, List.of());
                }
                calls.add(new RecoveryCall(entry, call, ledger, true, truncated));
            } else {
                calls.add(new RecoveryCall(entry, call, ledger, false, truncated));
            }
        }
        if (!open.isEmpty()) {
            failRecovery(recovering, state, holder, "台账里的调用找不到对应的调用条目");
            return new RecoveryPlan(false, List.of());
        }
        return new RecoveryPlan(true, calls);
    }

    /**
     * 按计划重新处理未结的调用：结果未知但声明回传模型的写成错误结果，其余重新执行；
     * 重跑沿用原来的调用标识，结果仍与原调用条目配对。取消、失权与停机沿用正常派发路径的协议，
     * 取消时仍在宽限之外运行的工具只补结果、不结束台账，继续占用并发许可。
     *
     * @param run        运行中的运行
     * @param calls      计划里的调用，按原来的顺序
     * @param state      会话状态
     * @param definition 运行钉住的智能体定义
     * @param holder     持有者
     * @return 处理结果，proceed 为 false 时已经结束或失去执行权
     */
    private ToolReplay replayOpenToolCalls(Run run, List<RecoveryCall> calls, SessionState state,
            AgentDefinition definition, Holder holder) {
        boolean rejectedWrite = false;
        int turnNo = calls.isEmpty() ? OUTSIDE_TURNS : calls.get(0).entry().turnNo();
        for (int index = 0; index < calls.size(); index++) {
            if (rightLost()) {
                stopAfterLost();
                return new ToolReplay(false, rejectedWrite);
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return new ToolReplay(false, rejectedWrite);
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, turnNo, callEntries(calls, index), 0, null, 0L);
                return new ToolReplay(false, rejectedWrite);
            }
            RecoveryCall recovery = calls.get(index);
            if (recovery.handBack()) {
                if (!handBackUnknownOutcome(recovery.entry(), recovery.call(), recovery.ledger(), state, holder)) {
                    return new ToolReplay(false, rejectedWrite);
                }
                continue;
            }
            ToolContext context = new ToolContext(callerRef, definition.key(), runId, recovery.call().callId(),
                    cancellation);
            ToolInvocation invocation;
            long durationMillis = 0L;
            signals.publish(new AgentEvent.ToolStarted(sessionId, recovery.entry().seq(), runId,
                    recovery.call().callId(), recovery.call().toolName(), ToolStatus.RUNNING));
            ToolCatalog.ToolCallPlan plan = kernel.tools().prepare(context, recovery.call().toolName(),
                    recovery.call().arguments(), definition.tools(), recovery.truncated());
            if (plan.rejection().isPresent()) {
                invocation = plan.rejection().get();
                rejectedWrite = rejectedWrite || plan.rejectedByApproval();
            } else {
                if (plan.requiresPermit() && recovery.ledger().status() == ToolLedgerStatus.PENDING
                        && !holder.commit(List.of(
                                new ExecutionStore.PermitToolLedger(context.idempotencyKey())))) {
                    lost();
                    return new ToolReplay(false, rejectedWrite);
                }
                long started = kernel.clock().nanoTime();
                ToolExecution execution = kernel.tools().execute(plan, cancellation);
                durationMillis = elapsedMillis(started);
                if (execution.cancelled()) {
                    if (!cancelReplayCall(recovery, context, execution, durationMillis, state, holder)) {
                        return new ToolReplay(false, rejectedWrite);
                    }
                    settleCancelled(run, state, holder, turnNo, callEntries(calls, index + 1), 0, null, 0L);
                    return new ToolReplay(false, rejectedWrite);
                }
                invocation = execution.invocation();
            }
            Entry result = state.propose(runId, recovery.entry().turnNo(),
                    new EntryPayload.ToolResult(recovery.call().callId(), invocation.status(),
                            invocation.content(), invocation.truncated()));
            if (!holder.commit(List.of(new ExecutionStore.AppendEntry(result),
                    new ExecutionStore.FinishToolLedger(context.idempotencyKey(), durationMillis)))) {
                lost();
                return new ToolReplay(false, rejectedWrite);
            }
            state.confirm();
            signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId,
                    recovery.call().callId(), recovery.call().toolName(), invocation.status()));
            kernel.telemetry().toolCall(runId, recovery.call().toolName(), invocation.status(), durationMillis);
        }
        return new ToolReplay(true, rejectedWrite);
    }

    /**
     * 补写一次因取消而中断的重跑调用：结果写成已取消；工具在宽限时间内退出时同时结束台账，
     * 超过宽限的只补结果、保留台账并继续占用并发许可，与正常派发路径一致。
     *
     * @param recovery       计划里的调用
     * @param context        调用上下文
     * @param execution      被取消的执行结果
     * @param durationMillis 已经执行的毫秒数
     * @param state          会话状态
     * @param holder         持有者
     * @return 提交成功时为 true
     */
    private boolean cancelReplayCall(RecoveryCall recovery, ToolContext context, ToolExecution execution,
            long durationMillis, SessionState state, Holder holder) {
        Entry result = state.propose(runId, recovery.entry().turnNo(),
                new EntryPayload.ToolResult(recovery.call().callId(), ToolStatus.CANCELLED, CANCELLED_RESULT,
                        false));
        List<ExecutionStore.Write> writes = new ArrayList<>(2);
        writes.add(new ExecutionStore.AppendEntry(result));
        if (awaitExit(execution.exit())) {
            writes.add(new ExecutionStore.FinishToolLedger(context.idempotencyKey(), durationMillis));
        } else {
            kernel.telemetry().toolLeftBehind(runId, execution.callId(), durationMillis);
            deferPermit(execution.exit());
        }
        if (!holder.commit(writes)) {
            lost();
            return false;
        }
        state.confirm();
        signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, recovery.call().callId(),
                recovery.call().toolName(), ToolStatus.CANCELLED));
        kernel.telemetry().toolCall(runId, recovery.call().toolName(), ToolStatus.CANCELLED, durationMillis);
        return true;
    }

    /**
     * 从计划里的指定位置起取出原来的工具调用条目，交给取消收尾补写结果。
     *
     * @param calls     计划里的调用
     * @param fromIndex 从这里开始
     * @return 工具调用条目
     */
    private static List<Entry> callEntries(List<RecoveryCall> calls, int fromIndex) {
        List<Entry> entries = new ArrayList<>(calls.size() - fromIndex);
        for (int index = fromIndex; index < calls.size(); index++) {
            entries.add(calls.get(index).entry());
        }
        return entries;
    }

    /**
     * 台账是不是「写调用已派发但结果未知」：派发中、不是只读、也没有声明可重放。
     *
     * @param ledger 台账行
     * @return 结果未知时为 true
     */
    private static boolean resultUnknown(ToolLedgerRecord ledger) {
        return ledger.status() == ToolLedgerStatus.DISPATCHING
                && ledger.riskLevel() != RiskLevel.READ_ONLY && !ledger.replaySafe();
    }

    /**
     * 把结果未知的写调用作为错误结果回传模型：写一条失败的工具结果条目并结束台账行，工具本身不再执行。
     *
     * @param callEntry 原来的工具调用条目
     * @param call      调用内容
     * @param ledger    台账行
     * @param state     会话状态
     * @param holder    持有者
     * @return 提交成功时为 true
     */
    private boolean handBackUnknownOutcome(Entry callEntry, EntryPayload.ToolCallRequest call,
            ToolLedgerRecord ledger, SessionState state, Holder holder) {
        Entry result = state.propose(runId, callEntry.turnNo(), new EntryPayload.ToolResult(call.callId(),
                ToolStatus.FAILED, UNKNOWN_OUTCOME_RESULT, false));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(result),
                new ExecutionStore.FinishToolLedger(ledger.idempotencyKey(), 0L)))) {
            lost();
            return false;
        }
        state.confirm();
        signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, call.callId(),
                call.toolName(), ToolStatus.FAILED));
        kernel.telemetry().toolCall(runId, call.toolName(), ToolStatus.FAILED, 0L);
        return true;
    }

    /**
     * 从条目里找本次运行最后一条助手回复的文本，供收尾中崩溃后的已取消结果使用。
     *
     * @param stored 已落库的条目
     * @return 最后一条助手回复的文本，没有时为空串
     */
    private String lastAssistantText(List<Entry> stored) {
        String text = "";
        for (Entry entry : stored) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.AssistantMessage message) {
                text = message.text();
            }
        }
        return text;
    }

    /**
     * 并发许可是否交给了遗留工具，由工具退出时的回调归还。
     *
     * @return 已经交给遗留工具时为 true
     */
    boolean permitDeferred() {
        return permitDeferred;
    }

    /**
     * 以持有者的身份走完一问一答。
     *
     * @param queued 获权后复核到的排队中的运行记录
     * @param token  获取执行权时写入的令牌
     * @param stored 获权时读到的条目
     */
    private void run(RunRecord queued, HolderToken token, List<Entry> stored) {
        Run run = Run.acquire(queued);
        SessionState state = SessionState.load(sessionId, stored);
        AgentDefinition definition = kernel.definition(queued.configHash());
        int contextWindow = kernel.contextWindow(definition.modelChannel());
        ModelInputAssembler assembler = new ModelInputAssembler(ModelInputAssembler.charBudget(contextWindow));
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(),
                reason -> cancellation.cancel(reason, kernel.clock().now()), kernel.telemetry()::storeCommit);
        RunBudget budget = RunBudget.restore(queued, definition, state.entries());

        List<ExecutionStore.Write> opening = new ArrayList<>(OPENING_CAPACITY);
        if (!state.sessionCreated()) {
            opening.add(new ExecutionStore.AppendEntry(state.propose(runId, OUTSIDE_TURNS,
                    new EntryPayload.SessionCreated(agentKey()))));
        }
        Entry started = state.propose(runId, OUTSIDE_TURNS, new EntryPayload.RunStarted(queued.configHash()));
        opening.add(new ExecutionStore.AppendEntry(started));
        opening.add(new ExecutionStore.AppendEntry(
                state.propose(runId, FIRST_TURN, new EntryPayload.UserMessage(queued.input()))));
        opening.add(new ExecutionStore.UpdateRun(run.record()));
        if (!holder.commit(opening)) {
            lost();
            return;
        }
        state.confirm();
        signals.publish(new AgentEvent.RunStarted(sessionId, started.seq(), runId));

        loop(run, state, holder, definition, assembler, budget, FIRST_TURN, false);
    }

    /**
     * 运行主循环：从给定的回合序号开始，每一回合调用一次模型，必要时执行工具，直到收尾或停在安全点。
     * 新运行从第一回合开始，接管的运行从已落库的回合数之后继续。
     *
     * @param run             运行中的运行
     * @param state           会话状态
     * @param holder          持有者
     * @param definition      运行钉住的智能体定义
     * @param assembler       装配器
     * @param budget          预算记账
     * @param turnNo          下一个回合的序号
     * @param rejectedWrite   上一个工具回合是否有写调用被拒绝
     */
    private void loop(Run run, SessionState state, Holder holder, AgentDefinition definition,
            ModelInputAssembler assembler, RunBudget budget, int turnNo, boolean rejectedWrite) {
        int contextWindow = kernel.contextWindow(definition.modelChannel());
        int triggerTokens = contextWindow - Math.max(MIN_BUDGET_TOKENS, contextWindow / RESERVE_DIVISOR);
        int retentionTokens = Math.max(MIN_BUDGET_TOKENS, triggerTokens / RETENTION_DIVISOR);
        boolean overflowRetried = false;
        while (true) {
            if (rightLost()) {
                stopAfterLost();
                return;
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return;
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return;
            }
            ProgressPersistence progress = new ProgressPersistence(kernel.progressPersistInterval(),
                    ProgressPersistence.progressOnly(holder), kernel.clock()::nanoTime);
            RunStreamObserver observer = new RunStreamObserver(signals, sessionId, runId, progress, cancellation,
                    monitor(definition));
            TurnResult turn = kernel.strategy(definition.mode())
                    .run(definition, sessionId, state.entries(), kernel.model(definition.modelChannel()), observer,
                            kernel.toolSpecs(definition), assembler);
            progress.stop();
            if (rightLost()) {
                stopAfterLost();
                return;
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return;
            }
            if (turn instanceof TurnResult.Cancelled) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return;
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return;
            }
            if (!(turn instanceof TurnResult.Replied replied)) {
                TurnResult.Failed failed = (TurnResult.Failed) turn;
                if (failed.category() == ModelErrorCategory.CONTEXT_OVERFLOW && !overflowRetried) {
                    overflowRetried = true;
                    CompactResult compacted = compact(run, state, holder, definition, assembler, retentionTokens);
                    if (compacted.status() == CompactStatus.LOST) {
                        return;
                    }
                    if (signals.shutdownRequested()) {
                        settleShutdown(compacted.run(), holder, null, 0L);
                        return;
                    }
                    if (compacted.status() == CompactStatus.CANCELLED) {
                        settleCancelled(compacted.run(), state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                        return;
                    }
                    if (compacted.status() != CompactStatus.COMPACTED) {
                        LOGGER.warn("{}：类别 {}，{}", COMPACTION_FAILED, failed.category(), failed.detail());
                        settle(compacted.run(), state, holder, FinishCause.CALL_FAILED, lastAssistantText);
                        return;
                    }
                    run = compacted.run();
                    continue;
                }
                LOGGER.warn("{}：类别 {}，{}", MODEL_FAILED, failed.category(), failed.detail());
                FinishCause cause = failed.category() == ModelErrorCategory.RATE_LIMITED
                        ? FinishCause.RATE_LIMITED : FinishCause.CALL_FAILED;
                settle(run, state, holder, cause, "");
                return;
            }
            overflowRetried = false;
            if (replied.toolCalls().isEmpty()) {
                Run next = reply(run, state, holder, turnNo, replied, rejectedWrite, budget);
                if (next == null) {
                    return;
                }
                run = next;
                turnNo++;
                TurnCheck check = checkpoint(run, state, holder, definition, assembler, budget, false,
                        triggerTokens, retentionTokens);
                run = check.run();
                if (!check.proceed()) {
                    return;
                }
                continue;
            }
            ToolTurn toolTurn = assistantWithCalls(run, state, holder, turnNo, replied, definition);
            if (toolTurn == null) {
                return;
            }
            run = toolTurn.run();
            ToolRound round = callTools(toolTurn, definition, holder, state, turnNo,
                    replied.finishReason() == FinishReason.LENGTH);
            if (!round.completed()) {
                return;
            }
            rejectedWrite = round.rejectedWrite();
            boolean repeatedCall = budget.recordToolTurn(toolTurn.calls(), round.anySucceeded());
            if (rightLost()) {
                stopAfterLost();
                return;
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return;
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return;
            }
            if (consumeInbox(state, holder, turnNo + 1) == InboxResult.LOST) {
                return;
            }
            // 排队的跟进由释放执行权后的接力与巡检推进；持有者校验由每次提交完成。
            TurnCheck check = checkpoint(run, state, holder, definition, assembler, budget, repeatedCall,
                    triggerTokens, retentionTokens);
            run = check.run();
            if (!check.proceed()) {
                return;
            }
            turnNo++;
        }
    }

    /**
     * 回合结束检查清单里的压缩、无进展与预算三项，按这个顺序检查。
     *
     * 压缩在预算之前：规模超过阈值时先生成摘要，摘要用量也进入这次运行的累计用量，
     * 再由预算闸决定还能不能开始下一回合。
     *
     * @param run             运行中的运行
     * @param state           会话状态
     * @param holder          持有者
     * @param definition      运行钉住的智能体定义
     * @param assembler       这次运行的装配器
     * @param budget          预算记账
     * @param repeatedCall    这个回合是否重复发起了调用
     * @param triggerTokens   阻塞档的触发阈值
     * @param retentionTokens 压缩后近期条目允许占用的 token 预算
     * @return 检查结果，proceed 为 true 时继续下一回合
     */
    private TurnCheck checkpoint(Run run, SessionState state, Holder holder, AgentDefinition definition,
            ModelInputAssembler assembler, RunBudget budget, boolean repeatedCall, int triggerTokens,
            int retentionTokens) {
        CompactResult compacted = compactIfNeeded(run, state, holder, definition, assembler, triggerTokens,
                retentionTokens);
        if (compacted.status() == CompactStatus.LOST) {
            return new TurnCheck(compacted.run(), false);
        }
        if (signals.shutdownRequested()) {
            settleShutdown(compacted.run(), holder, null, 0L);
            return new TurnCheck(compacted.run(), false);
        }
        if (compacted.status() == CompactStatus.CANCELLED) {
            settleCancelled(compacted.run(), state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
            return new TurnCheck(compacted.run(), false);
        }
        if (compacted.status() == CompactStatus.FAILED || compacted.status() == CompactStatus.NOTHING) {
            LOGGER.warn("{}", COMPACTION_FAILED);
            settle(compacted.run(), state, holder, FinishCause.CALL_FAILED, lastAssistantText);
            return new TurnCheck(compacted.run(), false);
        }
        Run current = compacted.run();
        if (budget.noProgress(repeatedCall)) {
            kernel.telemetry().noProgress(runId, budget.idleTurns(), repeatedCall);
            settle(current, state, holder, FinishCause.NO_PROGRESS, lastAssistantText);
            return new TurnCheck(current, false);
        }
        RunBudget.Breach breach = budget.gate(current.record().turnCount(), current.record().usage(),
                kernel.clock().now());
        if (breach != null) {
            reportBudget(breach);
            settle(current, state, holder, FinishCause.BUDGET_EXHAUSTED, lastAssistantText);
            return new TurnCheck(current, false);
        }
        return new TurnCheck(current, true);
    }

    /**
     * 估算下一次请求的规模，超过上下文窗口减预留空间时先压缩。
     *
     * @param run             运行中的运行
     * @param state           会话状态
     * @param holder          持有者
     * @param definition      运行钉住的智能体定义
     * @param assembler       这次运行的装配器
     * @param triggerTokens   阻塞档的触发阈值
     * @param retentionTokens 压缩后近期条目允许占用的 token 预算
     * @return 压缩结果
     */
    private CompactResult compactIfNeeded(Run run, SessionState state, Holder holder, AgentDefinition definition,
            ModelInputAssembler assembler, int triggerTokens, int retentionTokens) {
        int estimate = assembler.estimateNextTokens(definition, sessionId, state.entries(),
                kernel.toolSpecs(definition));
        if (estimate <= triggerTokens) {
            return new CompactResult(CompactStatus.NOT_NEEDED, run);
        }
        return compact(run, state, holder, definition, assembler, retentionTokens);
    }

    /**
     * 这次运行的模型尝试记账：正常回合与压缩摘要共用渠道、超时、单价表与遥测。
     *
     * @param definition 运行钉住的智能体定义
     * @return 记账接缝
     */
    private ModelAttemptMonitor monitor(AgentDefinition definition) {
        return new ModelAttemptMonitor(runId, definition.modelChannel(), kernel.modelCallLimits(),
                kernel.modelPriceTable(), kernel.telemetry(), kernel.clock());
    }

    /**
     * 生成摘要条目：每条摘要与它的用量在同一次提交里落库，原文不删除；失败时已经生成的摘要照样落库。
     *
     * @param run             运行中的运行
     * @param state           会话状态
     * @param holder          持有者
     * @param definition      运行钉住的智能体定义
     * @param assembler       这次运行的装配器
     * @param retentionTokens 压缩后近期条目允许占用的 token 预算
     * @return 压缩结果
     */
    private CompactResult compact(Run run, SessionState state, Holder holder, AgentDefinition definition,
            ModelInputAssembler assembler, int retentionTokens) {
        ContextCompactor.Outcome outcome = ContextCompactor.compact(kernel.model(definition.modelChannel()),
                assembler, definition, sessionId, state.entries(), kernel.toolSpecs(definition), retentionTokens,
                new QuietObserver(cancellation, monitor(definition)));
        Run current = run;
        for (EntryPayload.SummaryCompaction summary : outcome.summaries()) {
            Run counted = current.recordUsage(summary.usage());
            Entry entry = state.propose(runId, OUTSIDE_TURNS, summary);
            if (!holder.commit(List.of(new ExecutionStore.AppendEntry(entry),
                    new ExecutionStore.UpdateRun(counted.record())))) {
                lost();
                return new CompactResult(CompactStatus.LOST, current);
            }
            state.confirm();
            current = counted;
        }
        if (outcome.cancelled()) {
            return new CompactResult(CompactStatus.CANCELLED, current);
        }
        if (outcome.failure() != null) {
            return new CompactResult(CompactStatus.FAILED, current);
        }
        if (!outcome.produced()) {
            return new CompactResult(CompactStatus.NOTHING, current);
        }
        return new CompactResult(CompactStatus.COMPACTED, current);
    }

    /**
     * 会话行上记下的智能体键。
     *
     * @return 智能体键
     * @throws IllegalStateException 会话行不存在
     */
    private String agentKey() {
        return kernel.store().session(sessionId).map(SessionRecord::agentKey)
                .orElseThrow(() -> new IllegalStateException(SESSION_ABSENT + sessionId.value()));
    }

    /**
     * 回合有最终回复：写助手条目并累计回合。收件箱里有插话时，把这些插话落成条目并在同一次提交里取走，
     * 然后回到回合末检查清单；没有插话才收尾。
     *
     * 如果上一个工具回合里有写调用被确认策略拒绝，说明这次运行是被拒绝终止的，
     * 结束原因记 REJECTED；否则按目标完成收尾。回复本身已经超出某道闸时直接以预算耗尽收尾；
     * 还能继续时把累计后的运行交给调用方，由回合末检查清单决定下一步。
     *
     * @param run           运行中的运行
     * @param state         会话状态
     * @param holder        持有者
     * @param turnNo        这个回合的序号
     * @param replied       这个回合的回复
     * @param rejectedWrite 上一个工具回合是否有写调用被拒绝
     * @param budget        这次运行的预算记账
     * @return 收件箱里有插话、需要继续下一回合时是累计后的运行；已经收尾时为空
     */
    private Run reply(Run run, SessionState state, Holder holder, int turnNo, TurnResult.Replied replied,
            boolean rejectedWrite, RunBudget budget) {
        Run counted = run.recordTurn(replied.usage());
        Entry assistant = state.propose(runId, turnNo,
                new EntryPayload.AssistantMessage(replied.text(), replied.usage(), replied.finishReason()));
        List<RunInputRecord> inputs = kernel.store().unconsumedRunInputs(runId);
        List<Entry> interjections = proposeInterjections(state, turnNo + 1, inputs);
        List<ExecutionStore.Write> writes = new ArrayList<>(interjections.size() + ASSISTANT_COMMIT_WRITES);
        writes.add(new ExecutionStore.AppendEntry(assistant));
        writes.add(new ExecutionStore.UpdateRun(counted.record()));
        writes.add(new ExecutionStore.UpdateProgress(""));
        for (Entry interjection : interjections) {
            writes.add(new ExecutionStore.AppendEntry(interjection));
        }
        if (!inputs.isEmpty()) {
            writes.add(new ExecutionStore.ConsumeRunInputs(inputIds(inputs),
                    interjections.get(interjections.size() - 1).seq()));
        }
        if (!holder.commit(writes)) {
            lost();
            return null;
        }
        state.confirm();
        lastAssistantText = replied.text();
        signals.publish(new AgentEvent.MessageCompleted(sessionId, assistant.seq(), runId, replied.text()));
        RunBudget.Breach overrun = budget.overrun(counted.record().turnCount(), counted.record().usage(),
                kernel.clock().now());
        if (overrun != null) {
            reportBudget(overrun);
            settle(counted, state, holder, FinishCause.BUDGET_EXHAUSTED, replied.text());
            return null;
        }
        if (!inputs.isEmpty()) {
            return counted;
        }
        settle(counted, state, holder,
                rejectedWrite ? FinishCause.REJECTED : FinishCause.GOAL_REACHED, replied.text());
        return null;
    }

    /**
     * 回合发起了工具调用：写助手条目与全部工具调用条目，累计回合，并发出完成事件。
     *
     * @param run     运行中的运行
     * @param state   会话状态
     * @param holder     持有者
     * @param turnNo     这个回合的序号
     * @param replied    这个回合的回复
     * @param definition 运行钉住的智能体定义
     * @return 写好的回合，过闸被拒时为空
     */
    private ToolTurn assistantWithCalls(Run run, SessionState state, Holder holder, int turnNo,
            TurnResult.Replied replied, AgentDefinition definition) {
        Run counted = run.recordTurn(replied.usage());
        Entry assistant = state.propose(runId, turnNo,
                new EntryPayload.AssistantMessage(replied.text(), replied.usage(), replied.finishReason()));
        List<ExecutionStore.Write> writes = new ArrayList<>(
                replied.toolCalls().size() * TOOL_CALL_WRITES + ASSISTANT_COMMIT_WRITES);
        writes.add(new ExecutionStore.AppendEntry(assistant));
        List<Entry> calls = new ArrayList<>(replied.toolCalls().size());
        for (ToolCall call : replied.toolCalls()) {
            RiskLevel risk = kernel.tools().riskOf(call.toolName()).orElse(RiskLevel.READ_ONLY);
            boolean replaySafe = kernel.tools().replaySafeOf(call.toolName()).orElse(true);
            Entry entry = state.propose(runId, turnNo, new EntryPayload.ToolCallRequest(call.callId(),
                    call.toolName(), call.arguments(), risk));
            calls.add(entry);
            writes.add(new ExecutionStore.AppendEntry(entry));
            ToolContext context = new ToolContext(callerRef, definition.key(), runId, call.callId(), cancellation);
            writes.add(new ExecutionStore.AppendToolLedger(new ToolLedgerRecord(runId, call.callId(),
                    call.toolName(), risk, replaySafe, ToolLedgerStatus.PENDING, context.idempotencyKey(), 0L)));
        }
        writes.add(new ExecutionStore.UpdateRun(counted.record()));
        writes.add(new ExecutionStore.UpdateProgress(""));
        if (!holder.commit(writes)) {
            lost();
            return null;
        }
        state.confirm();
        lastAssistantText = replied.text();
        signals.publish(new AgentEvent.MessageCompleted(sessionId, assistant.seq(), runId, replied.text()));
        return new ToolTurn(counted, calls);
    }

    /**
     * 逐个执行这个回合的工具调用：先发开始事件，准备调用；写工具先放行，再执行；
     * 最后把结果条目与台账结束写进同一个提交。
     *
     * 每个调用之前都检查取消令牌。取消之后当前调用与尚未派发的调用各补一条「已取消」结果，
     * 然后进入收尾；已经在途的工具由收尾过程中断并等待退出。
     *
     * @param toolTurn   写好的回合
     * @param definition 运行钉住的智能体定义
     * @param holder     持有者
     * @param state      会话状态
     * @param turnNo     这个回合的序号
     * @param truncated  模型输出是否被长度截断，截断时整批调用不执行
     * @return 这个回合的执行情况，过闸被拒或取消收尾时 completed 为 false
     */
    private ToolRound callTools(ToolTurn toolTurn, AgentDefinition definition, Holder holder, SessionState state,
            int turnNo, boolean truncated) {
        boolean rejectedWrite = false;
        boolean succeeded = false;
        List<Entry> calls = toolTurn.calls();
        for (int index = 0; index < calls.size(); index++) {
            if (rightLost()) {
                stopAfterLost();
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            if (signals.shutdownRequested()) {
                settleShutdown(toolTurn.run(), holder, null, 0L);
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            if (cancelled()) {
                settleCancelled(toolTurn.run(), state, holder, turnNo, calls, index, null, 0L);
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            Entry callEntry = calls.get(index);
            EntryPayload.ToolCallRequest call = (EntryPayload.ToolCallRequest) callEntry.payload();
            signals.publish(new AgentEvent.ToolStarted(sessionId, callEntry.seq(), runId, call.callId(),
                    call.toolName(), ToolStatus.RUNNING));
            ToolContext context = new ToolContext(callerRef, definition.key(), runId, call.callId(), cancellation);
            ToolCatalog.ToolCallPlan plan = kernel.tools().prepare(context, call.toolName(), call.arguments(),
                    definition.tools(), truncated);
            if (rightLost()) {
                stopAfterLost();
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            if (signals.shutdownRequested()) {
                settleShutdown(toolTurn.run(), holder, null, 0L);
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            if (cancelled()) {
                settleCancelled(toolTurn.run(), state, holder, turnNo, calls, index, null, 0L);
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            ToolInvocation invocation;
            long durationMillis = 0L;
            if (plan.rejection().isPresent()) {
                invocation = plan.rejection().get();
                rejectedWrite = rejectedWrite || plan.rejectedByApproval();
            } else {
                if (plan.requiresPermit() && !holder.commit(List.of(
                        new ExecutionStore.PermitToolLedger(context.idempotencyKey())))) {
                    lost();
                    return new ToolRound(false, rejectedWrite, succeeded);
                }
                if (rightLost()) {
                    stopAfterLost();
                    return new ToolRound(false, rejectedWrite, succeeded);
                }
                if (signals.shutdownRequested()) {
                    settleShutdown(toolTurn.run(), holder, null, 0L);
                    return new ToolRound(false, rejectedWrite, succeeded);
                }
                if (cancelled()) {
                    settleCancelled(toolTurn.run(), state, holder, turnNo, calls, index, null, 0L);
                    return new ToolRound(false, rejectedWrite, succeeded);
                }
                long started = kernel.clock().nanoTime();
                ToolExecution execution = kernel.tools().execute(plan, cancellation);
                durationMillis = elapsedMillis(started);
                if (execution.cancelled()) {
                    if (rightLost()) {
                        stopAfterLost();
                        return new ToolRound(false, rejectedWrite, succeeded);
                    }
                    if (signals.shutdownRequested()) {
                        settleShutdown(toolTurn.run(), holder, execution, durationMillis);
                        return new ToolRound(false, rejectedWrite, succeeded);
                    }
                    settleCancelled(toolTurn.run(), state, holder, turnNo, calls, index, execution, durationMillis);
                    return new ToolRound(false, rejectedWrite, succeeded);
                }
                invocation = execution.invocation();
            }
            Entry result = state.propose(runId, turnNo, new EntryPayload.ToolResult(call.callId(),
                    invocation.status(), invocation.content(), invocation.truncated()));
            List<ExecutionStore.Write> writes = List.of(new ExecutionStore.AppendEntry(result),
                    new ExecutionStore.FinishToolLedger(context.idempotencyKey(), durationMillis));
            if (!holder.commit(writes)) {
                lost();
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            state.confirm();
            succeeded = succeeded || invocation.status() == ToolStatus.SUCCEEDED;
            signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, call.callId(),
                    call.toolName(), invocation.status()));
            kernel.telemetry().toolCall(runId, call.toolName(), invocation.status(), durationMillis);
        }
        return new ToolRound(true, rejectedWrite, succeeded);
    }

    /**
     * 取消收尾：记录停止输出，进入收尾中，等在途工具在宽限时间内退出，再补齐工具结果并写终态。
     *
     * 进入收尾中之后不派发新工作。超过宽限仍未退出的工具记为遗留，并发许可留到它真正退出时再归还。
     *
     * @param run            运行中的运行
     * @param state          会话状态
     * @param holder         持有者
     * @param turnNo         工具所在回合的序号，没有工具时传 0
     * @param calls          这个回合的全部工具调用条目，没有工具时为空列表
     * @param fromIndex      从这里开始的调用尚未返回，需要补「已取消」结果
     * @param inFlight       刚被中断的在途调用，没有时为空
     * @param inFlightMillis 在途调用已经执行的毫秒数
     */
    private void settleCancelled(Run run, SessionState state, Holder holder, int turnNo, List<Entry> calls,
            int fromIndex, ToolExecution inFlight, long inFlightMillis) {
        long cleanupStartedNanos = kernel.clock().nanoTime();
        if (!outputStopped) {
            outputStopped = true;
            kernel.telemetry().outputStopped(runId, kernel.clock().now());
        }
        Run finishing = run.record().status() == RunStatus.FINISHING ? run : run.beginFinishing();
        kernel.telemetry().runFinishing(runId);
        if (!holder.commit(List.of(new ExecutionStore.UpdateRun(finishing.record())))) {
            lost();
            return;
        }
        signals.publish(new AgentEvent.RunFinishing(sessionId, runId, FinishCause.CANCELLED));

        boolean leftover = false;
        if (inFlight != null) {
            leftover = !awaitExit(inFlight.exit());
            if (leftover) {
                kernel.telemetry().toolLeftBehind(runId, inFlight.callId(), inFlightMillis);
                deferPermit(inFlight.exit());
            }
        }

        List<ExecutionStore.Write> writes = new ArrayList<>(calls.size() * TOOL_CALL_WRITES + OPENING_CAPACITY);
        List<EntryPayload.ToolCallRequest> cancelledCalls = new ArrayList<>(calls.size() - fromIndex);
        List<Entry> results = new ArrayList<>(calls.size() - fromIndex);
        for (int index = fromIndex; index < calls.size(); index++) {
            EntryPayload.ToolCallRequest call = (EntryPayload.ToolCallRequest) calls.get(index).payload();
            Entry result = state.propose(runId, turnNo, new EntryPayload.ToolResult(call.callId(),
                    ToolStatus.CANCELLED, CANCELLED_RESULT, false));
            results.add(result);
            cancelledCalls.add(call);
            writes.add(new ExecutionStore.AppendEntry(result));
            boolean stillRunning = inFlight != null && index == fromIndex && leftover;
            if (!stillRunning) {
                long duration = inFlight != null && index == fromIndex ? inFlightMillis : 0L;
                writes.add(new ExecutionStore.FinishToolLedger(new ToolIdempotencyKey(runId, call.callId()),
                        duration));
            }
        }
        Run finished = finishing.settle(FinishCause.CANCELLED, kernel.clock().now());
        RunRecord record = finished.record();
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(record.status(), FinishCause.CANCELLED, record.usage()));
        writes.add(new ExecutionStore.AppendEntry(entry));
        writes.add(new ExecutionStore.UpdateRun(record));
        writes.add(new ExecutionStore.UpdateProgress(""));
        writes.add(new ExecutionStore.ReleaseExecutionRight());
        if (!holder.commit(writes)) {
            lost();
            return;
        }
        state.confirm();
        for (int index = 0; index < results.size(); index++) {
            Entry result = results.get(index);
            EntryPayload.ToolCallRequest call = cancelledCalls.get(index);
            signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, call.callId(),
                    call.toolName(), ToolStatus.CANCELLED));
            kernel.telemetry().toolCall(runId, call.toolName(), ToolStatus.CANCELLED, 0L);
        }
        RunOutcome outcome = cancelledOutcome(record);
        signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
        signals.complete(outcome);
        Instant cleanupNow = kernel.clock().now();
        long cleanupMillis = elapsedMillis(cleanupStartedNanos);
        kernel.telemetry().cleanupCompleted(runId, cleanupNow, leftover ? 1 : 0, cleanupMillis);
        kernel.telemetry().runFinished(runId, record.status(), FinishCause.CANCELLED, record.usage(),
                elapsedMillis(attemptStartedNanos));
        if (!permitDeferred) {
            kernel.releaseRun(runId);
        }
        kernel.relay(sessionId);
    }

    /**
     * 等在途工具真正退出，最长等内核配置的宽限时间。
     *
     * @param exit 工具方法退出时完成的信号
     * @return 在宽限时间内退出时为 true
     */
    private boolean awaitExit(CompletionStage<Void> exit) {
        Duration grace = kernel.cancelGrace();
        if (grace.isZero()) {
            return exit.toCompletableFuture().isDone();
        }
        try {
            exit.toCompletableFuture().get(grace.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (TimeoutException exception) {
            return false;
        } catch (ExecutionException exception) {
            return true;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 把并发许可交给遗留工具：工具真正退出后归还许可，并接力调度下一个排队中的运行。
     *
     * @param exit 工具方法退出时完成的信号
     */
    private void deferPermit(CompletionStage<Void> exit) {
        permitDeferred = true;
        kernel.deferRunPermit(runId, sessionId, exit);
    }

    /**
     * 取走收件箱：把全部未取走的输入落成插话用户条目，并在同一次提交里标记已取走。
     * 取走失败意味着已经失去执行权，运行停在安全点。
     *
     * @param state  会话状态
     * @param holder 持有者
     * @param turnNo 这些条目所属的回合
     * @return 取走结果
     */
    private InboxResult consumeInbox(SessionState state, Holder holder, int turnNo) {
        List<RunInputRecord> inputs = kernel.store().unconsumedRunInputs(runId);
        if (inputs.isEmpty()) {
            return InboxResult.NONE;
        }
        List<Entry> entries = proposeInterjections(state, turnNo, inputs);
        List<ExecutionStore.Write> writes = new ArrayList<>(entries.size() + 1);
        for (Entry entry : entries) {
            writes.add(new ExecutionStore.AppendEntry(entry));
        }
        writes.add(new ExecutionStore.ConsumeRunInputs(inputIds(inputs), entries.get(entries.size() - 1).seq()));
        if (!holder.commit(writes)) {
            lost();
            return InboxResult.LOST;
        }
        state.confirm();
        return InboxResult.CONSUMED;
    }

    /**
     * 为收件箱里的输入提出用户条目，标记为插话。
     *
     * @param state  会话状态
     * @param turnNo 条目所属的回合
     * @param inputs 收件箱里的输入
     * @return 提出的条目，顺序与输入一致
     */
    private List<Entry> proposeInterjections(SessionState state, int turnNo, List<RunInputRecord> inputs) {
        List<Entry> entries = new ArrayList<>(inputs.size());
        for (RunInputRecord input : inputs) {
            entries.add(state.propose(runId, turnNo, new EntryPayload.UserMessage(input.text(), true)));
        }
        return entries;
    }

    /**
     * 收件箱行的标识列表。
     *
     * @param inputs 收件箱里的输入
     * @return 标识列表
     */
    private static List<Long> inputIds(List<RunInputRecord> inputs) {
        List<Long> ids = new ArrayList<>(inputs.size());
        for (RunInputRecord input : inputs) {
            ids.add(input.id());
        }
        return ids;
    }

    /**
     * 从单调时钟读出的纳秒间隔换算成毫秒，负数按 0 处理。
     *
     * @param startedNanos 开始时的纳秒读数
     * @return 耗时毫秒数
     */
    private long elapsedMillis(long startedNanos) {
        long elapsed = kernel.clock().nanoTime() - startedNanos;
        return elapsed <= 0L ? 0L : elapsed / NANOS_PER_MILLI;
    }

    /**
     * 从受理时刻到现在的排队毫秒数，负数按 0 处理。
     *
     * @param record 运行记录
     * @return 排队毫秒数
     */
    private long queueWaitMillis(RunRecord record) {
        long millis = Duration.between(record.createdAt(), kernel.clock().now()).toMillis();
        return Math.max(0L, millis);
    }

    /**
     * 上报预算耗尽：标明是哪一道闸、已经用了多少、上限是多少。
     *
     * @param breach 预算判断结果
     */
    private void reportBudget(RunBudget.Breach breach) {
        kernel.telemetry().budgetExhausted(runId, breach.gate(), breach.used(), breach.limit());
    }

    /**
     * 收尾：进入收尾中，再按结束原因进入终态，同一次提交里让出执行权。
     *
     * @param run     运行中的运行
     * @param state   会话状态
     * @param holder  持有者
     * @param cause   结束原因
     * @param text    最终结果里的回复文本
     */
    private void settle(Run run, SessionState state, Holder holder, FinishCause cause, String text) {
        Run finished = run.beginFinishing().settle(cause, kernel.clock().now());
        RunRecord record = finished.record();
        kernel.telemetry().runFinishing(runId);
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(record.status(), cause, record.usage()));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(entry), new ExecutionStore.UpdateRun(record),
                new ExecutionStore.UpdateProgress(""), new ExecutionStore.ReleaseExecutionRight()))) {
            lost();
            return;
        }
        state.confirm();
        kernel.telemetry().runFinished(runId, record.status(), cause, record.usage(),
                elapsedMillis(attemptStartedNanos));
        RunOutcome outcome = new RunOutcome(runId, sessionId, record.status(), cause, text, record.usage());
        if (outcome.succeeded()) {
            signals.publish(new AgentEvent.RunCompleted(sessionId, entry.seq(), runId, outcome));
        } else {
            signals.publish(new AgentEvent.RunFailed(sessionId, entry.seq(), runId, outcome));
        }
        signals.complete(outcome);
        kernel.releaseRun(runId);
        kernel.relay(sessionId);
    }

    /**
     * 让出执行权，成功之后归还并发许可并交给内核接力。
     *
     * @param token 获取执行权时写入的令牌
     */
    private void release(HolderToken token) {
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(), reason -> {
        }, kernel.telemetry()::storeCommit);
        if (holder.commit(List.of(new ExecutionStore.ReleaseExecutionRight()))) {
            kernel.releaseRun(runId);
            kernel.relay(sessionId);
        }
    }

    /**
     * 安全点检查取消：先看内存令牌，没有再看运行行上的取消标志。运行行上的标志是跨实例的持久信号，
     * 广播丢了，最晚在下一个安全点也会发现。
     *
     * @return 已请求取消时为 true
     */
    private boolean cancelled() {
        if (cancellation.isCancelled()) {
            return true;
        }
        if (kernel.store().cancelRequested(runId)) {
            cancellation.cancel(null, kernel.clock().now());
            return true;
        }
        return false;
    }

    /**
     * 是否已经在心跳里失去执行权。
     *
     * @return 已经失去时为 true
     */
    private boolean rightLost() {
        return executionRightLost;
    }

    /**
     * 心跳报告失去执行权：置标志并取消内存令牌，让模型流与工具循环尽快在安全点退出。
     */
    private void leaseLost() {
        executionRightLost = true;
        cancellation.cancel(LEASE_LOST, kernel.clock().now());
    }

    /**
     * 失去执行权后自停：不再提交，只把句柄以异常结束。运行行保持已经落库的状态，由接管方处理。
     */
    private void stopAfterLost() {
        if (!signals.terminal()) {
            signals.fail(new IllegalStateException(RIGHT_LOST));
        }
    }

    /**
     * 优雅停机收尾：等在途工具在宽限时间内退出，把运行写回排队并在同一事务里释放执行权，然后交还并发许可。
     * 不写终态、不接力，运行由别的实例在下一个巡检周期接手。
     *
     * @param run            运行中的运行
     * @param holder         持有者
     * @param inFlight       刚被中断的在途调用，没有时为空
     * @param inFlightMillis 在途调用已经执行的毫秒数
     */
    private void settleShutdown(Run run, Holder holder, ToolExecution inFlight, long inFlightMillis) {
        if (inFlight != null && !awaitExit(inFlight.exit())) {
            kernel.telemetry().toolLeftBehind(runId, inFlight.callId(), inFlightMillis);
        }
        List<ExecutionStore.Write> writes;
        if (run.record().status() == RunStatus.RUNNING) {
            writes = List.of(new ExecutionStore.UpdateRun(run.requeue().record()),
                    new ExecutionStore.ReleaseExecutionRight());
        } else {
            writes = List.of(new ExecutionStore.ReleaseExecutionRight());
        }
        if (!holder.commit(writes)) {
            lost();
            return;
        }
        kernel.abandonRun(runId);
        kernel.releaseRun(runId);
    }

    /**
     * 过闸被拒：本实例已经失去执行权，停在这里。若失权的原因是排队中的运行已被取消，
     * 以已取消结束句柄，而不是报告异常。
     */
    private void lost() {
        if (signals.terminal()) {
            return;
        }
        RunRecord current = kernel.store().run(runId).orElse(null);
        if (current != null && current.status() == RunStatus.CANCELLED) {
            RunOutcome outcome = cancelledOutcome(current);
            signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
            signals.complete(outcome);
            return;
        }
        signals.fail(new IllegalStateException(RIGHT_LOST));
    }

    /**
     * 用运行记录构造已取消的最终结果。
     *
     * @param record 运行记录，状态是已取消
     * @return 最终结果
     */
    private RunOutcome cancelledOutcome(RunRecord record) {
        return new RunOutcome(runId, sessionId, RunStatus.CANCELLED, FinishCause.CANCELLED, lastAssistantText,
                record.usage());
    }

    /**
     * 一次工具调用回合写好的事实：累计回合后的运行与工具调用条目。
     *
     * @param run   累计回合后的运行
     * @param calls 工具调用条目，按模型给出的顺序
     * @author liushuo
     * @date 2026/12/06
     */
    private record ToolTurn(Run run, List<Entry> calls) {
    }

    /**
     * 一个工具回合的执行情况：是否全部写完、是否有写调用被确认策略拒绝、是否有工具成功返回。
     *
     * @param completed     全部结果写完时为 true
     * @param rejectedWrite 有写调用因需要确认被拒绝
     * @param anySucceeded  至少有一个工具成功返回
     * @author liushuo
     * @date 2026/12/06
     */
    private record ToolRound(boolean completed, boolean rejectedWrite, boolean anySucceeded) {
    }

    /**
     * 取走收件箱的结果。
     */
    private enum InboxResult {

        /** 没有待取走的输入。 */
        NONE,

        /** 取走了输入并落成条目。 */
        CONSUMED,

        /** 提交被拒，运行停在安全点。 */
        LOST
    }

    /**
     * 一次压缩尝试的结果。
     */
    private enum CompactStatus {

        /** 估算规模没有超过触发阈值，不需要压缩。 */
        NOT_NEEDED,

        /** 至少生成了一条摘要并落库。 */
        COMPACTED,

        /** 超过阈值但没有可压缩的切点。 */
        NOTHING,

        /** 摘要调用失败。 */
        FAILED,

        /** 摘要调用期间运行被取消。 */
        CANCELLED,

        /** 落库时过闸被拒。 */
        LOST
    }

    /**
     * 压缩尝试的结果：状态与压缩之后的运行。
     *
     * @param status 结果状态
     * @param run    压缩之后的运行
     */
    private record CompactResult(CompactStatus status, Run run) {
    }

    /**
     * 恢复时处理台账里未结调用的结果。
     *
     * @param proceed       是否继续重建并续跑
     * @param rejectedWrite 重跑时有写调用因需要确认被拒绝
     * @author liushuo
     * @date 2026/12/06
     */
    private record ToolReplay(boolean proceed, boolean rejectedWrite) {
    }

    /**
     * 接管时的重建计划：可以继续时带上需要重新处理的调用。
     *
     * @param proceed 是否继续重建并续跑
     * @param calls   需要重新处理的未结调用，按原来的顺序
     * @author liushuo
     * @date 2026/12/06
     */
    private record RecoveryPlan(boolean proceed, List<RecoveryCall> calls) {
    }

    /**
     * 一个未结调用及它的处理方式。
     *
     * @param entry     原来的工具调用条目
     * @param call      调用内容
     * @param ledger    台账行
     * @param handBack  结果未知且声明回传模型，是否只写成错误结果、不重新执行
     * @param truncated 模型输出被长度截断，整批调用不得执行
     * @author liushuo
     * @date 2026/12/06
     */
    private record RecoveryCall(Entry entry, EntryPayload.ToolCallRequest call, ToolLedgerRecord ledger,
            boolean handBack, boolean truncated) {
    }

    /**
     * 回合末检查的结果。
     *
     * @param run     检查之后的运行
     * @param proceed 是否继续下一个回合
     */
    private record TurnCheck(Run run, boolean proceed) {
    }

    /**
     * 摘要调用的观察者：不推送增量，只把取消令牌交给模型调用。
     */
    private static final class QuietObserver implements ModelStreamObserver {

        /** 这个运行的取消令牌。 */
        private final CancellationToken cancellation;

        /** 模型尝试的记账接缝。 */
        private final ModelAttemptMonitor monitor;

        /**
         * 用取消令牌与尝试记账构造。
         *
         * @param cancellation 取消令牌
         * @param monitor      模型尝试的记账接缝
         */
        QuietObserver(CancellationToken cancellation, ModelAttemptMonitor monitor) {
            this.cancellation = cancellation;
            this.monitor = monitor;
        }

        /**
         * 摘要内容不推送给订阅者。
         *
         * @param text 文本增量
         */
        @Override
        public void onDelta(String text) {
        }

        /**
         * 摘要调用不需要定时唤醒。
         *
         * @return 零
         */
        @Override
        public long idleMillis() {
            return 0L;
        }

        /**
         * 摘要调用不落进度。
         */
        @Override
        public void onIdle() {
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
            monitor.attemptFinished(report);
        }
    }
}
