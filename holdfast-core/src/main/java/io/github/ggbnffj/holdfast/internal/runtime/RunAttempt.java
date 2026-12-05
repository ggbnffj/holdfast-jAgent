package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.internal.governance.Holder;
import io.github.ggbnffj.holdfast.internal.governance.ToolCatalog;
import io.github.ggbnffj.holdfast.internal.governance.ToolInvocation;
import io.github.ggbnffj.holdfast.internal.orchestration.TurnResult;
import io.github.ggbnffj.holdfast.internal.state.Run;
import io.github.ggbnffj.holdfast.internal.state.SessionState;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * 一次运行尝试：取得执行权，以持有者的身份把一问一答从头走到尾。
 *
 * 职责说明：
 * 获权是一次带条件的更新，拿到令牌后先复核运行仍在排队中。随后一问一答从一次过闸提交开始：
 * 写会话创建、运行开始与用户条目，并把运行流转到运行中。之后每个回合调用一次模型：
 * 模型给出结论就写助手条目并收尾；模型发起工具调用就把助手条目与全部工具调用条目一次提交，
 * 再逐个执行只读工具、各写一条工具结果条目，然后进入下一个回合。收尾时写结束条目、进入终态并让出执行权。
 * 每次提交成功之后才发布对应的事件、确认内存视图。让出执行权、归还并发许可之后由内核接力，
 * 去找这个会话下一个排队中的运行。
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

    /** 获权之后运行已经不在排队中。 */
    private static final String RUN_CHANGED = "取得执行权之后运行已经不在排队中，已让出执行权";

    /** 运行异常终止时记录的说明。 */
    private static final String ATTEMPT_CRASHED = "运行异常终止，保持已经落库的状态，等租约到期后由接管方处理";

    /** 模型调用失败时记录的说明。 */
    private static final String MODEL_FAILED = "模型调用失败，运行以调用失败结束";

    /** 会话行找不到时报告的原因。 */
    private static final String SESSION_ABSENT = "会话不存在：";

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
    }

    /**
     * 执行这次尝试：争取执行权，拿到就把一问一答走完。
     */
    void execute() {
        HolderToken token = HolderToken.issue();
        boolean acquired;
        try {
            acquired = kernel.store().acquire(sessionId, runId, token, kernel.lease());
        } catch (RuntimeException exception) {
            LOGGER.error(ACQUIRE_FAILED, exception);
            return;
        }
        if (!acquired) {
            return;
        }
        try {
            RunRecord current = kernel.store().run(runId).orElse(null);
            if (current == null || current.status() != RunStatus.QUEUED) {
                release(token);
                signals.fail(new IllegalStateException(RUN_CHANGED));
                return;
            }
            run(current, token);
        } catch (RuntimeException exception) {
            LOGGER.error(ATTEMPT_CRASHED, exception);
            signals.fail(exception);
        }
    }

    /**
     * 以持有者的身份走完一问一答。
     *
     * @param queued 获权后复核到的排队中的运行记录
     * @param token  获取执行权时写入的令牌
     */
    private void run(RunRecord queued, HolderToken token) {
        Run run = Run.acquire(queued);
        SessionState state = SessionState.load(sessionId, kernel.store().entries(sessionId, FIRST_SEQ));
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease());
        AgentDefinition definition = kernel.definition(queued.configHash());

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

        int turnNo = FIRST_TURN;
        boolean rejectedWrite = false;
        while (true) {
            ProgressPersistence progress = new ProgressPersistence(kernel.progressPersistInterval(),
                    ProgressPersistence.progressOnly(holder), kernel.clock()::nanoTime);
            RunStreamObserver observer = new RunStreamObserver(signals, sessionId, runId, progress);
            TurnResult turn = kernel.strategy(definition.mode())
                    .run(definition, state.entries(), kernel.model(definition.modelChannel()), observer,
                            kernel.toolSpecs(definition));
            progress.stop();
            if (!(turn instanceof TurnResult.Replied replied)) {
                TurnResult.Failed failed = (TurnResult.Failed) turn;
                LOGGER.warn("{}：类别 {}，{}", MODEL_FAILED, failed.category(), failed.detail());
                settle(run, state, holder, FinishCause.CALL_FAILED, "");
                return;
            }
            if (replied.toolCalls().isEmpty()) {
                reply(run, state, holder, turnNo, replied, rejectedWrite);
                return;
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
            turnNo++;
        }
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
     * 回合有最终回复：写助手条目并累计回合，然后收尾。
     *
     * 如果上一个工具回合里有写调用被确认策略拒绝，说明这次运行是被拒绝终止的，
     * 结束原因记 REJECTED；否则按目标完成收尾。
     *
     * @param run           运行中的运行
     * @param state         会话状态
     * @param holder        持有者
     * @param turnNo        这个回合的序号
     * @param replied       这个回合的回复
     * @param rejectedWrite 上一个工具回合是否有写调用被拒绝
     */
    private void reply(Run run, SessionState state, Holder holder, int turnNo, TurnResult.Replied replied,
            boolean rejectedWrite) {
        Run counted = run.recordTurn(replied.usage());
        Entry assistant = state.propose(runId, turnNo,
                new EntryPayload.AssistantMessage(replied.text(), replied.usage(), replied.finishReason()));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(assistant),
                new ExecutionStore.UpdateRun(counted.record()), new ExecutionStore.UpdateProgress("")))) {
            lost();
            return;
        }
        state.confirm();
        signals.publish(new AgentEvent.MessageCompleted(sessionId, assistant.seq(), runId, replied.text()));
        settle(counted, state, holder,
                rejectedWrite ? FinishCause.REJECTED : FinishCause.GOAL_REACHED, replied.text());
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
            ToolContext context = new ToolContext(callerRef, definition.key(), runId, call.callId());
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
        signals.publish(new AgentEvent.MessageCompleted(sessionId, assistant.seq(), runId, replied.text()));
        return new ToolTurn(counted, calls);
    }

    /**
     * 逐个执行这个回合的工具调用：先发开始事件，准备调用；写工具先放行，再执行；
     * 最后把结果条目与台账结束写进同一个提交。
     *
     * @param toolTurn   写好的回合
     * @param definition 运行钉住的智能体定义
     * @param holder     持有者
     * @param state      会话状态
     * @param turnNo     这个回合的序号
     * @param truncated  模型输出是否被长度截断，截断时整批调用不执行
     * @return 这个回合的执行情况，过闸被拒时 completed 为 false
     */
    private ToolRound callTools(ToolTurn toolTurn, AgentDefinition definition, Holder holder, SessionState state,
            int turnNo, boolean truncated) {
        boolean rejectedWrite = false;
        for (Entry callEntry : toolTurn.calls()) {
            EntryPayload.ToolCallRequest call = (EntryPayload.ToolCallRequest) callEntry.payload();
            signals.publish(new AgentEvent.ToolStarted(sessionId, callEntry.seq(), runId, call.callId(),
                    call.toolName(), ToolStatus.RUNNING));
            ToolContext context = new ToolContext(callerRef, definition.key(), runId, call.callId());
            ToolCatalog.ToolCallPlan plan = kernel.tools().prepare(context, call.toolName(), call.arguments(),
                    definition.tools(), truncated);
            ToolInvocation invocation;
            long durationMillis = 0L;
            if (plan.rejection().isPresent()) {
                invocation = plan.rejection().get();
                rejectedWrite = rejectedWrite || plan.rejectedByApproval();
            } else {
                if (plan.requiresPermit() && !holder.commit(List.of(
                        new ExecutionStore.PermitToolLedger(context.idempotencyKey())))) {
                    lost();
                    return new ToolRound(false, rejectedWrite);
                }
                long started = kernel.clock().nanoTime();
                invocation = kernel.tools().execute(plan);
                durationMillis = elapsedMillis(started);
            }
            Entry result = state.propose(runId, turnNo, new EntryPayload.ToolResult(call.callId(),
                    invocation.status(), invocation.content(), invocation.truncated()));
            List<ExecutionStore.Write> writes = List.of(new ExecutionStore.AppendEntry(result),
                    new ExecutionStore.FinishToolLedger(context.idempotencyKey(), durationMillis));
            if (!holder.commit(writes)) {
                lost();
                return new ToolRound(false, rejectedWrite);
            }
            state.confirm();
            signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, call.callId(),
                    call.toolName(), invocation.status()));
        }
        return new ToolRound(true, rejectedWrite);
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
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(record.status(), cause, record.usage()));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(entry), new ExecutionStore.UpdateRun(record),
                new ExecutionStore.UpdateProgress(""), new ExecutionStore.ReleaseExecutionRight()))) {
            lost();
            return;
        }
        state.confirm();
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
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease());
        if (holder.commit(List.of(new ExecutionStore.ReleaseExecutionRight()))) {
            kernel.releaseRun(runId);
            kernel.relay(sessionId);
        }
    }

    /**
     * 过闸被拒：本实例已经失去执行权，停在这里。
     */
    private void lost() {
        signals.fail(new IllegalStateException(RIGHT_LOST));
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
     * 一个工具回合的执行情况：是否全部写完、是否有写调用被确认策略拒绝。
     *
     * @param completed     全部结果写完时为 true
     * @param rejectedWrite 有写调用因需要确认被拒绝
     * @author liushuo
     * @date 2026/12/06
     */
    private record ToolRound(boolean completed, boolean rejectedWrite) {
    }
}
