package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.internal.governance.Holder;
import io.github.ggbnffj.holdfast.internal.governance.ToolCatalog;
import io.github.ggbnffj.holdfast.internal.governance.ToolExecution;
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
import io.github.ggbnffj.holdfast.port.RunInputRecord;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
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

    /** 被取消的调用补写的结果正文。 */
    private static final String CANCELLED_RESULT = "运行已取消，本次调用没有返回结果";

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
            run(current, token);
        } catch (RuntimeException exception) {
            LOGGER.error(ATTEMPT_CRASHED, exception);
            signals.fail(exception);
        }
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
     */
    private void run(RunRecord queued, HolderToken token) {
        Run run = Run.acquire(queued);
        SessionState state = SessionState.load(sessionId, kernel.store().entries(sessionId, FIRST_SEQ));
        ModelInputAssembler assembler = new ModelInputAssembler();
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(),
                reason -> cancellation.cancel(reason, kernel.clock().now()));
        AgentDefinition definition = kernel.definition(queued.configHash());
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

        int turnNo = FIRST_TURN;
        boolean rejectedWrite = false;
        while (true) {
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return;
            }
            ProgressPersistence progress = new ProgressPersistence(kernel.progressPersistInterval(),
                    ProgressPersistence.progressOnly(holder), kernel.clock()::nanoTime);
            RunStreamObserver observer = new RunStreamObserver(signals, sessionId, runId, progress, cancellation);
            TurnResult turn = kernel.strategy(definition.mode())
                    .run(definition, sessionId, state.entries(), kernel.model(definition.modelChannel()), observer,
                            kernel.toolSpecs(definition), assembler);
            progress.stop();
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
                LOGGER.warn("{}：类别 {}，{}", MODEL_FAILED, failed.category(), failed.detail());
                settle(run, state, holder, FinishCause.CALL_FAILED, "");
                return;
            }
            if (replied.toolCalls().isEmpty()) {
                if (reply(run, state, holder, turnNo, replied, rejectedWrite, budget)) {
                    turnNo++;
                    continue;
                }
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
            boolean repeatedCall = budget.recordToolTurn(toolTurn.calls(), round.anySucceeded());
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return;
            }
            if (consumeInbox(state, holder, turnNo + 1) == InboxResult.LOST) {
                return;
            }
            // 排队的跟进由释放执行权后的接力与巡检推进；压缩是 ticket 14 的空位；持有者校验由每次提交完成。
            if (budget.noProgress(repeatedCall)) {
                kernel.telemetry().noProgress(runId, budget.idleTurns(), repeatedCall);
                settle(run, state, holder, FinishCause.NO_PROGRESS, lastAssistantText);
                return;
            }
            RunBudget.Breach breach = budget.gate(run.record().turnCount(), run.record().usage(),
                    kernel.clock().now());
            if (breach != null) {
                reportBudget(breach);
                settle(run, state, holder, FinishCause.BUDGET_EXHAUSTED, lastAssistantText);
                return;
            }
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
     * 回合有最终回复：写助手条目并累计回合。收件箱里有插话时，把这些插话落成条目并在同一次提交里取走，
     * 然后继续下一回合；没有插话才收尾。
     *
     * 如果上一个工具回合里有写调用被确认策略拒绝，说明这次运行是被拒绝终止的，
     * 结束原因记 REJECTED；否则按目标完成收尾。回合结束时先看预算：任一闸超出就以预算耗尽收尾，
     * 有插话还要看是否还剩得下下一回合。
     *
     * @param run           运行中的运行
     * @param state         会话状态
     * @param holder        持有者
     * @param turnNo        这个回合的序号
     * @param replied       这个回合的回复
     * @param rejectedWrite 上一个工具回合是否有写调用被拒绝
     * @param budget        这次运行的预算记账
     * @return 收件箱里有插话、预算允许并需要继续下一回合时为 true；已经收尾时为 false
     */
    private boolean reply(Run run, SessionState state, Holder holder, int turnNo, TurnResult.Replied replied,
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
            return false;
        }
        state.confirm();
        lastAssistantText = replied.text();
        signals.publish(new AgentEvent.MessageCompleted(sessionId, assistant.seq(), runId, replied.text()));
        RunBudget.Breach overrun = budget.overrun(counted.record().turnCount(), counted.record().usage(),
                kernel.clock().now());
        if (overrun != null) {
            reportBudget(overrun);
            settle(counted, state, holder, FinishCause.BUDGET_EXHAUSTED, replied.text());
            return false;
        }
        if (!inputs.isEmpty()) {
            RunBudget.Breach gate = budget.gate(counted.record().turnCount(), counted.record().usage(),
                    kernel.clock().now());
            if (gate != null) {
                reportBudget(gate);
                settle(counted, state, holder, FinishCause.BUDGET_EXHAUSTED, replied.text());
                return false;
            }
            return true;
        }
        settle(counted, state, holder,
                rejectedWrite ? FinishCause.REJECTED : FinishCause.GOAL_REACHED, replied.text());
        return false;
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
                if (cancelled()) {
                    settleCancelled(toolTurn.run(), state, holder, turnNo, calls, index, null, 0L);
                    return new ToolRound(false, rejectedWrite, succeeded);
                }
                long started = kernel.clock().nanoTime();
                ToolExecution execution = kernel.tools().execute(plan, cancellation);
                durationMillis = elapsedMillis(started);
                if (execution.cancelled()) {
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
        if (!outputStopped) {
            outputStopped = true;
            kernel.telemetry().outputStopped(runId, kernel.clock().now());
        }
        Run finishing = run.record().status() == RunStatus.FINISHING ? run : run.beginFinishing();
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
        }
        RunOutcome outcome = cancelledOutcome(record);
        signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
        signals.complete(outcome);
        kernel.telemetry().cleanupCompleted(runId, kernel.clock().now(), leftover ? 1 : 0);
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
}
