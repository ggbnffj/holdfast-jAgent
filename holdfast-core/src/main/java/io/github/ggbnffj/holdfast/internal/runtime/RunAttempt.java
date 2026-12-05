package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.internal.governance.Holder;
import io.github.ggbnffj.holdfast.internal.orchestration.TurnResult;
import io.github.ggbnffj.holdfast.internal.state.Run;
import io.github.ggbnffj.holdfast.internal.state.SessionState;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * 一次运行尝试：取得执行权，以持有者的身份把一问一答从头走到尾。
 *
 * 职责说明：
 * 获权是一次带条件的更新，拿到令牌后先复核运行仍在排队中。随后一问一答是三次过闸提交：
 * 第一次写会话创建、运行开始与用户条目，并把运行流转到运行中；第二次写助手条目并累计回合；
 * 第三次写结束条目、把运行流转到终态并让出执行权。每次提交成功之后才发布对应的事件、确认内存视图。
 * 让出执行权、归还并发许可之后由内核接力，去找这个会话下一个排队中的运行。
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

    /** 一问一答只有第一个回合。 */
    private static final int FIRST_TURN = 1;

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

        ProgressPersistence progress = new ProgressPersistence(kernel.progressPersistInterval(),
                ProgressPersistence.progressOnly(holder), kernel.clock()::nanoTime);
        RunStreamObserver observer = new RunStreamObserver(signals, sessionId, runId, progress);
        TurnResult turn = kernel.strategy(definition.mode())
                .run(definition, state.entries(), kernel.model(definition.modelChannel()), observer);
        progress.stop();
        if (turn instanceof TurnResult.Replied replied) {
            reply(run, state, holder, replied);
        } else {
            TurnResult.Failed failed = (TurnResult.Failed) turn;
            LOGGER.warn("{}：类别 {}，{}", MODEL_FAILED, failed.category(), failed.detail());
            settle(run, state, holder, FinishCause.CALL_FAILED, "");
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
     * 回合有回复：写助手条目并累计回合，然后以目标完成收尾。
     *
     * @param run     运行中的运行
     * @param state   会话状态
     * @param holder  持有者
     * @param replied 这个回合的回复
     */
    private void reply(Run run, SessionState state, Holder holder, TurnResult.Replied replied) {
        Run counted = run.recordTurn(replied.usage());
        Entry assistant = state.propose(runId, FIRST_TURN,
                new EntryPayload.AssistantMessage(replied.text(), replied.usage()));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(assistant),
                new ExecutionStore.UpdateRun(counted.record()), new ExecutionStore.UpdateProgress("")))) {
            lost();
            return;
        }
        state.confirm();
        signals.publish(new AgentEvent.MessageCompleted(sessionId, assistant.seq(), runId, replied.text()));
        settle(counted, state, holder, FinishCause.GOAL_REACHED, replied.text());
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
}
