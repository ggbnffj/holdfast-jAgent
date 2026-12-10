package io.github.ggbnffj.holdfast.port;

import io.github.ggbnffj.holdfast.port.ExecutionStore.AppendApproval;
import io.github.ggbnffj.holdfast.port.ExecutionStore.AppendEntry;
import io.github.ggbnffj.holdfast.port.ExecutionStore.AppendRunAttempt;
import io.github.ggbnffj.holdfast.port.ExecutionStore.CloseRunWait;
import io.github.ggbnffj.holdfast.port.ExecutionStore.DecideApproval;
import io.github.ggbnffj.holdfast.port.ExecutionStore.OpenRunWait;
import io.github.ggbnffj.holdfast.port.ExecutionStore.RunDraft;
import io.github.ggbnffj.holdfast.port.ExecutionStore.Write;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 二期新增存储能力的契约测试：任务、等待、审批、运行尝试、配额、大对象与节点条目。
 *
 * 测试接缝说明：
 * 子类只提供一个空的存储。所有业务写入仍走带持有者令牌的提交入口，外部驱动的等待与信号用端口上的专用操作。
 * 内存适配器与 JDBC 适配器跑同一套断言。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public abstract class AbstractPhase2StoreContract {

    /** 契约测试统一使用的租约时长。 */
    protected static final Duration LEASE = Duration.ofSeconds(30);

    /** 契约测试统一使用的智能体键。 */
    private static final String AGENT_KEY = "assistant";

    /** 契约测试统一使用的调用者。 */
    private static final String CALLER = "alice";

    /** 契约测试统一使用的输入。 */
    private static final String INPUT = "你好";

    /** 契约测试统一使用的配置快照哈希。 */
    private static final ConfigSnapshotHash CONFIG = new ConfigSnapshotHash("abc123");

    /** 每会话排队上限。 */
    private static final int QUEUE_LIMIT = 8;

    /** 零回合。 */
    private static final int TURN_ZERO = 0;

    /** 模型输出内联上限，1 MB。 */
    private static final int INLINE_OUTPUT_BYTES = 1024 * 1024;

    /** 一个中文字符的 UTF-8 字节数，用来构造贴近上限的输出。 */
    private static final int CHINESE_BYTES = 3;

    /**
     * 提供一个空的存储。
     *
     * @return 存储适配器
     */
    protected abstract ExecutionStore store();

    /**
     * 建一个会话。
     *
     * @return 新建的会话记录
     */
    protected final SessionRecord newSession() {
        return store().createSession(AGENT_KEY, CALLER, Instant.EPOCH);
    }

    /**
     * 给会话受理一个排队中的运行并取得执行权。
     *
     * @param sessionId 会话标识
     * @return 取得执行权后的令牌与运行
     */
    protected final HeldRun holdRun(SessionId sessionId) {
        RunDraft draft = new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH);
        RunRecord run = store().admitRun(sessionId, draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store().acquire(sessionId, run.runId(), token, LEASE)).isTrue();
        return new HeldRun(run, token);
    }

    @Test
    void shouldCreateAndCloseATaskOncePerSession() {
        SessionRecord session = newSession();
        TaskRecord task = store().createTask(session.sessionId(), AGENT_KEY, CALLER, "tenant-a", "目标", "验收",
                Instant.EPOCH);

        assertThat(store().task(task.taskId())).contains(task);
        assertThat(store().taskBySession(session.sessionId())).contains(task);
        assertThatThrownBy(() -> store().createTask(session.sessionId(), AGENT_KEY, CALLER, null, "目标", "验收",
                Instant.EPOCH)).isInstanceOf(IllegalArgumentException.class);

        assertThat(store().closeTask(task.taskId(), Instant.EPOCH.plusSeconds(10))).isTrue();
        assertThat(store().task(task.taskId()).orElseThrow().closedAt())
                .isEqualTo(Instant.EPOCH.plusSeconds(10));
        assertThat(store().closeTask(task.taskId(), Instant.EPOCH.plusSeconds(20))).isFalse();
    }

    @Test
    void shouldCarryTheScopeRefFromAdmissionToTheRunRecord() {
        SessionRecord session = newSession();
        RunDraft draft = new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH, "tenant-a");
        RunRecord run = store().admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();

        assertThat(run.scopeRef()).isEqualTo("tenant-a");
        assertThat(store().run(run.runId()).orElseThrow().scopeRef()).isEqualTo("tenant-a");
    }

    @Test
    void shouldDiscardOnlyFreshQueuedRunsWithoutEntries() {
        ExecutionStore store = store();
        SessionRecord session = newSession();
        IdempotencyKey key = IdempotencyKey.of(CALLER, "discard-1");
        RunRecord fresh = store.admitRun(session.sessionId(),
                new RunDraft(CALLER, "discard-1", CONFIG, INPUT, Instant.EPOCH), QUEUE_LIMIT).run();

        assertThat(store.discardQueued(fresh.runId())).isTrue();
        assertThat(store.run(fresh.runId())).isEmpty();
        assertThat(store.findRun(key)).isEmpty();
        assertThat(store.queuedRuns(QUEUE_LIMIT)).isEmpty();
        assertThat(store.discardQueued(fresh.runId())).isFalse();

        RunRecord withEntry = store.admitRun(session.sessionId(),
                new RunDraft(CALLER, "discard-2", CONFIG, INPUT, Instant.EPOCH), QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), withEntry.runId(), token, LEASE)).isTrue();
        Entry entry = new Entry(session.sessionId(), withEntry.runId(), 1L, TURN_ZERO,
                new EntryPayload.SessionCreated(AGENT_KEY));
        assertThat(store.commit(session.sessionId(), withEntry.runId(), token, LEASE,
                List.of(new AppendEntry(entry), new ExecutionStore.ReleaseExecutionRight()))).isTrue();

        assertThat(store.discardQueued(withEntry.runId())).isFalse();
        assertThat(store.run(withEntry.runId())).isPresent();
    }

    @Test
    void shouldOpenSignalAndCloseAWait() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        Instant deadline = Instant.EPOCH.plusSeconds(60);
        RunWaitRecord wait = new RunWaitRecord(held.run().runId(), List.of("approval"), deadline, "{\"seq\":1}",
                "APPROVAL", "OPEN", Instant.EPOCH, null);
        List<Write> open = List.of(new OpenRunWait(wait));
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE, open)).isTrue();

        assertThat(store().runWait(held.run().runId())).contains(wait);
        assertThat(store().dueRunWaits(Instant.EPOCH.plusSeconds(30), QUEUE_LIMIT)).isEmpty();
        assertThat(store().dueRunWaits(deadline, QUEUE_LIMIT)).containsExactly(wait);

        assertThat(store().deliverSignal(held.run().runId(), "approval", Instant.EPOCH.plusSeconds(10)))
                .isEqualTo(SignalDelivery.DELIVERED);
        assertThat(store().deliverSignal(held.run().runId(), "approval", Instant.EPOCH.plusSeconds(11)))
                .isEqualTo(SignalDelivery.DUPLICATE);
        RunWaitRecord signaled = store().runWait(held.run().runId()).orElseThrow();
        assertThat(signaled.status()).isEqualTo("SIGNALED");
        assertThat(signaled.signalKeys()).containsExactly("approval");
        assertThat(store().dueRunWaits(Instant.EPOCH.plusSeconds(10), QUEUE_LIMIT)).containsExactly(signaled);

        assertThat(store().closeRunWait(held.run().runId(), "CLOSED", Instant.EPOCH.plusSeconds(20))).isTrue();
        assertThat(store().closeRunWait(held.run().runId(), "CLOSED", Instant.EPOCH.plusSeconds(21))).isFalse();
        assertThat(store().dueRunWaits(Instant.EPOCH.plusSeconds(30), QUEUE_LIMIT)).isEmpty();
        assertThat(store().deliverSignal(held.run().runId(), "approval", Instant.EPOCH.plusSeconds(30)))
                .isEqualTo(SignalDelivery.CLOSED);
    }

    @Test
    void shouldRejectAnInvalidSignalKeyWhileTheWaitIsOpen() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        RunWaitRecord wait = new RunWaitRecord(held.run().runId(), List.of("approval"), null, null, "APPROVAL",
                "OPEN", Instant.EPOCH, null);
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new OpenRunWait(wait)))).isTrue();

        assertThat(store().deliverSignal(held.run().runId(), "other", Instant.EPOCH.plusSeconds(1)))
                .isEqualTo(SignalDelivery.INVALID);
        assertThat(store().runWait(held.run().runId()).orElseThrow().status()).isEqualTo("OPEN");
        assertThat(store().dueRunWaits(Instant.EPOCH.plusSeconds(1), QUEUE_LIMIT)).isEmpty();
    }

    @Test
    void shouldKeepAnEarlySignalUntilTheRunSitsDown() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        Instant deliveredAt = Instant.EPOCH.plusSeconds(5);

        assertThat(store().deliverSignal(held.run().runId(), "input", deliveredAt))
                .isEqualTo(SignalDelivery.DELIVERED);
        assertThat(store().deliverSignal(held.run().runId(), "input", deliveredAt.plusSeconds(1)))
                .isEqualTo(SignalDelivery.DUPLICATE);

        RunWaitRecord wait = new RunWaitRecord(held.run().runId(), List.of("input"), Instant.EPOCH.plusSeconds(60),
                "{}", "USER_INPUT", "OPEN", Instant.EPOCH.plusSeconds(10), null);
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new OpenRunWait(wait)))).isTrue();

        RunWaitRecord stored = store().runWait(held.run().runId()).orElseThrow();
        assertThat(stored.status()).isEqualTo("SIGNALED");
        assertThat(store().dueRunWaits(deliveredAt, QUEUE_LIMIT)).containsExactly(stored);
    }

    @Test
    void shouldReportNotFoundForAnUnknownRun() {
        assertThat(store().deliverSignal(new RunId("999999"), "input", Instant.EPOCH))
                .isEqualTo(SignalDelivery.NOT_FOUND);
    }

    @Test
    void shouldCancelAWaitingRunAndCloseItsWait() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        Instant deadline = Instant.EPOCH.plusSeconds(60);
        RunWaitRecord wait = new RunWaitRecord(held.run().runId(), List.of("input"), deadline, "{}", "USER_INPUT",
                "OPEN", Instant.EPOCH, null);
        RunRecord waiting = new RunRecord(held.run().runId(), held.run().sessionId(), RunStatus.WAITING,
                held.run().callerRef(), held.run().requestId(), held.run().configHash(), held.run().input(), null,
                held.run().turnCount(), held.run().interruptions(), held.run().usage(), held.run().createdAt(),
                null);
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new OpenRunWait(wait), new ExecutionStore.UpdateRun(waiting)))).isTrue();

        assertThat(store().cancelWaiting(held.run().runId(), Instant.EPOCH.plusSeconds(5))).as("没有取消请求")
                .isFalse();
        assertThat(store().requestCancel(held.run().runId(), Instant.EPOCH.plusSeconds(1))).isTrue();
        assertThat(store().cancelWaiting(held.run().runId(), Instant.EPOCH.plusSeconds(5))).as("还握着执行权")
                .isFalse();
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new ExecutionStore.ReleaseExecutionRight()))).isTrue();

        assertThat(store().cancelWaiting(held.run().runId(), Instant.EPOCH.plusSeconds(5))).isTrue();
        assertThat(store().run(held.run().runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(store().runWait(held.run().runId()).orElseThrow().closedAt())
                .isEqualTo(Instant.EPOCH.plusSeconds(5));
        assertThat(store().dueRunWaits(deadline.plusSeconds(1), QUEUE_LIMIT)).isEmpty();
        assertThat(store().deliverSignal(held.run().runId(), "input", Instant.EPOCH.plusSeconds(6)))
                .isEqualTo(SignalDelivery.CLOSED);
    }

    @Test
    void shouldNotLetAConsumedSignalServeTheNextWait() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        RunWaitRecord first = new RunWaitRecord(held.run().runId(), List.of("approval"), null, null, "APPROVAL",
                "OPEN", Instant.EPOCH, null);
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new OpenRunWait(first)))).isTrue();
        assertThat(store().deliverSignal(held.run().runId(), "approval", Instant.EPOCH.plusSeconds(1)))
                .isEqualTo(SignalDelivery.DELIVERED);
        assertThat(store().closeRunWait(held.run().runId(), "WOKEN", Instant.EPOCH.plusSeconds(2))).isTrue();

        RunWaitRecord second = new RunWaitRecord(held.run().runId(), List.of("approval"), null, null, "APPROVAL",
                "OPEN", Instant.EPOCH.plusSeconds(3), null);
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new OpenRunWait(second)))).isTrue();

        assertThat(store().runWait(held.run().runId()).orElseThrow().status()).isEqualTo("OPEN");
        assertThat(store().deliverSignal(held.run().runId(), "approval", Instant.EPOCH.plusSeconds(4)))
                .isEqualTo(SignalDelivery.DUPLICATE);
        assertThat(store().dueRunWaits(Instant.EPOCH.plusSeconds(4), QUEUE_LIMIT)).isEmpty();
    }

    @Test
    void shouldAppendAndDecideAnApproval() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        ApprovalRecord approval = new ApprovalRecord(held.run().runId(), "c1", "write", "{\"x\":1}", "建议",
                RiskLevel.WRITE, "PENDING", null, null, null, Instant.EPOCH.plusSeconds(60), "tenant-a",
                Instant.EPOCH);
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new AppendApproval(approval)))).isTrue();

        assertThat(store().approvals(held.run().runId())).containsExactly(approval);
        assertThat(store().pendingApprovals("tenant-a", QUEUE_LIMIT)).containsExactly(approval);
        assertThat(store().pendingApprovals("tenant-b", QUEUE_LIMIT)).isEmpty();

        Instant decidedAt = Instant.EPOCH.plusSeconds(5);
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new DecideApproval("c1", "APPROVED", "bob", "同意", decidedAt)))).isTrue();
        ApprovalRecord decided = store().approvals(held.run().runId()).get(0);
        assertThat(decided.status()).isEqualTo("APPROVED");
        assertThat(decided.approverRef()).isEqualTo("bob");
        assertThat(decided.decidedAt()).isEqualTo(decidedAt);
        assertThat(decided.decisionReason()).isEqualTo("同意");
        assertThat(store().pendingApprovals("tenant-a", QUEUE_LIMIT)).isEmpty();

        assertThatThrownBy(() -> store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new DecideApproval("c1", "REJECTED", "bob", "不同意", decidedAt))))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldRecordAnApprovalDecisionOutsideTheHoldersCommit() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        ApprovalRecord approval = new ApprovalRecord(held.run().runId(), "c1", "write", "{\"x\":1}", null,
                RiskLevel.WRITE, "PENDING", null, null, null, Instant.EPOCH.plusSeconds(60), "tenant-a",
                Instant.EPOCH);
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new AppendApproval(approval), new ExecutionStore.ReleaseExecutionRight()))).isTrue();

        Instant decidedAt = Instant.EPOCH.plusSeconds(5);
        assertThat(store().recordApprovalDecision(held.run().runId(), "c1", ApprovalStatus.APPROVED, "bob", "同意",
                decidedAt)).isTrue();
        assertThat(store().recordApprovalDecision(held.run().runId(), "c1", ApprovalStatus.REJECTED, "bob", "改主意",
                decidedAt)).as("只能流转一次").isFalse();
        assertThat(store().recordApprovalDecision(new RunId("999"), "c1", ApprovalStatus.APPROVED, "bob", "",
                decidedAt)).as("运行不存在").isFalse();

        ApprovalRecord decided = store().approvals(held.run().runId()).get(0);
        assertThat(decided.status()).isEqualTo("APPROVED");
        assertThat(decided.approverRef()).isEqualTo("bob");
        assertThat(decided.decisionReason()).isEqualTo("同意");
    }

    @Test
    void shouldQueryApprovalsByScopeStatusAndTime() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        ApprovalRecord first = new ApprovalRecord(held.run().runId(), "c1", "write", "{}", null, RiskLevel.WRITE,
                "PENDING", null, null, null, null, "tenant-a", Instant.EPOCH);
        ApprovalRecord second = new ApprovalRecord(held.run().runId(), "c2", "write", "{}", null, RiskLevel.WRITE,
                "PENDING", null, null, null, null, "tenant-a", Instant.EPOCH.plusSeconds(10));
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new AppendApproval(first), new AppendApproval(second),
                        new ExecutionStore.ReleaseExecutionRight()))).isTrue();

        assertThat(store().queryApprovals("tenant-a", null, null, null, QUEUE_LIMIT))
                .containsExactly(first, second);
        assertThat(store().queryApprovals("tenant-b", null, null, null, QUEUE_LIMIT)).isEmpty();
        assertThat(store().queryApprovals("tenant-a", ApprovalStatus.PENDING, Instant.EPOCH.plusSeconds(1), null,
                QUEUE_LIMIT)).containsExactly(second);
        assertThat(store().queryApprovals("tenant-a", ApprovalStatus.APPROVED, null, null, QUEUE_LIMIT)).isEmpty();
        assertThat(store().queryApprovals("tenant-a", null, null, Instant.EPOCH, QUEUE_LIMIT))
                .containsExactly(first);
    }

    @Test
    void shouldPageApprovalsWithTheSameCreatedAtWithoutSkippingOrRepeating() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        ApprovalRecord first = new ApprovalRecord(held.run().runId(), "c1", "write", "{}", null, RiskLevel.WRITE,
                "PENDING", null, null, null, null, "tenant-a", Instant.EPOCH);
        ApprovalRecord second = new ApprovalRecord(held.run().runId(), "c2", "write", "{}", null, RiskLevel.WRITE,
                "PENDING", null, null, null, null, "tenant-a", Instant.EPOCH);
        ApprovalRecord third = new ApprovalRecord(held.run().runId(), "c3", "write", "{}", null, RiskLevel.WRITE,
                "PENDING", null, null, null, null, "tenant-a", Instant.EPOCH);
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new AppendApproval(first), new AppendApproval(second), new AppendApproval(third),
                        new ExecutionStore.ReleaseExecutionRight()))).isTrue();

        List<ApprovalRecord> pageOne = store().queryApprovals("tenant-a", null, null, null, null, null, null, 1);
        List<ApprovalRecord> pageTwo = store().queryApprovals("tenant-a", null, null, null,
                pageOne.get(0).createdAt(), pageOne.get(0).runId(), pageOne.get(0).callId(), 1);
        List<ApprovalRecord> pageThree = store().queryApprovals("tenant-a", null, null, null,
                pageTwo.get(0).createdAt(), pageTwo.get(0).runId(), pageTwo.get(0).callId(), 1);
        List<ApprovalRecord> pageFour = store().queryApprovals("tenant-a", null, null, null,
                pageThree.get(0).createdAt(), pageThree.get(0).runId(), pageThree.get(0).callId(), 1);

        assertThat(List.of(pageOne.get(0), pageTwo.get(0), pageThree.get(0)))
                .extracting(ApprovalRecord::callId).containsExactly("c1", "c2", "c3");
        assertThat(pageFour).isEmpty();
    }

    @Test
    void shouldPagePendingReconciliationsWithTheSameCreatedAtWithoutSkippingOrRepeating() {
        SessionRecord session = newSession();
        RunRecord first = failedForReconciliation(session.sessionId());
        RunRecord second = failedForReconciliation(session.sessionId());

        List<RunRecord> pageOne = store().pendingReconciliations("tenant-a", null, null, null, null, 1);
        List<RunRecord> pageTwo = store().pendingReconciliations("tenant-a", null, null,
                pageOne.get(0).createdAt(), pageOne.get(0).runId(), 1);
        List<RunRecord> pageThree = store().pendingReconciliations("tenant-a", null, null,
                pageTwo.get(0).createdAt(), pageTwo.get(0).runId(), 1);

        assertThat(List.of(pageOne.get(0), pageTwo.get(0))).extracting(RunRecord::runId)
                .containsExactly(first.runId(), second.runId());
        assertThat(pageThree).isEmpty();
    }

    /**
     * 在给定会话里建一个以 RECONCILIATION_REQUIRED 结束、受理时间为 EPOCH 的运行。
     *
     * @param sessionId 会话标识
     * @return 已失败的运行
     */
    private RunRecord failedForReconciliation(SessionId sessionId) {
        RunRecord admitted = store().admitRun(sessionId,
                new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH, "tenant-a"), QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store().acquire(sessionId, admitted.runId(), token, LEASE)).isTrue();
        RunRecord failed = new RunRecord(admitted.runId(), sessionId, RunStatus.FAILED, admitted.callerRef(),
                admitted.requestId(), admitted.configHash(), admitted.input(), FinishCause.RECONCILIATION_REQUIRED,
                TURN_ZERO, TURN_ZERO, Usage.NONE, Instant.EPOCH, Instant.EPOCH.plusSeconds(5), "tenant-a");
        assertThat(store().commit(sessionId, admitted.runId(), token, LEASE,
                List.of(new ExecutionStore.UpdateRun(failed),
                        new ExecutionStore.ReleaseExecutionRight()))).isTrue();
        return failed;
    }

    @Test
    void shouldAppendAndDeleteRunAttempts() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        RunAttemptRecord first = new RunAttemptRecord(held.run().runId(), 1, "model-a", null, new Usage(10, 5),
                CONFIG.value(), null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "entry:3", "第一段输出", false);
        RunAttemptRecord second = new RunAttemptRecord(held.run().runId(), 2, "model-a", "TIMED_OUT", new Usage(1, 0),
                CONFIG.value(), "skill-hash", Instant.EPOCH.plusSeconds(2), null, null, "第二段输出", true);
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new AppendRunAttempt(first), new AppendRunAttempt(second)))).isTrue();

        assertThat(store().runAttempts(held.run().runId())).containsExactly(first, second);
        assertThatThrownBy(() -> store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new AppendRunAttempt(first)))).isInstanceOf(RuntimeException.class);

        assertThat(store().deleteRunAttemptsBefore(Instant.EPOCH.plusSeconds(2))).isEqualTo(1);
        assertThat(store().runAttempts(held.run().runId())).containsExactly(second);
    }

    @Test
    void shouldRoundTripAnAttemptOutputAtTheInlineLimit() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        String output = "长".repeat(INLINE_OUTPUT_BYTES / CHINESE_BYTES);
        RunAttemptRecord attempt = new RunAttemptRecord(held.run().runId(), 1, "model-a", null, Usage.NONE,
                CONFIG.value(), null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "entry:3", output, true);

        store().appendRunAttempt(attempt);

        assertThat(store().runAttempts(held.run().runId())).containsExactly(attempt);
    }

    @Test
    void shouldDeleteRunAttemptsInBoundedBatches() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        for (int attemptNo = 1; attemptNo <= 5; attemptNo++) {
            store().appendRunAttempt(new RunAttemptRecord(held.run().runId(), attemptNo, "model-a", null,
                    Usage.NONE, CONFIG.value(), null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), null, "", false));
        }

        assertThat(store().deleteRunAttemptsBefore(Instant.EPOCH.plusSeconds(2), 2)).isEqualTo(2);
        assertThat(store().runAttempts(held.run().runId())).hasSize(3);
        assertThat(store().deleteRunAttemptsBefore(Instant.EPOCH.plusSeconds(2), 2)).isEqualTo(2);
        assertThat(store().runAttempts(held.run().runId())).hasSize(1);
        assertThatThrownBy(() -> store().deleteRunAttemptsBefore(Instant.EPOCH, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldAccumulateQuotaUsageAtomically() {
        Instant period = Instant.EPOCH;
        QuotaUsage first = store().addQuotaUsage("tenant-a", CALLER, period, 1, 100L, Instant.EPOCH);
        QuotaUsage second = store().addQuotaUsage("tenant-a", CALLER, period, 2, 50L,
                Instant.EPOCH.plusSeconds(1));

        assertThat(first.runs()).isEqualTo(1);
        assertThat(second.runs()).isEqualTo(3);
        assertThat(second.tokens()).isEqualTo(150L);
        assertThat(store().quotaUsage("tenant-a", period)).contains(second);
        assertThat(store().quotaUsage("tenant-a", period.plusSeconds(86400))).isEmpty();
    }

    @Test
    void shouldSaveAndDeleteABlobOnlyOnce() {
        BlobRecord blob = new BlobRecord("a".repeat(64), "text/plain", 5L, "hello", null, Instant.EPOCH);

        assertThat(store().saveBlob(blob)).isTrue();
        assertThat(store().saveBlob(blob)).isFalse();
        assertThat(store().blob(blob.sha256())).contains(blob);
        assertThat(store().deleteBlob(blob.sha256())).isTrue();
        assertThat(store().blob(blob.sha256())).isEmpty();
    }

    @Test
    void shouldReadEntriesByNode() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        Entry plain = new Entry(session.sessionId(), held.run().runId(), 1L, TURN_ZERO,
                new EntryPayload.UserMessage(INPUT));
        Entry node = new Entry(session.sessionId(), held.run().runId(), 2L, TURN_ZERO, "stage-1",
                new EntryPayload.UserMessage(INPUT));
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new AppendEntry(plain), new AppendEntry(node)))).isTrue();

        assertThat(store().entriesByNode(held.run().runId(), "stage-1")).containsExactly(node);
        assertThat(store().entriesByNode(held.run().runId(), "stage-2")).isEmpty();
    }

    @Test
    void shouldCarryTheResumeCursorToTheSuccessorRun() {
        SessionRecord session = newSession();
        HeldRun original = holdRun(session.sessionId());
        RunDraft successorDraft = new RunDraft(CALLER, "reconcile:1:c1", CONFIG, INPUT, Instant.EPOCH, "tenant-a",
                original.run().runId(), 6L);
        RunRecord successor = store().admitRun(session.sessionId(), successorDraft, QUEUE_LIMIT).run();

        assertThat(successor.resumeFromRunId()).isEqualTo(original.run().runId());
        assertThat(successor.resumeSeq()).isEqualTo(6L);
        assertThat(store().successorOf(original.run().runId())).contains(successor);
        assertThat(store().successorOf(successor.runId())).isEmpty();
    }

    @Test
    void shouldRecordAReconciliationDecisionOnceAndQueryByScope() {
        SessionRecord session = newSession();
        RunDraft draft = new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH, "tenant-a");
        RunRecord admitted = store().admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store().acquire(session.sessionId(), admitted.runId(), token, LEASE)).isTrue();
        RunRecord failed = new RunRecord(admitted.runId(), session.sessionId(), RunStatus.FAILED,
                admitted.callerRef(), admitted.requestId(), admitted.configHash(), admitted.input(),
                FinishCause.RECONCILIATION_REQUIRED, TURN_ZERO, TURN_ZERO, Usage.NONE, Instant.EPOCH,
                Instant.EPOCH.plusSeconds(5), "tenant-a");
        assertThat(store().commit(session.sessionId(), admitted.runId(), token, LEASE,
                List.of(new ExecutionStore.UpdateRun(failed),
                        new ExecutionStore.ReleaseExecutionRight()))).isTrue();

        assertThat(store().pendingReconciliations("tenant-a", null, null, QUEUE_LIMIT))
                .extracting(RunRecord::runId).containsExactly(admitted.runId());
        assertThat(store().pendingReconciliations("tenant-b", null, null, QUEUE_LIMIT)).isEmpty();

        ReconciliationRecord record = new ReconciliationRecord(admitted.runId(), "c1", "write", "{}",
                admitted.runId().value() + ":c1", ReconciliationDecision.SUCCEEDED, CALLER, "已生效", "tenant-a",
                Instant.EPOCH.plusSeconds(10));
        assertThat(store().recordReconciliationDecision(record)).isTrue();
        assertThat(store().recordReconciliationDecision(record)).isFalse();
        assertThat(store().reconciliation(admitted.runId(), "c1")).contains(record);
        assertThat(store().reconciliations(admitted.runId())).containsExactly(record);
        assertThat(store().pendingReconciliations("tenant-a", null, null, QUEUE_LIMIT)).isEmpty();
        assertThat(store().queryReconciliations("tenant-a", ReconciliationDecision.SUCCEEDED, null, null,
                QUEUE_LIMIT)).containsExactly(record);
        assertThat(store().queryReconciliations("tenant-a", ReconciliationDecision.FAILED, null, null,
                QUEUE_LIMIT)).isEmpty();
        assertThat(store().queryReconciliations("tenant-b", null, null, null, QUEUE_LIMIT)).isEmpty();
    }

    @Test
    void shouldListRunsBySessionNewestFirst() {
        SessionRecord session = newSession();
        SessionRecord other = newSession();
        RunRecord first = store().admitRun(session.sessionId(),
                new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH), QUEUE_LIMIT).run();
        RunRecord second = store().admitRun(session.sessionId(),
                new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH.plusSeconds(1)), QUEUE_LIMIT).run();
        store().admitRun(other.sessionId(), new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH), QUEUE_LIMIT);

        assertThat(store().runsBySession(session.sessionId(), QUEUE_LIMIT)).extracting(RunRecord::runId)
                .containsExactly(second.runId(), first.runId());
        assertThat(store().runsBySession(session.sessionId(), 1)).containsExactly(second);
        assertThatThrownBy(() -> store().runsBySession(session.sessionId(), 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldListTasksByScopeInCreationOrder() {
        SessionRecord firstSession = newSession();
        SessionRecord secondSession = newSession();
        SessionRecord otherSession = newSession();
        TaskRecord first = store().createTask(firstSession.sessionId(), AGENT_KEY, CALLER, "tenant-a", "目标一", "验收",
                Instant.EPOCH);
        TaskRecord second = store().createTask(secondSession.sessionId(), AGENT_KEY, CALLER, "tenant-a", "目标二", "验收",
                Instant.EPOCH.plusSeconds(1));
        TaskRecord other = store().createTask(otherSession.sessionId(), AGENT_KEY, CALLER, "tenant-b", "目标三", "验收",
                Instant.EPOCH);

        assertThat(store().tasks("tenant-a", QUEUE_LIMIT)).containsExactly(first, second);
        assertThat(store().tasks("tenant-a", 1)).containsExactly(first);
        assertThat(store().tasks("tenant-b", QUEUE_LIMIT)).containsExactly(other);
        assertThatThrownBy(() -> store().tasks(" ", QUEUE_LIMIT)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldRoundTripNodeEntriesWithTheirNodeId() {
        SessionRecord session = newSession();
        HeldRun held = holdRun(session.sessionId());
        Entry started = new Entry(session.sessionId(), held.run().runId(), 1L, TURN_ZERO, "fetch",
                new EntryPayload.NodeStarted("fetch", Map.of("$goal", "range"), Instant.EPOCH));
        Entry finished = new Entry(session.sessionId(), held.run().runId(), 2L, TURN_ZERO, "fetch",
                new EntryPayload.NodeFinished("fetch", ToolStatus.SUCCEEDED, "docs", "entry:1", "正文",
                        new Usage(1, 2), "", Instant.EPOCH.plusSeconds(1)));
        assertThat(store().commit(session.sessionId(), held.run().runId(), held.token(), LEASE,
                List.of(new AppendEntry(started), new AppendEntry(finished)))).isTrue();

        List<Entry> entries = store().entries(session.sessionId(), 0L);
        assertThat(entries).hasSize(2);
        assertThat(entries.get(0).nodeId()).isEqualTo("fetch");
        assertThat(entries.get(0).payload()).isEqualTo(started.payload());
        assertThat(entries.get(1).nodeId()).isEqualTo("fetch");
        assertThat(entries.get(1).payload()).isEqualTo(finished.payload());
        assertThat(store().entriesByNode(held.run().runId(), "fetch")).hasSize(2);
    }

    /**
     * 一个取得执行权的运行。
     *
     * @param run   运行记录
     * @param token 持有者令牌
     */
    protected record HeldRun(RunRecord run, HolderToken token) {
    }
}
