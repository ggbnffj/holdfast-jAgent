package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ReconciliationRecord;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 对账域服务的规则测试：查询过滤、三种裁决、幂等与冲突、未授权、崩溃恢复与后继运行游标。
 *
 * 测试接缝说明：
 * 用内存存储与虚拟时钟。原运行以待对账结束、台账停在一个派发中的不可重放写调用上；裁决走管理类写入，
 * 模拟原运行已经失败、没有持有者的时刻。断言原运行与条目不变、裁决只写专用行、后继运行记录恢复游标。
 *
 * @author liushuo
 * @date 2026/12/08
 */
class ReconciliationServiceTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String OTHER = "mallory";
    private static final String INPUT = "执行写操作";
    private static final String TOOL = "transferManual";
    private static final String ARGUMENTS = "{\"amount\":\"100\"}";
    private static final String CALL_ID = "call-1";
    private static final String SCOPE = "tenant-a";
    private static final String REASON = "外部系统已确认生效";
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final ConfigSnapshotHash CONFIG = new ConfigSnapshotHash("abc123");
    private static final int QUEUE_LIMIT = 8;
    private static final int OUTSIDE_TURNS = 0;
    private static final int FIRST_TURN = 1;

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    @Test
    void shouldListPendingRunsByScopeAndTimeAndExposeTheUnknownWriteCall() {
        Seed mine = seed(SCOPE, CALL_ID);
        seed("tenant-b", CALL_ID);
        ReconciliationService service = service();

        List<ReconciliationService.Detail> pending = service.pending(SCOPE, null, null, 8);

        assertThat(pending).hasSize(1);
        ReconciliationService.Detail detail = pending.get(0);
        assertThat(detail.run().runId()).isEqualTo(mine.runId());
        assertThat(detail.run().finishCause()).isEqualTo(FinishCause.RECONCILIATION_REQUIRED);
        assertThat(detail.decision()).isNull();
        assertThat(detail.unknownCalls()).singleElement().satisfies(call -> {
            assertThat(call.callId()).isEqualTo(CALL_ID);
            assertThat(call.toolName()).isEqualTo(TOOL);
            assertThat(call.idempotencyKey()).isEqualTo(mine.runId().value() + ":" + CALL_ID);
            assertThat(call.parametersSummary()).contains("amount");
            assertThat(call.entrySeq()).isPositive();
            assertThat(call.turnNo()).isEqualTo(FIRST_TURN);
        });
        assertThat(service.pending(SCOPE, clock.now().plusSeconds(1L), null, 8)).isEmpty();
        assertThat(service.pending(SCOPE, null, clock.now().minusSeconds(1L), 8)).isEmpty();
        assertThat(service.pending("tenant-b", null, null, 8)).hasSize(1);
    }

    @Test
    void shouldPersistDecisionsAndAdmitOneSuccessorWithTheResumeCursor() {
        Seed seed = seed(SCOPE, CALL_ID);
        List<RunId> scheduled = new CopyOnWriteArrayList<>();
        ReconciliationService service = service(scheduled);
        List<Entry> before = store.entries(seed.sessionId(), 0L);
        long lastSeq = before.stream().mapToLong(Entry::seq).max().orElse(0L);

        ReconciliationService.DecisionResult result = service.decide(seed.runId(), CALL_ID, CALLER,
                ReconciliationDecision.SUCCEEDED, REASON);

        assertThat(result.applied()).isTrue();
        assertThat(result.successorRunId()).isNotNull();
        RunRecord successor = store.run(result.successorRunId()).orElseThrow();
        assertThat(successor.sessionId()).isEqualTo(seed.sessionId());
        assertThat(successor.resumeFromRunId()).isEqualTo(seed.runId());
        assertThat(successor.resumeSeq()).isEqualTo(lastSeq);
        assertThat(scheduled).containsExactly(successor.runId());
        assertThat(store.reconciliations(seed.runId())).singleElement().satisfies(record -> {
            assertThat(record.decision()).isEqualTo(ReconciliationDecision.SUCCEEDED);
            assertThat(record.decidedBy()).isEqualTo(CALLER);
            assertThat(record.reason()).isEqualTo(REASON);
            assertThat(record.scopeRef()).isEqualTo(SCOPE);
        });
        assertThat(store.successorOf(seed.runId())).contains(successor);
        assertThat(service.pending(SCOPE, null, null, 8)).isEmpty();
        assertThat(service.query(SCOPE, ReconciliationDecision.SUCCEEDED, null, null, 8)).hasSize(1);
        assertThat(service.query(SCOPE, ReconciliationDecision.FAILED, null, null, 8)).isEmpty();

        RunRecord original = store.run(seed.runId()).orElseThrow();
        assertThat(original.status()).isEqualTo(RunStatus.FAILED);
        assertThat(original.finishCause()).isEqualTo(FinishCause.RECONCILIATION_REQUIRED);
        assertThat(store.entries(seed.sessionId(), 0L)).isEqualTo(before);
        assertThat(store.toolCalls(seed.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.DISPATCHING));
        assertThat(store.entries(seed.sessionId(), 0L)).filteredOn(entry ->
                entry.type() == io.github.ggbnffj.holdfast.port.EntryType.RECONCILIATION_DECIDED).isEmpty();
    }

    @Test
    void repeatedDecisionShouldBeIdempotentAndConflictShouldBeRejected() {
        Seed seed = seed(SCOPE, CALL_ID);
        List<RunId> scheduled = new CopyOnWriteArrayList<>();
        ReconciliationService service = service(scheduled);
        ReconciliationService.DecisionResult first = service.decide(seed.runId(), CALL_ID, CALLER,
                ReconciliationDecision.SUCCEEDED, REASON);

        ReconciliationService.DecisionResult duplicate = service.decide(seed.runId(), CALL_ID, CALLER,
                ReconciliationDecision.SUCCEEDED, "再次确认");
        ReconciliationService.DecisionResult conflict = service.decide(seed.runId(), CALL_ID, CALLER,
                ReconciliationDecision.RETRY, "改主意");

        assertThat(duplicate.outcome()).isEqualTo(ReconciliationService.DecisionResult.Outcome.DUPLICATE);
        assertThat(duplicate.successorRunId()).isEqualTo(first.successorRunId());
        assertThat(conflict.outcome()).isEqualTo(ReconciliationService.DecisionResult.Outcome.CONFLICT);
        assertThat(store.reconciliations(seed.runId())).hasSize(1);
        assertThat(store.reconciliations(seed.runId()).get(0).decision())
                .isEqualTo(ReconciliationDecision.SUCCEEDED);
        assertThat(store.successorOf(seed.runId())).isPresent();
        assertThat(scheduled).containsOnly(first.successorRunId());
    }

    @Test
    void unauthorizedDeciderShouldBeRejectedWithoutWritingAnything() {
        Seed seed = seed(SCOPE, CALL_ID);
        ReconciliationService service = service();

        ReconciliationService.DecisionResult result = service.decide(seed.runId(), CALL_ID, OTHER,
                ReconciliationDecision.SUCCEEDED, REASON);

        assertThat(result.outcome()).isEqualTo(ReconciliationService.DecisionResult.Outcome.UNAUTHORIZED);
        assertThat(store.reconciliations(seed.runId())).isEmpty();
        assertThat(store.successorOf(seed.runId())).isEmpty();
    }

    @Test
    void anUnauthorizedRepeatDecisionShouldNotRewriteTheExistingOne() {
        Seed seed = seed(SCOPE, CALL_ID);
        ReconciliationService service = service();
        service.decide(seed.runId(), CALL_ID, CALLER, ReconciliationDecision.SUCCEEDED, REASON);

        ReconciliationService.DecisionResult result = service.decide(seed.runId(), CALL_ID, OTHER,
                ReconciliationDecision.FAILED, "改判");

        assertThat(result.outcome()).isEqualTo(ReconciliationService.DecisionResult.Outcome.UNAUTHORIZED);
        assertThat(store.reconciliations(seed.runId())).singleElement().satisfies(record ->
                assertThat(record.decision()).isEqualTo(ReconciliationDecision.SUCCEEDED));
    }

    @Test
    void concurrentDecisionsShouldPersistOnceAndAdmitOneSuccessor() throws Exception {
        Seed seed = seed(SCOPE, CALL_ID);
        List<RunId> scheduled = new CopyOnWriteArrayList<>();
        ReconciliationService service = service(scheduled);
        CountDownLatch start = new CountDownLatch(1);
        AtomicReference<ReconciliationService.DecisionResult> first = new AtomicReference<>();
        AtomicReference<ReconciliationService.DecisionResult> second = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread one = new Thread(() -> decide(service, seed, start, first, failure));
        Thread two = new Thread(() -> decide(service, seed, start, second, failure));
        one.start();
        two.start();
        start.countDown();
        one.join(TimeUnit.SECONDS.toMillis(10L));
        two.join(TimeUnit.SECONDS.toMillis(10L));

        assertThat(failure.get()).isNull();
        assertThat(List.of(first.get().outcome(), second.get().outcome())).containsExactlyInAnyOrder(
                ReconciliationService.DecisionResult.Outcome.DECIDED,
                ReconciliationService.DecisionResult.Outcome.DUPLICATE);
        assertThat(store.reconciliations(seed.runId())).hasSize(1);
        RunRecord successor = store.successorOf(seed.runId()).orElseThrow();
        assertThat(first.get().successorRunId()).isEqualTo(successor.runId());
        assertThat(second.get().successorRunId()).isEqualTo(successor.runId());
        assertThat(scheduled).containsOnly(successor.runId());
    }

    /**
     * 并发裁决的一侧：等发令枪响后提交同一结论，把结果或异常放回引用。
     *
     * @param service  对账服务
     * @param seed     造好的运行
     * @param start    发令枪
     * @param result   结果引用
     * @param failure  异常引用
     */
    private static void decide(ReconciliationService service, Seed seed, CountDownLatch start,
            AtomicReference<ReconciliationService.DecisionResult> result, AtomicReference<Throwable> failure) {
        try {
            start.await();
            result.set(service.decide(seed.runId(), CALL_ID, CALLER, ReconciliationDecision.SUCCEEDED, REASON));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            failure.compareAndSet(null, exception);
        } catch (RuntimeException exception) {
            failure.compareAndSet(null, exception);
        }
    }

    @Test
    void managementQueriesShouldRequireAScope() {
        ReconciliationService service = service();

        assertThatThrownBy(() -> service.pending(null, null, null, 8))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service.query("  ", null, null, null, 8))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldRecoverADecisionPersistedBeforeTheSuccessorRan() {
        Seed seed = seed(SCOPE, CALL_ID);
        RunRecord run = store.run(seed.runId()).orElseThrow();
        ReconciliationRecord persisted = new ReconciliationRecord(run.runId(), CALL_ID, TOOL, ARGUMENTS,
                run.runId().value() + ":" + CALL_ID, ReconciliationDecision.FAILED, CALLER, REASON, SCOPE,
                clock.now());
        assertThat(store.recordReconciliationDecision(persisted)).isTrue();
        assertThat(store.successorOf(seed.runId())).isEmpty();
        List<RunId> scheduled = new CopyOnWriteArrayList<>();
        ReconciliationService service = service(scheduled);

        ReconciliationService.DecisionResult result = service.decide(seed.runId(), CALL_ID, CALLER,
                ReconciliationDecision.FAILED, REASON);

        assertThat(result.outcome()).isEqualTo(ReconciliationService.DecisionResult.Outcome.DUPLICATE);
        assertThat(result.successorRunId()).isNotNull();
        assertThat(store.successorOf(seed.runId())).isPresent();
        assertThat(scheduled).containsExactly(result.successorRunId());
        assertThat(store.reconciliations(seed.runId())).hasSize(1);
    }

    @Test
    void aRunThatDidNotEndForReconciliationShouldNotBeDecidable() {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        RunRecord run = store.admitRun(session.sessionId(), new ExecutionStore.RunDraft(CALLER, null, CONFIG, INPUT,
                clock.now(), SCOPE), QUEUE_LIMIT).run();
        ReconciliationService service = service();

        assertThat(service.decide(run.runId(), CALL_ID, CALLER, ReconciliationDecision.SUCCEEDED, REASON).outcome())
                .isEqualTo(ReconciliationService.DecisionResult.Outcome.NOT_RECONCILABLE);
        assertThat(service.decide(new RunId("999999"), CALL_ID, CALLER, ReconciliationDecision.SUCCEEDED, REASON)
                .outcome()).isEqualTo(ReconciliationService.DecisionResult.Outcome.NOT_FOUND);
    }

    private ReconciliationService service() {
        return service(new CopyOnWriteArrayList<>());
    }

    private ReconciliationService service(List<RunId> scheduled) {
        return new ReconciliationService(store, new DefaultApprovalPolicy(store), clock, scheduled::add);
    }

    /**
     * 造一份以「待对账」结束的运行：写开场条目、一个不可重放写调用与台账，把台账放行，再写结束条目与终态。
     *
     * @param scopeRef 作用域引用
     * @param callId   调用标识
     * @return 造好的运行
     */
    private Seed seed(String scopeRef, String callId) {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, CONFIG, INPUT, clock.now(),
                scopeRef);
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING,
                queued.callerRef(), queued.requestId(), queued.configHash(), queued.input(), null, FIRST_TURN, 0,
                Usage.NONE, queued.createdAt(), null, scopeRef);
        List<ExecutionStore.Write> opening = new ArrayList<>();
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, OUTSIDE_TURNS,
                new EntryPayload.SessionCreated(AGENT_KEY))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, OUTSIDE_TURNS,
                new EntryPayload.RunStarted(CONFIG))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, FIRST_TURN,
                new EntryPayload.UserMessage(INPUT, false))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 4L, FIRST_TURN,
                new EntryPayload.AssistantMessage("", Usage.NONE))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 5L, FIRST_TURN,
                new EntryPayload.ToolCallRequest(callId, TOOL, ARGUMENTS, RiskLevel.WRITE))));
        opening.add(new ExecutionStore.AppendToolLedger(new ToolLedgerRecord(queued.runId(), callId, TOOL,
                RiskLevel.WRITE, false, ToolLedgerStatus.PENDING, new ToolIdempotencyKey(queued.runId(), callId),
                0L)));
        opening.add(new ExecutionStore.UpdateRun(running));
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, opening)).isTrue();
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE,
                List.of(new ExecutionStore.PermitToolLedger(new ToolIdempotencyKey(queued.runId(), callId)))))
                .isTrue();
        RunRecord failed = new RunRecord(queued.runId(), session.sessionId(), RunStatus.FAILED,
                queued.callerRef(), queued.requestId(), queued.configHash(), queued.input(),
                FinishCause.RECONCILIATION_REQUIRED, FIRST_TURN, 0, Usage.NONE, queued.createdAt(), clock.now(),
                scopeRef);
        List<ExecutionStore.Write> failing = new ArrayList<>();
        failing.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 6L, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(RunStatus.FAILED, FinishCause.RECONCILIATION_REQUIRED, Usage.NONE))));
        failing.add(new ExecutionStore.UpdateRun(failed));
        failing.add(new ExecutionStore.ReleaseExecutionRight());
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, failing)).isTrue();
        return new Seed(session.sessionId(), queued.runId());
    }

    /**
     * 造好的运行。
     *
     * @param sessionId 会话标识
     * @param runId     运行标识
     */
    private record Seed(SessionId sessionId, RunId runId) {
    }
}
