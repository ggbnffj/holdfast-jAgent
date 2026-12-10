package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalRequest;
import io.github.ggbnffj.holdfast.internal.governance.ApprovalService;
import io.github.ggbnffj.holdfast.internal.port.FaultyExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.RunWaitRecord;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.EventCollector;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 工具管线接入审批的端到端测试：挂起、批准、拒绝、超时、取消、重复决定与多工具逐个审批。
 *
 * 测试接缝说明：
 * 用内存存储、虚拟时钟与手动执行器，申请与提交都发生在测试线程上。运行在审批处挂起后，
 * 测试通过审批域服务裁决并手动巡检一次，模拟另一个实例按信号唤醒。断言同时看条目、审批行、
 * 台账与假工具的实际调用次数，确认写工具最多执行一次。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Timeout(30)
class ApprovalToolPipelineTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "执行写操作";
    private static final String ANSWER = "最终回答";
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final Usage USAGE = new Usage(5, 2);
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration APPROVAL_TIMEOUT = Duration.ofSeconds(60);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final long FROM_START = 0L;

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore memory = new InMemoryExecutionStore(clock);
    private final FaultyExecutionStore store = new FaultyExecutionStore(memory);
    private final ManualExecutor executor = new ManualExecutor();
    private final FakeTools tools = new FakeTools();
    private final ScriptedFakeModel model = new ScriptedFakeModel();

    @Test
    void shouldSuspendThenApproveAndExecuteTheWriteToolOnce() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        EventCollector events = EventCollector.subscribe(handle.events());

        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);
        assertThat(pending(handle)).isNotNull();
        assertThat(tools.calls()).isZero();
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger -> {
            assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.PENDING);
            assertThat(ledger.riskLevel()).isEqualTo(RiskLevel.WRITE);
        });
        assertThat(store.runWait(handle.runId()).orElseThrow().reason()).isEqualTo("APPROVAL");
        assertThat(store.activeRun(session.sessionId())).isEmpty();
        assertThat(events.awaitEventCount(3, Duration.ofSeconds(2))).isTrue();
        assertThat(events.typeNames()).as("等待期间不发工具开始事件").doesNotContain("ToolStarted");

        decide(kernel, handle, ApprovalStatus.APPROVED);

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(tools.calls()).isEqualTo(1);
        assertThat(toolResult(session)).isEqualTo(new EntryPayload.ToolResult("c1", ToolStatus.SUCCEEDED,
                "written:你好", false, 0));
        assertThat(store.approvals(handle.runId())).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.APPROVED.code()));
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
        List<Entry> entries = session.entries(FROM_START);
        assertThat(entries).filteredOn(entry -> entry.type() == EntryType.APPROVAL_REQUESTED).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.type() == EntryType.APPROVAL_DECIDED).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.type() == EntryType.RUN_RESUMED).hasSize(1);
        assertThat(events.typeNames()).contains("ToolStarted", "ToolCompleted");
    }

    @Test
    void shouldRejectWithoutExecutingAndHandTheRejectionBackToTheModel() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        executor.runAll();
        decide(kernel, handle, ApprovalStatus.REJECTED);

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.REJECTED);
        assertThat(tools.calls()).isZero();
        assertThat(toolResult(session).status()).isEqualTo(ToolStatus.REJECTED);
        assertThat(toolResult(session).content()).contains("审批已拒绝");
        assertThat(store.approvals(handle.runId())).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.REJECTED.code()));
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
        assertThat(model.requests()).as("拒绝结果回传模型后再进入下一回合").hasSize(2);
    }

    @Test
    void shouldDenyOnTimeoutByDefaultAndContinue() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();

        RunHandle handle = send(kernel);
        executor.runAll();
        clock.advance(APPROVAL_TIMEOUT.plusSeconds(1));
        kernel.sweepQueuedRuns();
        executor.runAll();

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.REJECTED);
        assertThat(tools.calls()).isZero();
        assertThat(toolResult(handle).status()).isEqualTo(ToolStatus.TIMEOUT);
        assertThat(store.approvals(handle.runId())).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.EXPIRED.code()));
        assertThat(store.runWait(handle.runId()).orElseThrow().status()).isEqualTo("TIMEOUT");
    }

    @Test
    void shouldFailTheRunWithInputTimeoutWhenThePolicySaysSo() {
        model.willCallTools(List.of(call("c1", "write")), USAGE);
        Kernel kernel = kernel(new FailRunApprovalPolicy());
        RunHandle handle = send(kernel);

        executor.runAll();
        clock.advance(APPROVAL_TIMEOUT.plusSeconds(1));
        kernel.sweepQueuedRuns();
        executor.runAll();

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.INPUT_TIMEOUT);
        assertThat(tools.calls()).isZero();
        assertThat(store.approvals(handle.runId())).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.EXPIRED.code()));
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
        assertThat(toolResult(handle).status()).isEqualTo(ToolStatus.TIMEOUT);
        assertThat(store.runWait(handle.runId()).orElseThrow().status()).isEqualTo("TIMEOUT");
    }

    @Test
    void shouldTreatDuplicateApprovalAsIdempotentAndRejectAConflict() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        RunHandle handle = send(kernel);

        executor.runAll();
        ApprovalRecord pending = pending(handle);
        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "同意").applied()).isTrue();
        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "再同意").outcome()).isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.DUPLICATE);
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).isEqualTo(1);
        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.REJECTED,
                "改主意").outcome()).isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.CONFLICT);
        assertThat(entriesOf(handle)).filteredOn(entry ->
                entry.type() == EntryType.RUN_RESUMED).hasSize(1);
        assertThat(entriesOf(handle)).filteredOn(entry ->
                entry.type() == EntryType.APPROVAL_DECIDED).hasSize(1);
        kernel.sweepQueuedRuns();
        executor.runAll();
        kernel.sweepQueuedRuns();
        executor.runAll();
        assertThat(tools.calls()).as("重复信号不再执行").isEqualTo(1);
    }

    @Test
    void shouldCarryScopeRefToTheRunApprovalRowAndScopedQueries() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        RunHandle handle = kernel.start(RunSpec.builder().agent(AGENT_KEY).caller(CALLER)
                .input(QUESTION).scopeRef("tenant-a").build());

        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().scopeRef()).isEqualTo("tenant-a");
        ApprovalRecord pending = pending(handle);
        assertThat(pending.scopeRef()).isEqualTo("tenant-a");
        assertThat(kernel.approvals().pending("tenant-a", 8)).extracting(ApprovalRecord::callId)
                .containsExactly("c1");
        assertThat(kernel.approvals().pending("tenant-b", 8)).isEmpty();
        assertThat(kernel.approvals().query("tenant-b", null, null, null, 8)).isEmpty();

        decide(kernel, handle, ApprovalStatus.APPROVED);

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(kernel.approvals().query("tenant-a", ApprovalStatus.APPROVED, null, null, 8))
                .extracting(ApprovalRecord::callId).containsExactly("c1");
        assertThat(kernel.approvals().query("tenant-b", ApprovalStatus.APPROVED, null, null, 8)).isEmpty();
    }

    @Test
    void shouldResumeAnApprovedWaitEvenWhenTheWakeSignalWasLost() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        RunHandle handle = send(kernel);
        executor.runAll();
        ApprovalRecord pending = pending(handle);
        assertThat(store.recordApprovalDecision(handle.runId(), pending.callId(), ApprovalStatus.APPROVED, CALLER,
                "直接落库但唤醒信号丢失", clock.now())).isTrue();
        assertThat(store.runWait(handle.runId()).orElseThrow().status()).isEqualTo("OPEN");

        clock.advance(APPROVAL_TIMEOUT.plusSeconds(1));
        kernel.sweepQueuedRuns();
        executor.runAll();

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(tools.calls()).as("批准后只执行一次").isEqualTo(1);
        assertThat(toolResult(handle).status()).isEqualTo(ToolStatus.SUCCEEDED);
        assertThat(store.approvals(handle.runId())).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.APPROVED.code()));
    }

    @Test
    void shouldNotExecuteAnApprovedToolWhenTheRunIsCancelledFirst() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        executor.runAll();
        ApprovalRecord pending = pending(handle);
        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "同意").applied()).isTrue();
        assertThat(kernel.cancel(handle.runId(), "改主意")).isEqualTo(RunStatus.CANCELLED);
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(tools.calls()).as("批准后取消不执行").isZero();
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
        assertThat(session.entries(FROM_START)).filteredOn(entry -> entry.type() == EntryType.TOOL_RESULT)
                .singleElement().satisfies(entry -> assertThat(((EntryPayload.ToolResult) entry.payload()).status())
                        .isEqualTo(ToolStatus.CANCELLED));
    }

    @Test
    void shouldNotExecuteWhenTheRunIsCancelledBeforeApproval() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        executor.runAll();
        assertThat(kernel.cancel(handle.runId(), "改主意")).isEqualTo(RunStatus.CANCELLED);
        ApprovalRecord pending = pending(handle);
        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "迟到同意").applied()).isTrue();
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(tools.calls()).as("取消后批准不执行").isZero();
        assertThat(session.entries(FROM_START)).filteredOn(entry -> entry.type() == EntryType.RUN_RESUMED).isEmpty();
    }

    @Test
    void shouldRebuildTheApprovalWaitOnAnotherInstanceAndExecuteOnce() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel first = kernel();
        RunHandle handle = send(first);
        executor.runAll();
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);

        ScriptedFakeModel secondModel = new ScriptedFakeModel().willReply(ANSWER, USAGE);
        Kernel second = kernel(secondModel);
        ApprovalRecord pending = pending(handle);
        assertThat(second.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "接手后同意").applied()).isTrue();
        second.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).isEqualTo(1);
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
        assertThat(store.runWait(handle.runId()).orElseThrow().status()).isEqualTo("WOKEN");
    }

    @Test
    void shouldLetOnlyOneOfTwoConcurrentApprovalsWinAndExecuteOnce() throws Exception {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        RunHandle handle = send(kernel);
        executor.runAll();
        ApprovalRecord pending = pending(handle);
        CountDownLatch start = new CountDownLatch(1);
        AtomicReference<ApprovalService.ApprovalDecisionResult> first = new AtomicReference<>();
        AtomicReference<ApprovalService.ApprovalDecisionResult> second = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread one = approve(kernel, handle, pending.callId(), "先到", start, first, failure);
        Thread two = approve(kernel, handle, pending.callId(), "后到", start, second, failure);
        one.start();
        two.start();
        start.countDown();
        one.join(TimeUnit.SECONDS.toMillis(10L));
        two.join(TimeUnit.SECONDS.toMillis(10L));

        assertThat(failure.get()).isNull();
        assertThat(List.of(first.get().outcome(), second.get().outcome())).containsExactlyInAnyOrder(
                ApprovalService.ApprovalDecisionResult.Outcome.DECIDED,
                ApprovalService.ApprovalDecisionResult.Outcome.DUPLICATE);
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).as("并发批准只有一个决定生效").isEqualTo(1);
        assertThat(entriesOf(handle)).filteredOn(entry -> entry.type() == EntryType.APPROVAL_DECIDED).hasSize(1);
        assertThat(entriesOf(handle)).filteredOn(entry -> entry.type() == EntryType.RUN_RESUMED).hasSize(1);
        assertThat(store.approvals(handle.runId())).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.APPROVED.code()));
    }

    @Test
    void shouldNotExecuteWhenTheTimeoutWinsOverALateApproval() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        RunHandle handle = send(kernel);
        executor.runAll();
        ApprovalRecord pending = pending(handle);
        clock.advance(APPROVAL_TIMEOUT.plusSeconds(1));

        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.FAILED);
        assertThat(store.run(handle.runId()).orElseThrow().finishCause()).isEqualTo(FinishCause.REJECTED);
        assertThat(store.approvals(handle.runId())).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.EXPIRED.code()));
        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "迟到的同意").outcome()).isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.CONFLICT);
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(tools.calls()).as("超时收口之后迟到的批准不再执行").isZero();
        assertThat(toolResult(handle).status()).isEqualTo(ToolStatus.TIMEOUT);
        assertThat(entriesOf(handle)).filteredOn(entry -> entry.type() == EntryType.APPROVAL_DECIDED).hasSize(1);
        assertThat(entriesOf(handle)).filteredOn(entry -> entry.type() == EntryType.RUN_RESUMED).hasSize(1);
    }

    @Test
    void shouldNotExecuteWhenTheApprovalDecisionDidNotLand() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        RunHandle handle = send(kernel);
        executor.runAll();
        ApprovalRecord pending = pending(handle);
        store.failNextDecision(FaultyExecutionStore.CommitFault.BEFORE);

        assertThatThrownBy(() -> kernel.approvals().decide(handle.runId(), pending.callId(), CALLER,
                ApprovalStatus.APPROVED, "同意")).isInstanceOf(StorageException.class);
        assertThat(store.approvals(handle.runId())).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.PENDING.code()));

        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "重试同意").applied()).isTrue();
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).as("决策落库后只执行一次").isEqualTo(1);
        assertThat(entriesOf(handle)).filteredOn(entry -> entry.type() == EntryType.RUN_RESUMED).hasSize(1);
    }

    @Test
    void shouldExecuteOnceWhenTheApprovalDecisionLandedButTheCallerSawADisconnect() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        RunHandle handle = send(kernel);
        executor.runAll();
        ApprovalRecord pending = pending(handle);
        store.failNextDecision(FaultyExecutionStore.CommitFault.AFTER);

        assertThatThrownBy(() -> kernel.approvals().decide(handle.runId(), pending.callId(), CALLER,
                ApprovalStatus.APPROVED, "同意")).isInstanceOf(StorageException.class);
        assertThat(store.approvals(handle.runId())).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.APPROVED.code()));

        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "重试同意").outcome()).isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.DUPLICATE);
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).as("结果未知的批准只执行一次").isEqualTo(1);
        assertThat(entriesOf(handle)).filteredOn(entry -> entry.type() == EntryType.APPROVAL_DECIDED).hasSize(1);
        assertThat(entriesOf(handle)).filteredOn(entry -> entry.type() == EntryType.RUN_RESUMED).hasSize(1);
    }

    @Test
    void shouldExecuteOnceWhenTheHolderDiesBetweenTheApprovalAndTheRelease() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel first = kernel();
        RunHandle handle = send(first);
        executor.runAll();
        ApprovalRecord pending = pending(handle);
        assertThat(first.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "同意").applied()).isTrue();

        first.shutdown();
        Kernel second = kernel(new ScriptedFakeModel().willReply(ANSWER, USAGE));
        second.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).as("决策与放行之间崩溃，重启后走完")
                .isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).as("批准后的写调用只执行一次").isEqualTo(1);
        assertThat(store.runWait(handle.runId()).orElseThrow().status()).isEqualTo("WOKEN");
        assertThat(entriesOf(handle)).filteredOn(entry -> entry.type() == EntryType.APPROVAL_DECIDED).hasSize(1);
        assertThat(entriesOf(handle)).filteredOn(entry -> entry.type() == EntryType.RUN_RESUMED).hasSize(1);
    }

    @Test
    void shouldRecoverThroughAnotherInstanceWhenTheWakeCommitDidNotLand() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel first = kernel();
        RunHandle handle = send(first);
        executor.runAll();
        ApprovalRecord pending = pending(handle);
        assertThat(first.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "同意").applied()).isTrue();
        store.failCommits(store.commits() + 2, 1, FaultyExecutionStore.CommitFault.BEFORE);

        first.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).as("续跑提交没有落库，仍是挂起中")
                .isEqualTo(RunStatus.WAITING);
        assertThat(store.runWait(handle.runId()).orElseThrow().closedAt()).isNull();
        assertThat(store.activeRun(store.run(handle.runId()).orElseThrow().sessionId()))
                .as("唤醒提交失败后交还执行权，不把租约留给过期接管").isEmpty();
        assertThat(tools.calls()).as("审批已批准但还没有派发").isZero();

        store.heal();
        Kernel second = kernel(new ScriptedFakeModel().willReply(ANSWER, USAGE));
        second.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).as("换一个实例重试后批准过的写调用只执行一次").isEqualTo(1);
        assertThat(store.runWait(handle.runId()).orElseThrow().status()).isEqualTo("WOKEN");
        assertThat(store.approvals(handle.runId())).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.APPROVED.code()));
        assertThat(entriesOf(handle)).filteredOn(entry -> entry.type() == EntryType.APPROVAL_DECIDED).hasSize(1);
        assertThat(entriesOf(handle)).filteredOn(entry -> entry.type() == EntryType.RUN_RESUMED).hasSize(1);
    }

    @Test
    void shouldKeepTheLeaseForTakeoverWhenTheRecoveryCommitDidNotLand() {
        Seed seed = seedRunningRun();
        Kernel first = kernel(new ScriptedFakeModel().willReply(ANSWER, USAGE));
        clock.advance(LEASE.plusSeconds(1L));
        store.failCommits(store.commits() + 2, 1, FaultyExecutionStore.CommitFault.BEFORE);

        first.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(seed.runId()).orElseThrow().status()).as("续跑提交没有落库，停在恢复中")
                .isEqualTo(RunStatus.RECOVERING);
        assertThat(store.activeRun(seed.sessionId())).as("存储错误后保留租约，等接管路径接手").isPresent();

        store.heal();
        clock.advance(LEASE.plusSeconds(1L));
        Kernel second = kernel(new ScriptedFakeModel().willReply(ANSWER, USAGE));
        second.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(seed.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(store.entries(seed.sessionId(), FROM_START)).filteredOn(entry ->
                entry.type() == EntryType.RUN_RESUMED).hasSize(1);
        assertThat(store.activeRun(seed.sessionId())).isEmpty();
    }

    @Test
    void shouldKeepTheLeaseForTakeoverWhenTheFinishingSettlementDidNotLand() {
        Seed seed = seedRun(RunStatus.FINISHING);
        Kernel first = kernel(new ScriptedFakeModel().willReply(ANSWER, USAGE));
        clock.advance(LEASE.plusSeconds(1L));
        store.failCommits(store.commits() + 1, 1, FaultyExecutionStore.CommitFault.BEFORE);

        first.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(seed.runId()).orElseThrow().status()).as("收尾提交没有落库，停在收尾中")
                .isEqualTo(RunStatus.FINISHING);
        assertThat(store.activeRun(seed.sessionId())).as("存储错误后保留租约，等接管路径接手").isPresent();

        store.heal();
        clock.advance(LEASE.plusSeconds(1L));
        Kernel second = kernel(new ScriptedFakeModel().willReply(ANSWER, USAGE));
        second.sweepQueuedRuns();
        executor.runAll();

        RunRecord finished = store.run(seed.runId()).orElseThrow();
        assertThat(finished.status()).isEqualTo(RunStatus.FAILED);
        assertThat(finished.finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
        assertThat(store.entries(seed.sessionId(), FROM_START)).filteredOn(entry ->
                entry.type() == EntryType.RUN_FINISHED).hasSize(1);
        assertThat(store.activeRun(seed.sessionId())).isEmpty();
    }

    @Test
    void shouldReleaseTheTemporaryLeaseWhenTheCancelSettlementDidNotLand() {
        model.willCallTools(List.of(call("c1", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        RunHandle handle = send(kernel);
        executor.runAll();
        SessionId sessionId = store.run(handle.runId()).orElseThrow().sessionId();
        assertThat(store.activeRun(sessionId)).as("挂起中的运行不持执行权").isEmpty();

        store.failCommits(store.commits() + 1, 1, FaultyExecutionStore.CommitFault.BEFORE);
        assertThat(kernel.cancel(handle.runId(), "改主意")).isEqualTo(RunStatus.WAITING);

        assertThat(store.run(handle.runId()).orElseThrow().status()).as("取消提交没有落库，仍是挂起中")
                .isEqualTo(RunStatus.WAITING);
        assertThat(store.activeRun(sessionId)).as("失败后交还临时执行权，不把租约留给过期接管").isEmpty();
        assertThat(tools.calls()).isZero();

        store.heal();
        assertThat(kernel.cancel(handle.runId(), "再试一次")).isEqualTo(RunStatus.CANCELLED);
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(tools.calls()).as("取消优先，写调用不执行").isZero();
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
        assertThat(store.activeRun(sessionId)).isEmpty();
    }

    @Test
    void shouldApproveEachToolInABatchOneByOne() {
        model.willCallTools(List.of(call("c1", "write"), call("c2", "write")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        executor.runAll();
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);
        assertThat(store.approvals(handle.runId())).hasSize(1);
        decide(kernel, handle, ApprovalStatus.APPROVED);

        assertThat(store.run(handle.runId()).orElseThrow().status()).as("第二个写工具再次挂起")
                .isEqualTo(RunStatus.WAITING);
        assertThat(tools.calls()).isEqualTo(1);
        assertThat(store.approvals(handle.runId())).hasSize(2);
        decide(kernel, handle, ApprovalStatus.APPROVED);

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).isEqualTo(2);
        assertThat(store.toolCalls(handle.runId())).allSatisfy(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
        assertThat(session.entries(FROM_START)).filteredOn(entry ->
                entry.type() == EntryType.APPROVAL_REQUESTED).hasSize(2);
        assertThat(session.entries(FROM_START)).filteredOn(entry ->
                entry.type() == EntryType.APPROVAL_DECIDED).hasSize(2);
    }

    @Test
    void shouldNotAskApprovalForReadOnlyTools() {
        model.willCallTools(List.of(call("c1", "echo")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        executor.runAll();
        RunOutcome outcome = handle.outcome().toCompletableFuture().join();

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).isEqualTo(1);
        assertThat(store.approvals(handle.runId())).isEmpty();
        assertThat(session.entries(FROM_START)).filteredOn(entry ->
                entry.type() == EntryType.APPROVAL_REQUESTED).isEmpty();
    }

    @Test
    void shouldKeepThePermitPathForApprovalFreeWriteTools() {
        model.willCallTools(List.of(call("c1", "writeFree")), USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        RunHandle handle = send(kernel);

        executor.runAll();
        RunOutcome outcome = handle.outcome().toCompletableFuture().join();

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).isEqualTo(1);
        assertThat(store.approvals(handle.runId())).isEmpty();
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
    }

    private Kernel kernel() {
        return kernel(new DefaultPolicy());
    }

    private Kernel kernel(ApprovalPolicy policy) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, model)
                .agent(definition())
                .approvalPolicy(policy)
                .approvalTimeout(APPROVAL_TIMEOUT)
                .build();
    }

    private Kernel kernel(ScriptedFakeModel other) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, other)
                .agent(definition())
                .approvalTimeout(APPROVAL_TIMEOUT)
                .build();
    }

    private RunHandle send(Kernel kernel) {
        return kernel.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION));
    }

    /**
     * 造一个已经运行、持有执行权的运行现场，用来验证接管路径上的存储断连。
     *
     * @return 运行现场
     */
    private Seed seedRunningRun() {
        return seedRun(RunStatus.RUNNING);
    }

    /**
     * 造一个指定进行中状态的运行现场：开场条目齐备、会话握着执行权，接管路径会按状态分派。
     *
     * @param status 运行状态，运行中或收尾中
     * @return 运行现场
     */
    private Seed seedRun(RunStatus status) {
        AgentDefinition definition = definition();
        ConfigSnapshotHash hash = ConfigSnapshots.hash(definition);
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, QUESTION, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, 8).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord current = new RunRecord(queued.runId(), session.sessionId(), status,
                queued.callerRef(), queued.requestId(), queued.configHash(), queued.input(), null, 1, 0,
                Usage.NONE, queued.createdAt(), null, null);
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, List.of(
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, 0,
                        new EntryPayload.SessionCreated(AGENT_KEY))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, 0,
                        new EntryPayload.RunStarted(hash))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, 1,
                        new EntryPayload.UserMessage(QUESTION, false))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 4L, 1,
                        new EntryPayload.AssistantMessage("", Usage.NONE))),
                new ExecutionStore.UpdateRun(current)))).isTrue();
        return new Seed(session.sessionId(), queued.runId());
    }

    private List<Entry> entriesOf(RunHandle handle) {
        return store.entries(store.run(handle.runId()).orElseThrow().sessionId(), FROM_START);
    }

    private ApprovalRecord pending(RunHandle handle) {
        return store.approvals(handle.runId()).stream()
                .filter(approval -> ApprovalStatus.PENDING.code().equals(approval.status()))
                .findFirst()
                .orElse(null);
    }

    private void decide(Kernel kernel, RunHandle handle, ApprovalStatus decision) {
        ApprovalRecord pending = pending(handle);
        assertThat(pending).isNotNull();
        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, decision, "测试决定")
                .applied()).isTrue();
        kernel.sweepQueuedRuns();
        executor.runAll();
    }

    /**
     * 并发批准的一侧：等发令枪响后提交同一结论，把结果或异常放回引用。
     *
     * @param kernel  内核
     * @param handle  运行句柄
     * @param callId  调用标识
     * @param reason  决定理由
     * @param start   发令枪
     * @param result  结果引用
     * @param failure 异常引用
     * @return 尚未启动的线程
     */
    private static Thread approve(Kernel kernel, RunHandle handle, String callId, String reason, CountDownLatch start,
            AtomicReference<ApprovalService.ApprovalDecisionResult> result, AtomicReference<Throwable> failure) {
        return new Thread(() -> {
            try {
                start.await();
                result.set(kernel.approvals().decide(handle.runId(), callId, CALLER, ApprovalStatus.APPROVED,
                        reason));
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                failure.compareAndSet(null, exception);
            } catch (RuntimeException exception) {
                failure.compareAndSet(null, exception);
            }
        });
    }

    private EntryPayload.ToolResult toolResult(AgentSession session) {
        return toolResult(session.entries(FROM_START));
    }

    private EntryPayload.ToolResult toolResult(RunHandle handle) {
        return toolResult(entriesOf(handle));
    }

    private static EntryPayload.ToolResult toolResult(List<Entry> entries) {
        return entries.stream()
                .filter(entry -> entry.type() == EntryType.TOOL_RESULT)
                .map(entry -> (EntryPayload.ToolResult) entry.payload())
                .findFirst()
                .orElseThrow();
    }

    private static ToolCall call(String callId, String toolName) {
        return new ToolCall(callId, toolName, ARGUMENTS);
    }

    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("write", "writeFree", "echo")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 造好的运行现场：会话标识与运行标识。
     *
     * @param sessionId 会话标识
     * @param runId     运行标识
     */
    private record Seed(SessionId sessionId, RunId runId) {
    }

    /**
     * 与默认策略等价的测试策略：写与敏感需要确认，非空审批人都可以批准，超时拒绝并继续。
     */
    private static final class DefaultPolicy implements ApprovalPolicy {

        /**
         * 写与敏感工具需要确认。接口说明见审批策略。
         *
         * @param request 审批请求
         * @return 非只读时为 true
         */
        @Override
        public boolean requiresApproval(ApprovalRequest request) {
            return request.riskLevel() != RiskLevel.READ_ONLY;
        }

        /**
         * 非空审批人都可以裁决。接口说明见审批策略。
         *
         * @param request     审批请求
         * @param approverRef 审批人标识
         * @return 审批人非空白时为 true
         */
        @Override
        public boolean canDecide(ApprovalRequest request, String approverRef) {
            return approverRef != null && !approverRef.isBlank();
        }

        /**
         * 超时拒绝并继续。接口说明见审批策略。
         *
         * @param request 审批请求
         * @return 拒绝并继续
         */
        @Override
        public TimeoutAction onTimeout(ApprovalRequest request) {
            return TimeoutAction.REJECT_AND_CONTINUE;
        }
    }

    /**
     * 超时结束运行的策略，用来验证 FAIL_RUN 收口。
     */
    private static final class FailRunApprovalPolicy implements ApprovalPolicy {

        /**
         * 写与敏感工具需要确认。接口说明见审批策略。
         *
         * @param request 审批请求
         * @return 非只读时为 true
         */
        @Override
        public boolean requiresApproval(ApprovalRequest request) {
            return request.riskLevel() != RiskLevel.READ_ONLY;
        }

        /**
         * 非空审批人都可以裁决。接口说明见审批策略。
         *
         * @param request     审批请求
         * @param approverRef 审批人标识
         * @return 审批人非空白时为 true
         */
        @Override
        public boolean canDecide(ApprovalRequest request, String approverRef) {
            return approverRef != null && !approverRef.isBlank();
        }

        /**
         * 超时结束运行。接口说明见审批策略。
         *
         * @param request 审批请求
         * @return 结束运行
         */
        @Override
        public TimeoutAction onTimeout(ApprovalRequest request) {
            return TimeoutAction.FAIL_RUN;
        }
    }
}
