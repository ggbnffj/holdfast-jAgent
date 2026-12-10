package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.internal.governance.DefaultApprovalPolicy;
import io.github.ggbnffj.holdfast.internal.governance.ReconciliationService;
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
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 对账后继运行的端到端测试：成功与失败注入人工结论、重试沿用原幂等键并重新过审批、条目连续与单写者。
 *
 * 测试接缝说明：
 * 先用存储直接造一个以待对账结束的运行，再通过内核的对账服务裁决并手动执行。模型与工具都是脚本化的，
 * 执行时机由测试掌握。断言后继运行的条目、台账、工具调用次数与原运行不变。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Timeout(30)
class ReconciliationSuccessorTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String INPUT = "给客户退款 100 元";
    private static final String ANSWER = "已处理";
    private static final String ARGUMENTS = "{\"amount\":\"100\"}";
    private static final String CALL_ID = "call-1";
    private static final String TOOL = "transfer";
    private static final String SCOPE = "tenant-a";
    private static final String REASON = "外部系统已确认到账";
    private static final Usage USAGE = new Usage(5, 2);
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int QUEUE_LIMIT = 8;
    private static final int OUTSIDE_TURNS = 0;
    private static final int FIRST_TURN = 1;

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final ManualExecutor executor = new ManualExecutor();
    private final ScriptedFakeModel model = new ScriptedFakeModel();
    private final RecordingTools tools = new RecordingTools();
    private final AgentDefinition definition = definition();
    private final ConfigSnapshotHash hash = ConfigSnapshots.hash(definition);

    @Test
    void shouldInjectASuccessfulConclusionWithoutExecutingTheOriginalCall() {
        model.willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        Seed seed = seed();
        List<Entry> originalEntries = store.entries(seed.sessionId(), 0L);

        kernel.reconciliations().decide(seed.runId(), CALL_ID, CALLER, ReconciliationDecision.SUCCEEDED, REASON);
        executor.runAll();

        RunRecord successor = store.successorOf(seed.runId()).orElseThrow();
        assertThat(successor.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).as("成功裁决不再执行原调用").isZero();
        assertThat(store.run(seed.runId()).orElseThrow().status()).isEqualTo(RunStatus.FAILED);
        List<Entry> entries = store.entries(seed.sessionId(), 0L);
        assertThat(entries.subList(0, originalEntries.size())).isEqualTo(originalEntries);

        Entry decided = lastOf(entries, EntryType.RECONCILIATION_DECIDED);
        assertThat(decided.runId()).as("裁决条目由后继运行的持有者补写").isEqualTo(successor.runId());
        EntryPayload.ReconciliationDecided payload = (EntryPayload.ReconciliationDecided) decided.payload();
        assertThat(payload.originalRunId()).isEqualTo(seed.runId());
        assertThat(payload.decision()).isEqualTo(ReconciliationDecision.SUCCEEDED);
        assertThat(payload.reason()).isEqualTo(REASON);
        EntryPayload.ToolResult result = toolResultOf(entries, successor.runId());
        assertThat(result.status()).isEqualTo(ToolStatus.SUCCEEDED);
        assertThat(result.content()).contains(REASON);
        assertThat(successorSeqs(entries, successor.runId())).hasSizeGreaterThan(1);
        long first = lastSeq(originalEntries) + 1L;
        List<Long> seqs = successorSeqs(entries, successor.runId());
        for (int index = 0; index < seqs.size(); index++) {
            assertThat(seqs.get(index)).as("后继运行条目序号连续").isEqualTo(first + index);
        }
    }

    @Test
    void shouldInjectAFailedConclusionWithoutExecutingTheOriginalCall() {
        model.willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        Seed seed = seed();

        kernel.reconciliations().decide(seed.runId(), CALL_ID, CALLER, ReconciliationDecision.FAILED, REASON);
        executor.runAll();

        RunRecord successor = store.successorOf(seed.runId()).orElseThrow();
        assertThat(successor.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).isZero();
        EntryPayload.ToolResult result = toolResultOf(store.entries(seed.sessionId(), 0L), successor.runId());
        assertThat(result.status()).isEqualTo(ToolStatus.FAILED);
        assertThat(result.content()).contains(REASON);
    }

    @Test
    void shouldRetryWithTheOriginalIdempotencyKeyAfterApproval() {
        model.willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        Seed seed = seed();

        kernel.reconciliations().decide(seed.runId(), CALL_ID, CALLER, ReconciliationDecision.RETRY, "重新执行");
        executor.runAll();

        RunRecord successor = store.successorOf(seed.runId()).orElseThrow();
        assertThat(successor.status()).as("写节点重试仍要审批，先挂起").isEqualTo(RunStatus.WAITING);
        assertThat(tools.calls()).isZero();
        ApprovalRecord approval = store.approvals(successor.runId()).get(0);
        assertThat(approval.status()).isEqualTo(ApprovalStatus.PENDING.code());
        assertThat(store.toolCalls(seed.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).as("原运行台账不改写").isEqualTo(ToolLedgerStatus.DISPATCHING));

        assertThat(kernel.approvals().decide(successor.runId(), CALL_ID, CALLER, ApprovalStatus.APPROVED, "同意")
                .applied()).isTrue();
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(successor.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).isEqualTo(1);
        assertThat(tools.idempotencyKeys()).containsExactly(seed.runId().value() + ":" + CALL_ID);
        ToolContext context = tools.contexts().get(0);
        assertThat(context.runId()).as("工具上下文归属后继运行").isEqualTo(successor.runId());
        assertThat(context.idempotencyKey().value()).as("幂等键指回原调用").isEqualTo(
                seed.runId().value() + ":" + CALL_ID);
        assertThat(store.toolCalls(successor.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
        assertThat(toolResultOf(store.entries(seed.sessionId(), 0L), successor.runId()).status())
                .isEqualTo(ToolStatus.SUCCEEDED);
    }

    @Test
    void shouldResumeTheSuccessorOnceWhenItCrashedBeforeItsOpeningCommit() {
        model.willReply(ANSWER, USAGE);
        Kernel kernel = kernel();
        Seed seed = seed();
        List<Entry> originalEntries = store.entries(seed.sessionId(), 0L);

        new ReconciliationService(store, new DefaultApprovalPolicy(store), clock)
                .decide(seed.runId(), CALL_ID, CALLER, ReconciliationDecision.SUCCEEDED, REASON);
        RunRecord successor = store.successorOf(seed.runId()).orElseThrow();
        assertThat(store.entries(seed.sessionId(), 0L)).as("启动提交之前崩溃，没有新条目").isEqualTo(originalEntries);

        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(successor.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).isZero();
        List<Entry> entries = store.entries(seed.sessionId(), 0L);
        assertThat(entries).filteredOn(entry -> entry.runId().equals(successor.runId())
                && entry.type() == EntryType.RECONCILIATION_DECIDED).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.runId().equals(successor.runId())
                && entry.type() == EntryType.TOOL_RESULT).hasSize(1);
    }

    @Test
    void shouldNotReExecuteARetryThatWasInFlightWhenTheSuccessorCrashed() {
        Kernel kernel = kernel();
        Seed seed = seed();
        new ReconciliationService(store, new DefaultApprovalPolicy(store), clock)
                .decide(seed.runId(), CALL_ID, CALLER, ReconciliationDecision.RETRY, "重新执行");
        RunRecord successor = store.successorOf(seed.runId()).orElseThrow();
        List<Entry> originalEntries = store.entries(seed.sessionId(), 0L);
        long lastSeq = lastSeq(originalEntries);

        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(seed.sessionId(), successor.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(successor.runId(), seed.sessionId(), RunStatus.RUNNING,
                successor.callerRef(), successor.requestId(), successor.configHash(), successor.input(), null,
                FIRST_TURN, 0, Usage.NONE, successor.createdAt(), null, SCOPE, seed.runId(), successor.resumeSeq());
        ToolIdempotencyKey ledgerKey = new ToolIdempotencyKey(successor.runId(), CALL_ID);
        List<ExecutionStore.Write> opening = new ArrayList<>();
        opening.add(new ExecutionStore.AppendEntry(new Entry(seed.sessionId(), successor.runId(), lastSeq + 1L,
                OUTSIDE_TURNS, new EntryPayload.RunStarted(hash))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(seed.sessionId(), successor.runId(), lastSeq + 2L,
                OUTSIDE_TURNS, new EntryPayload.ReconciliationDecided(CALL_ID, ReconciliationDecision.RETRY,
                        CALLER, "重新执行", clock.now(), seed.runId()))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(seed.sessionId(), successor.runId(), lastSeq + 3L,
                FIRST_TURN, new EntryPayload.ToolCallRequest(CALL_ID, TOOL, ARGUMENTS, RiskLevel.WRITE))));
        opening.add(new ExecutionStore.AppendToolLedger(new ToolLedgerRecord(successor.runId(), CALL_ID, TOOL,
                RiskLevel.WRITE, false, ToolLedgerStatus.PENDING, ledgerKey, 0L)));
        opening.add(new ExecutionStore.UpdateRun(running));
        assertThat(store.commit(seed.sessionId(), successor.runId(), token, LEASE, opening)).isTrue();
        assertThat(store.commit(seed.sessionId(), successor.runId(), token, LEASE,
                List.of(new ExecutionStore.PermitToolLedger(ledgerKey)))).isTrue();

        clock.advance(LEASE.plusSeconds(1L));
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(tools.calls()).as("结果未知的重试不得重复执行").isZero();
        RunRecord crashed = store.run(successor.runId()).orElseThrow();
        assertThat(crashed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(crashed.finishCause()).isEqualTo(FinishCause.RECONCILIATION_REQUIRED);
        assertThat(store.entries(seed.sessionId(), 0L).subList(0, originalEntries.size())).isEqualTo(originalEntries);
        assertThat(store.run(seed.runId()).orElseThrow().status()).isEqualTo(RunStatus.FAILED);
        assertThat(store.toolCalls(seed.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.DISPATCHING));
    }

    private Kernel kernel() {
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
                .agent(definition)
                .build();
    }

    /**
     * 造一个以待对账结束的运行：开场条目、写调用与台账、放行、结束条目与终态。
     *
     * @return 造好的运行
     */
    private Seed seed() {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, INPUT, clock.now(), SCOPE);
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING,
                queued.callerRef(), queued.requestId(), queued.configHash(), queued.input(), null, FIRST_TURN, 0,
                Usage.NONE, queued.createdAt(), null, SCOPE);
        List<ExecutionStore.Write> opening = new ArrayList<>();
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, OUTSIDE_TURNS,
                new EntryPayload.SessionCreated(AGENT_KEY))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, OUTSIDE_TURNS,
                new EntryPayload.RunStarted(hash))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, FIRST_TURN,
                new EntryPayload.UserMessage(INPUT, false))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 4L, FIRST_TURN,
                new EntryPayload.AssistantMessage("", Usage.NONE))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 5L, FIRST_TURN,
                new EntryPayload.ToolCallRequest(CALL_ID, TOOL, ARGUMENTS, RiskLevel.WRITE))));
        opening.add(new ExecutionStore.AppendToolLedger(new ToolLedgerRecord(queued.runId(), CALL_ID, TOOL,
                RiskLevel.WRITE, false, ToolLedgerStatus.PENDING, new ToolIdempotencyKey(queued.runId(), CALL_ID),
                0L)));
        opening.add(new ExecutionStore.UpdateRun(running));
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, opening)).isTrue();
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE,
                List.of(new ExecutionStore.PermitToolLedger(new ToolIdempotencyKey(queued.runId(), CALL_ID)))))
                .isTrue();
        RunRecord failed = new RunRecord(queued.runId(), session.sessionId(), RunStatus.FAILED,
                queued.callerRef(), queued.requestId(), queued.configHash(), queued.input(),
                FinishCause.RECONCILIATION_REQUIRED, FIRST_TURN, 0, Usage.NONE, queued.createdAt(), clock.now(),
                SCOPE);
        List<ExecutionStore.Write> failing = new ArrayList<>();
        failing.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 6L, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(RunStatus.FAILED, FinishCause.RECONCILIATION_REQUIRED, Usage.NONE))));
        failing.add(new ExecutionStore.UpdateRun(failed));
        failing.add(new ExecutionStore.ReleaseExecutionRight());
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, failing)).isTrue();
        return new Seed(session.sessionId(), queued.runId());
    }

    private Entry lastOf(List<Entry> entries, EntryType type) {
        Entry found = null;
        for (Entry entry : entries) {
            if (entry.type() == type) {
                found = entry;
            }
        }
        assertThat(found).as("缺少条目类型 " + type).isNotNull();
        return found;
    }

    private static EntryPayload.ToolResult toolResultOf(List<Entry> entries, RunId runId) {
        return entries.stream()
                .filter(entry -> entry.runId().equals(runId) && entry.type() == EntryType.TOOL_RESULT)
                .map(entry -> (EntryPayload.ToolResult) entry.payload())
                .findFirst().orElseThrow();
    }

    private static List<Long> successorSeqs(List<Entry> entries, RunId successorRunId) {
        return entries.stream()
                .filter(entry -> entry.runId().equals(successorRunId))
                .map(Entry::seq)
                .toList();
    }

    private static long lastSeq(List<Entry> entries) {
        return entries.stream().mapToLong(Entry::seq).max().orElse(0L);
    }

    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools(TOOL)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 记录工具上下文的写工具。
     */
    private static final class RecordingTools {

        private final List<ToolContext> contexts = new CopyOnWriteArrayList<>();

        /**
         * 记下内核给的上下文并返回成功。
         *
         * @param amount  金额
         * @param context 内核注入的调用上下文
         * @return 带前缀的文本
         */
        @AgentTool(name = TOOL, description = "退款写工具", riskLevel = RiskLevel.WRITE)
        public String transfer(@ToolParam(value = "金额", name = "amount") String amount, ToolContext context) {
            contexts.add(context);
            return "transferred:" + amount;
        }

        int calls() {
            return contexts.size();
        }

        List<ToolContext> contexts() {
            return List.copyOf(contexts);
        }

        List<String> idempotencyKeys() {
            return contexts.stream().map(context -> context.idempotencyKey().value()).toList();
        }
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
