package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.DagPredicateInput;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolOption;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.internal.orchestration.DagCursor;
import io.github.ggbnffj.holdfast.internal.orchestration.DagPlan;
import io.github.ggbnffj.holdfast.internal.orchestration.DefinitionReferences;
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
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.testing.EntrySequences;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * DAG 编排的端到端测试：依赖调度、只读分支并行、写节点串行与审批、失败隔离、汇总、规则节点、
 * 节点条目与检查点、预算、取消、接管续跑与非法定义。
 *
 * 测试接缝说明：
 * 全部走门面，用内存存储、手动执行器、虚拟时钟、脚本化假模型与可编排假工具，不建运行线程也不用 sleep。
 * 并行断言靠工具里的闩锁与完成顺序，不依赖真实时延；接管现场由测试直接写进存储，再由另一个内核按过期租约接管。
 *
 * @author liushuo
 * @date 2026/12/09
 */
@Timeout(30)
class DagOrchestrationTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String INPUT = "hello";
    private static final String GOAL = "$goal";
    private static final String TEXT = "text";
    private static final String OUT = "out";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final int MAX_TURNS = 20;
    private static final int MAX_TOOL_CALLS = 40;
    private static final long TOKEN_BUDGET = 40_000L;
    private static final int QUEUE_LIMIT = 8;
    private static final int NO_TURNS = 0;
    private static final int NO_RETRIES = 0;

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor executor = new ManualExecutor();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final ScriptedFakeModel model = new ScriptedFakeModel();
    private final DagTools dagTools = new DagTools();
    private final FakeTools tools = new FakeTools();

    @Test
    void shouldRunALinearDagAndWriteNodeEntries() {
        model.willReply("一").willReply("二");
        DagDefinition definition = dag(List.of(
                node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("b", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("a", TEXT), OUT, false, NO_RETRIES)),
                edge("a", "b"));
        RunHandle handle = send(kernel(definition));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(2);
        assertThat(types(handle)).containsExactly(EntryType.SESSION_CREATED, EntryType.RUN_STARTED,
                EntryType.MESSAGE_USER, EntryType.NODE_STARTED, EntryType.NODE_FINISHED, EntryType.NODE_STARTED,
                EntryType.NODE_FINISHED, EntryType.RUN_FINISHED);
        assertThat(nodeFinished(handle)).extracting(EntryPayload.NodeFinished::nodeId).containsExactly("a", "b");
        assertThat(nodeFinished(handle)).extracting(EntryPayload.NodeFinished::outputRef)
                .containsExactly("node:a", "node:b");
        assertThat(nodeFinished(handle).get(0).output()).isEqualTo("一");
        assertThat(model.requests().get(1).messages().get(0).content()).contains("一");
    }

    @Test
    void shouldReplayADagRunByCopyingRecordedEntriesAndRejectHalfMode() {
        DagDefinition definition = dag(List.of(
                node("plan", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("call", DagDefinition.NodeType.TOOL, "echo", Map.of("plan", TEXT), OUT, false, NO_RETRIES)),
                edge("plan", "call"));
        model.willReply("计划完成");
        Kernel kernel = kernel(agent(definition, Set.of("echo")));
        RunHandle handle = send(kernel);
        executor.runAll();
        int toolCalls = tools.calls();
        int modelRequests = model.requests().size();
        List<Entry> originalEntries = entries(handle);
        RunRecord original = store.run(handle.runId()).orElseThrow();

        ReplayReport report = kernel.replay(handle.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isTrue();
        assertThat(report.entriesMatch()).isTrue();
        assertThat(report.status()).isEqualTo(original.status());
        assertThat(report.finishCause()).isEqualTo(original.finishCause());
        assertThat(report.usage()).isEqualTo(original.usage());
        assertThat(tools.calls()).isEqualTo(toolCalls);
        assertThat(model.requests()).hasSize(modelRequests);
        assertThat(entries(handle)).isEqualTo(originalEntries);
        assertThat(store.entries(report.replaySessionId(), 0L))
                .filteredOn(entry -> entry.type() == EntryType.NODE_STARTED).hasSize(2);

        ReplayReport half = kernel.replay(handle.runId(), ReplayMode.HALF);

        assertThat(half.completed()).isFalse();
        assertThat(half.failureReason()).contains("全量回放");
    }

    @Test
    void shouldRunReadOnlyBranchesInParallelAndWaitForTheAggregate() {
        DagDefinition definition = dag(List.of(
                node("left", DagDefinition.NodeType.TOOL, "probe", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("right", DagDefinition.NodeType.TOOL, "probe", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("join", DagDefinition.NodeType.RULE, "bothPresent", Map.of("left", TEXT, "right", TEXT),
                        OUT, false, NO_RETRIES)),
                edge("left", "join"), edge("right", "join"));
        RunHandle handle = send(kernel(definition));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
        assertThat(dagTools.maxConcurrency()).as("两个只读分支同时执行").isEqualTo(2);
        assertThat(nodeFinished(handle)).extracting(EntryPayload.NodeFinished::nodeId)
                .containsExactlyInAnyOrder("left", "right", "join");
        List<Entry> entries = entries(handle);
        int joinStarted = indexOf(entries, EntryType.NODE_STARTED, "join");
        int leftFinished = indexOf(entries, EntryType.NODE_FINISHED, "left");
        int rightFinished = indexOf(entries, EntryType.NODE_FINISHED, "right");
        assertThat(joinStarted).isGreaterThan(leftFinished);
        assertThat(joinStarted).isGreaterThan(rightFinished);
        assertThat(nodeFinished(handle)).filteredOn(finished -> finished.nodeId().equals("join"))
                .singleElement().satisfies(finished -> assertThat(finished.output()).isEqualTo("true"));
    }

    @Test
    void shouldIsolateABranchFailureAndLetTheAggregateDecide() {
        DagDefinition definition = dag(List.of(
                node("bad", DagDefinition.NodeType.TOOL, "fail", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("good", DagDefinition.NodeType.TOOL, "echoish", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("join", DagDefinition.NodeType.RULE, "failureObserved",
                        Map.of("bad", TEXT, "good", TEXT), OUT, false, NO_RETRIES)),
                edge("bad", "join"), edge("good", "join"));
        RunHandle handle = send(kernel(definition));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
        assertThat(dagTools.failureObserved()).isTrue();
        assertThat(nodeFinished(handle)).filteredOn(finished -> finished.nodeId().equals("bad"))
                .singleElement().satisfies(finished -> assertThat(finished.status()).isEqualTo(ToolStatus.FAILED));
        assertThat(nodeFinished(handle)).filteredOn(finished -> finished.nodeId().equals("good"))
                .singleElement().satisfies(finished -> assertThat(finished.status()).isEqualTo(ToolStatus.SUCCEEDED));
    }

    @Test
    void shouldSerializeWriteNodes() {
        DagDefinition definition = dag(List.of(
                node("write1", DagDefinition.NodeType.TOOL, "writeProbe", Map.of(GOAL, TEXT), OUT, true, NO_RETRIES),
                node("write2", DagDefinition.NodeType.TOOL, "writeProbe", Map.of(GOAL, TEXT), OUT, true, NO_RETRIES)));
        RunHandle handle = send(kernel(definition));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
        assertThat(dagTools.maxWriteConcurrency()).isEqualTo(1);
        assertThat(nodeFinished(handle)).extracting(EntryPayload.NodeFinished::nodeId)
                .containsExactly("write1", "write2");
    }

    @Test
    void shouldSuspendTheWholeRunForEachWriteApproval() {
        DagDefinition definition = dag(List.of(
                node("write1", DagDefinition.NodeType.TOOL, "write", Map.of(GOAL, TEXT), OUT, true, NO_RETRIES),
                node("write2", DagDefinition.NodeType.TOOL, "write", Map.of(GOAL, TEXT), OUT, true, NO_RETRIES)));
        Kernel kernel = kernel(definition);
        RunHandle handle = send(kernel);

        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.WAITING);
        assertThat(tools.calls()).isZero();

        approve(kernel, handle, "write1");
        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.WAITING);
        assertThat(tools.calls()).isEqualTo(1);

        approve(kernel, handle, "write2");
        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).isEqualTo(2);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == EntryType.APPROVAL_DECIDED).hasSize(2);
    }

    @Test
    void shouldCancelTheDagAndMarkUnfinishedNodes() {
        DagDefinition definition = dag(List.of(
                node("first", DagDefinition.NodeType.TOOL, "hook", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("second", DagDefinition.NodeType.TOOL, "echoish", Map.of("first", TEXT), OUT, false,
                        NO_RETRIES)),
                edge("first", "second"));
        RunHandle handle = send(kernel(definition));
        tools.onHook(() -> handle.cancel("用户取消"));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.CANCELLED);
        assertThat(nodeFinished(handle)).filteredOn(finished -> finished.nodeId().equals("second"))
                .singleElement().satisfies(finished -> {
                    assertThat(finished.status()).isEqualTo(ToolStatus.CANCELLED);
                    assertThat(finished.error()).contains("取消");
                });
    }

    @Test
    void shouldTakeOverAndSkipCompletedNodes() {
        DagDefinition definition = dag(List.of(
                node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("b", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("a", TEXT), OUT, false, NO_RETRIES)),
                edge("a", "b"));
        AgentDefinition agent = agent(definition, defaultTools());
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent);
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, INPUT, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING, CALLER, null,
                hash, INPUT, null, 1, 0, new Usage(1, 1), queued.createdAt(), null, null);
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, List.of(
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, NO_TURNS,
                        new EntryPayload.SessionCreated(AGENT_KEY))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, NO_TURNS,
                        new EntryPayload.RunStarted(hash))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, 1,
                        new EntryPayload.UserMessage(INPUT))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 4L, NO_TURNS, "a",
                        new EntryPayload.NodeStarted("a", Map.of(GOAL, TEXT), clock.now()))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 5L, NO_TURNS, "a",
                        new EntryPayload.NodeFinished("a", ToolStatus.SUCCEEDED, OUT, "node:a", "完成",
                                new Usage(1, 1), "", clock.now()))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 6L, NO_TURNS, "b",
                        new EntryPayload.NodeStarted("b", Map.of("a", TEXT), clock.now()))),
                new ExecutionStore.UpdateRun(running)))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));
        ScriptedFakeModel replay = new ScriptedFakeModel().willReply("续跑");
        Kernel kernel = kernel(agent, replay);

        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(queued.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(replay.requests()).as("只重跑未完成的节点").hasSize(1);
        assertThat(entries(session.sessionId(), queued.runId()))
                .filteredOn(entry -> entry.type() == EntryType.NODE_STARTED)
                .filteredOn(entry -> ((EntryPayload.NodeStarted) entry.payload()).nodeId().equals("a"))
                .hasSize(1);
        assertThat(entries(session.sessionId(), queued.runId()))
                .filteredOn(entry -> entry.type() == EntryType.RUN_RESUMED).hasSize(1);
    }

    @Test
    void shouldFailRecoveryWhenANodeEntryIsUnknown() {
        DagDefinition definition = dag(List.of(
                node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES)));
        AgentDefinition agent = agent(definition, defaultTools());
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent);
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, INPUT, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING, CALLER, null,
                hash, INPUT, null, 1, 0, Usage.NONE, queued.createdAt(), null, null);
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, List.of(
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, NO_TURNS,
                        new EntryPayload.SessionCreated(AGENT_KEY))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, NO_TURNS,
                        new EntryPayload.RunStarted(hash))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, NO_TURNS, "ghost",
                        new EntryPayload.NodeStarted("ghost", Map.of(GOAL, TEXT), clock.now()))),
                new ExecutionStore.UpdateRun(running)))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(agent, new ScriptedFakeModel());

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord failed = store.run(queued.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
    }

    @Test
    void shouldEnforceTheRunBudget() {
        model.willReply("一").willReply("二");
        DagDefinition definition = dag(List.of(
                node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("b", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("a", TEXT), OUT, false, NO_RETRIES)),
                edge("a", "b"));
        RunHandle handle = send(kernel(definition, model, budget(2L)));

        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(model.requests()).hasSize(1);
    }

    @Test
    void shouldRetryAReadOnlyNodeWithTheSameCallId() {
        DagDefinition definition = dag(List.of(
                node("flaky", DagDefinition.NodeType.TOOL, "flaky", Map.of(GOAL, TEXT), OUT, false, 1)));
        RunHandle handle = send(kernel(definition));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
        assertThat(dagTools.flakyCalls()).isEqualTo(2);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == EntryType.NODE_STARTED).hasSize(2);
        assertThat(nodeFinished(handle)).extracting(EntryPayload.NodeFinished::status)
                .containsExactly(ToolStatus.FAILED, ToolStatus.SUCCEEDED);
    }

    @Test
    void shouldEvaluateARuleNode() {
        DagDefinition definition = dag(List.of(
                node("rule", DagDefinition.NodeType.RULE, "longGoal", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES)));
        RunHandle handle = send(kernel(definition));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
        assertThat(nodeFinished(handle)).singleElement()
                .satisfies(finished -> assertThat(finished.output()).isEqualTo("true"));
    }

    @Test
    void shouldRebuildTheCheckpointFromNodeEntries() {
        model.willReply("一").willReply("二");
        DagDefinition definition = dag(List.of(
                node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("b", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("a", TEXT), OUT, false, NO_RETRIES)),
                edge("a", "b"));
        RunHandle handle = send(kernel(definition));
        executor.runAll();
        DagPlan plan = DagPlan.compile(definition, new DefinitionReferences(Set.of(CHANNEL), defaultTools(),
                Set.of(), Set.of("write", "writeProbe")));

        DagCursor cursor = DagCursor.rebuild(plan, entries(handle), handle.runId());

        assertThat(cursor.completed()).containsExactly("a", "b");
        assertThat(cursor.pending()).isEmpty();
        assertThat(cursor.outputs()).containsEntry("a", "一").containsEntry("b", "二");
        assertThat(cursor.frontier()).isEmpty();
        assertThat(cursor.allTerminal()).isTrue();
    }

    @Test
    void shouldRejectAnInvalidDagPlanAtAdmission() {
        DagDefinition definition = dag(List.of(
                node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES)));
        DagDefinition override = dag(List.of(
                node("b", DagDefinition.NodeType.RULE, "missing", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES)));
        Kernel kernel = kernel(definition);

        assertThatThrownBy(() -> kernel.start(RunSpec.builder().agent(AGENT_KEY).caller(CALLER).input(INPUT)
                .plan(override).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("谓词");
        assertThat(store.queuedRuns(10)).isEmpty();
        assertThat(model.requests()).isEmpty();
    }

    @Test
    void shouldRejectAWriteToolNodeThatIsNotDeclaredAsWrite() {
        DagDefinition definition = dag(List.of(
                node("write", DagDefinition.NodeType.TOOL, "write", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES)));
        AgentDefinition agent = agent(definition, Set.of("write"));

        assertThatThrownBy(() -> kernel(agent, new ScriptedFakeModel()))
                .hasMessageContaining("写节点");
    }

    @Test
    void shouldPinTheRequestLevelPlan() {
        model.willReply("覆盖");
        DagDefinition base = dag(List.of(
                node("base", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES)));
        DagDefinition override = dag(List.of(
                node("override", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false,
                        NO_RETRIES)));
        Kernel kernel = kernel(agent(base, Set.of()), model);
        RunHandle handle = kernel.start(RunSpec.builder().agent(AGENT_KEY).caller(CALLER).input(INPUT)
                .plan(override).build());

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == EntryType.NODE_STARTED)
                .singleElement().satisfies(entry -> assertThat(((EntryPayload.NodeStarted) entry.payload()).nodeId())
                        .isEqualTo("override"));
        assertThat(store.run(handle.runId()).orElseThrow().configHash())
                .isNotEqualTo(ConfigSnapshots.hash(agent(base, Set.of())));
    }

    @Test
    void shouldTakeOverARequestLevelDagPlanUsingOnlyTheStoredSnapshot() {
        DagDefinition plan = dag(List.of(
                node("plan", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("write", DagDefinition.NodeType.TOOL, "write", Map.of("plan", TEXT), OUT, true, NO_RETRIES)),
                edge("plan", "write"));
        DagDefinition base = dag(List.of(
                node("base", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES)));
        ScriptedFakeModel firstModel = new ScriptedFakeModel().willReply("计划完成");
        Kernel first = kernel(agent(base, Set.of("write")), firstModel);
        RunHandle handle = first.start(RunSpec.builder().agent(AGENT_KEY).caller(CALLER).input(INPUT)
                .plan(plan).build());

        executor.runAll();

        RunRecord waiting = store.run(handle.runId()).orElseThrow();
        assertThat(waiting.status()).isEqualTo(RunStatus.WAITING);
        assertThat(waiting.configHash()).isNotEqualTo(ConfigSnapshots.hash(agent(base, Set.of("write"))));
        ScriptedFakeModel secondModel = new ScriptedFakeModel();
        Kernel second = kernel(agent(base, Set.of("write")), secondModel);

        approve(second, handle, "write");
        executor.runAll();

        RunRecord recovered = store.run(handle.runId()).orElseThrow();
        assertThat(recovered.status()).as("cause=%s, entries=%s", recovered.finishCause(),
                EntrySequences.describe(store.entries(recovered.sessionId(), 0L))).isEqualTo(RunStatus.COMPLETED);
        assertThat(secondModel.requests()).as("已完成的模型节点不重复执行").isEmpty();
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == EntryType.NODE_STARTED
                && ((EntryPayload.NodeStarted) entry.payload()).nodeId().equals("plan")).hasSize(1);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == EntryType.NODE_FINISHED
                && ((EntryPayload.NodeFinished) entry.payload()).nodeId().equals("write")).hasSize(1);
        assertThat(tools.calls()).as("批准后写节点只执行一次").isEqualTo(1);
    }

    @Test
    void shouldCountDagToolNodesAgainstTheToolCallBudget() {
        DagDefinition definition = dag(List.of(
                node("first", DagDefinition.NodeType.TOOL, "echoish", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("second", DagDefinition.NodeType.TOOL, "echoish", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES)));
        Budget toolBudget = new Budget(MAX_TURNS, 1, TOKEN_BUDGET, WALL_CLOCK);
        RunHandle handle = send(kernel(agent(definition, defaultTools(), toolBudget), model));

        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == EntryType.NODE_STARTED)
                .as("预算只够派发第一个工具节点").hasSize(1);
    }

    @Test
    void shouldApplyTheNodeTimeoutToAToolNode() {
        tools.delay(500L);
        DagDefinition definition = dag(List.of(new DagDefinition.Node("slow", DagDefinition.NodeType.TOOL, "slow",
                Map.of(GOAL, TEXT), OUT, false, Duration.ofMillis(50), NO_RETRIES, null)));
        RunHandle handle = send(kernel(agent(definition, Set.of("slow")), model));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.FAILED);
        assertThat(nodeFinished(handle)).singleElement()
                .satisfies(finished -> assertThat(finished.status()).isEqualTo(ToolStatus.TIMEOUT));
    }

    @Test
    void shouldNotRetryANonRetryableModelFailure() {
        model.willFail(ModelErrorCategory.AUTHENTICATION_FAILED);
        DagDefinition definition = dag(List.of(
                node("auth", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, 3)));
        RunHandle handle = send(kernel(definition));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.FAILED);
        assertThat(model.requests()).as("鉴权失败不重试，只调用一次").hasSize(1);
        assertThat(nodeFinished(handle)).extracting(EntryPayload.NodeFinished::status)
                .containsExactly(ToolStatus.FAILED);
    }

    @Test
    void shouldRetryATimeoutModelNodeUpToItsRetryLimit() {
        model.willFail(ModelErrorCategory.TIMEOUT).willFail(ModelErrorCategory.TIMEOUT)
                .willFail(ModelErrorCategory.TIMEOUT);
        DagDefinition definition = dag(List.of(
                node("slowest", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, 2)));
        RunHandle handle = send(kernel(definition));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.FAILED);
        assertThat(model.requests()).as("超时按重试次数再试两次").hasSize(3);
        assertThat(nodeFinished(handle)).extracting(EntryPayload.NodeFinished::status)
                .containsExactly(ToolStatus.TIMEOUT, ToolStatus.TIMEOUT, ToolStatus.TIMEOUT);
    }

    @Test
    void shouldLimitReadOnlyNodeParallelismByTheAgentConfiguration() {
        DagDefinition definition = dag(List.of(
                node("left", DagDefinition.NodeType.TOOL, "probe", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("right", DagDefinition.NodeType.TOOL, "probe", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("join", DagDefinition.NodeType.RULE, "bothPresent", Map.of("left", TEXT, "right", TEXT),
                        OUT, false, NO_RETRIES)),
                edge("left", "join"), edge("right", "join"));
        AgentDefinition limited = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools(defaultTools().toArray(String[]::new))
                .mode(OrchestrationMode.DAG)
                .dag(definition)
                .budget(budget(TOKEN_BUDGET))
                .parallelism(1)
                .build();
        RunHandle handle = send(kernel(limited, model));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
        assertThat(dagTools.maxConcurrency()).as("智能体并行度为 1，两个就绪探针不重叠").isEqualTo(1);
    }

    @Test
    void shouldKeepThePinnedParallelismWhenAnotherInstanceTakesOver() {
        DagDefinition definition = dag(List.of(
                node("left", DagDefinition.NodeType.TOOL, "probe", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("right", DagDefinition.NodeType.TOOL, "probe", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("join", DagDefinition.NodeType.RULE, "bothPresent", Map.of("left", TEXT, "right", TEXT),
                        OUT, false, NO_RETRIES)),
                edge("left", "join"), edge("right", "join"));
        AgentDefinition limited = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools(defaultTools().toArray(String[]::new))
                .mode(OrchestrationMode.DAG)
                .dag(definition)
                .budget(budget(TOKEN_BUDGET))
                .parallelism(1)
                .build();
        ConfigSnapshotHash pinned = ConfigSnapshots.hash(limited);
        kernel(limited, new ScriptedFakeModel());
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, pinned, INPUT, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING, CALLER, null,
                pinned, INPUT, null, 1, 0, Usage.NONE, queued.createdAt(), null, null);
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, List.of(
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, NO_TURNS,
                        new EntryPayload.SessionCreated(AGENT_KEY))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, NO_TURNS,
                        new EntryPayload.RunStarted(pinned))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, 1,
                        new EntryPayload.UserMessage(INPUT))),
                new ExecutionStore.UpdateRun(running)))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));
        Kernel second = kernel(agent(definition, defaultTools()), model);

        assertThat(second.definition(pinned).parallelism()).as("快照保留了运行钉住的并行度").isEqualTo(1);

        second.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(queued.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(dagTools.maxConcurrency()).as("接管后仍按钉住的并行度 1 限制").isEqualTo(1);
    }

    @Test
    void shouldMarkEveryUnfinishedNodeCancelledWhenAWaitingRunIsCancelled() {
        DagDefinition definition = dag(List.of(
                node("write1", DagDefinition.NodeType.TOOL, "write", Map.of(GOAL, TEXT), OUT, true, NO_RETRIES),
                node("write2", DagDefinition.NodeType.TOOL, "write", Map.of(GOAL, TEXT), OUT, true, NO_RETRIES)));
        Kernel kernel = kernel(definition);
        RunHandle handle = send(kernel);
        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.WAITING);

        handle.cancel("用户取消");

        assertThat(status(handle)).isEqualTo(RunStatus.CANCELLED);
        assertThat(nodeFinished(handle)).extracting(EntryPayload.NodeFinished::nodeId)
                .containsExactlyInAnyOrder("write1", "write2");
        assertThat(nodeFinished(handle)).extracting(EntryPayload.NodeFinished::status)
                .containsOnly(ToolStatus.CANCELLED);
        assertThat(store.runWait(handle.runId()).orElseThrow().closedAt()).as("等待已经关闭").isNotNull();
        assertThat(tools.calls()).isZero();
    }

    @Test
    void shouldRejectAWriteNodeWhenTheApprovalIsRejected() {
        DagDefinition definition = dag(List.of(
                node("write", DagDefinition.NodeType.TOOL, "write", Map.of(GOAL, TEXT), OUT, true, NO_RETRIES)));
        Kernel kernel = kernel(definition);
        RunHandle handle = send(kernel);
        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.WAITING);

        decide(kernel, handle, "write", ApprovalStatus.REJECTED);
        executor.runAll();

        RunRecord rejected = store.run(handle.runId()).orElseThrow();
        assertThat(rejected.status()).isEqualTo(RunStatus.FAILED);
        assertThat(rejected.finishCause()).isEqualTo(FinishCause.REJECTED);
        assertThat(nodeFinished(handle)).singleElement().satisfies(finished -> {
            assertThat(finished.status()).isEqualTo(ToolStatus.REJECTED);
            assertThat(finished.error()).contains("拒绝");
        });
        assertThat(tools.calls()).isZero();
    }

    @Test
    void shouldExpireAWriteApprovalAndFinishTheNodeAsTimeout() {
        DagDefinition definition = dag(List.of(
                node("write", DagDefinition.NodeType.TOOL, "write", Map.of(GOAL, TEXT), OUT, true, NO_RETRIES)));
        Kernel kernel = kernel(agent(definition, defaultTools()), model, Duration.ofMinutes(1), null);
        RunHandle handle = send(kernel);
        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.WAITING);

        clock.advance(Duration.ofMinutes(2));
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.FAILED);
        assertThat(nodeFinished(handle)).singleElement()
                .satisfies(finished -> assertThat(finished.status()).isEqualTo(ToolStatus.TIMEOUT));
        assertThat(tools.calls()).isZero();
    }

    @Test
    void shouldWriteOneApprovalDecisionPerRunForTheSameSession() {
        DagDefinition definition = dag(List.of(
                node("write", DagDefinition.NodeType.TOOL, "write", Map.of(GOAL, TEXT), OUT, true, NO_RETRIES)));
        Kernel kernel = kernel(definition);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle first = session.send(Message.of(INPUT));
        executor.runAll();
        assertThat(status(first)).isEqualTo(RunStatus.WAITING);
        approve(kernel, first, "write");
        boolean repeated = kernel.approvals().decide(first.runId(), "write", CALLER,
                ApprovalStatus.APPROVED, "再批一次").applied();
        executor.runAll();
        assertThat(repeated).as("重复批准不生效").isFalse();
        assertThat(status(first)).isEqualTo(RunStatus.COMPLETED);

        RunHandle second = session.send(Message.of(INPUT));
        executor.runAll();
        assertThat(status(second)).isEqualTo(RunStatus.WAITING);
        approve(kernel, second, "write");
        executor.runAll();
        assertThat(status(second)).isEqualTo(RunStatus.COMPLETED);

        assertThat(entries(first)).filteredOn(entry -> entry.type() == EntryType.APPROVAL_DECIDED)
                .hasSize(1);
        assertThat(entries(second)).filteredOn(entry -> entry.type() == EntryType.APPROVAL_DECIDED)
                .as("同一会话第二轮也要有自己的审批决定条目").hasSize(1);
        assertThat(tools.calls()).as("每轮写节点各执行一次").isEqualTo(2);
    }

    @Test
    void shouldReportRecoveryTelemetryForAShortDag() {
        DagDefinition definition = dag(List.of(
                node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("b", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("a", TEXT), OUT, false, NO_RETRIES)),
                edge("a", "b"));
        AgentDefinition agent = agent(definition, defaultTools());
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent);
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, INPUT, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING, CALLER, null,
                hash, INPUT, null, 1, 0, new Usage(1, 1), queued.createdAt(), null, null);
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, List.of(
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, NO_TURNS,
                        new EntryPayload.SessionCreated(AGENT_KEY))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, NO_TURNS,
                        new EntryPayload.RunStarted(hash))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, 1,
                        new EntryPayload.UserMessage(INPUT))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 4L, NO_TURNS, "a",
                        new EntryPayload.NodeStarted("a", Map.of(GOAL, TEXT), clock.now()))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 5L, NO_TURNS, "a",
                        new EntryPayload.NodeFinished("a", ToolStatus.SUCCEEDED, OUT, "node:a", "完成",
                                new Usage(1, 1), "", clock.now()))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 6L, NO_TURNS, "b",
                        new EntryPayload.NodeStarted("b", Map.of("a", TEXT), clock.now()))),
                new ExecutionStore.UpdateRun(running)))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));
        RecordingTelemetry telemetry = new RecordingTelemetry();
        ScriptedFakeModel replay = new ScriptedFakeModel().willReply("续跑");
        Kernel kernel = kernel(agent, replay, null, telemetry);

        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(queued.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(telemetry.completedNodes()).isEqualTo(1);
        assertThat(telemetry.pendingNodes()).isEqualTo(1);
        assertThat(telemetry.recoveryMillis()).isGreaterThanOrEqualTo(0L);
    }

    @Test
    void shouldRecoverAModeratelyLongDagBySkippingCompletedNodes() {
        DagDefinition definition = dag(List.of(
                node("n1", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(GOAL, TEXT), OUT, false, NO_RETRIES),
                node("n2", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("n1", TEXT), OUT, false, NO_RETRIES),
                node("n3", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("n2", TEXT), OUT, false, NO_RETRIES),
                node("n4", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("n3", TEXT), OUT, false, NO_RETRIES),
                node("n5", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("n4", TEXT), OUT, false, NO_RETRIES)),
                edge("n1", "n2"), edge("n2", "n3"), edge("n3", "n4"), edge("n4", "n5"));
        AgentDefinition agent = agent(definition, defaultTools());
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent);
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, INPUT, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING, CALLER, null,
                hash, INPUT, null, 3, 0, Usage.NONE, queued.createdAt(), null, null);
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, List.of(
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, NO_TURNS,
                        new EntryPayload.SessionCreated(AGENT_KEY))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, NO_TURNS,
                        new EntryPayload.RunStarted(hash))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, 1,
                        new EntryPayload.UserMessage(INPUT))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 4L, NO_TURNS, "n1",
                        new EntryPayload.NodeFinished("n1", ToolStatus.SUCCEEDED, OUT, "node:n1", "一",
                                Usage.NONE, "", clock.now()))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 5L, NO_TURNS, "n2",
                        new EntryPayload.NodeFinished("n2", ToolStatus.SUCCEEDED, OUT, "node:n2", "二",
                                Usage.NONE, "", clock.now()))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 6L, NO_TURNS, "n3",
                        new EntryPayload.NodeFinished("n3", ToolStatus.SUCCEEDED, OUT, "node:n3", "三",
                                Usage.NONE, "", clock.now()))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 7L, NO_TURNS, "n4",
                        new EntryPayload.NodeStarted("n4", Map.of("n3", TEXT), clock.now()))),
                new ExecutionStore.UpdateRun(running)))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));
        ScriptedFakeModel replay = new ScriptedFakeModel().willReply("四").willReply("五");
        Kernel kernel = kernel(agent, replay);

        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(queued.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(replay.requests()).as("只重跑 n4 与 n5").hasSize(2);
        for (String completed : List.of("n1", "n2", "n3")) {
            assertThat(entries(session.sessionId(), queued.runId()))
                    .filteredOn(entry -> entry.type() == EntryType.NODE_FINISHED
                            && ((EntryPayload.NodeFinished) entry.payload()).nodeId().equals(completed))
                    .as("已完成节点 %s 不重复执行", completed).hasSize(1);
        }
        assertThat(nodeFinished(session.sessionId(), queued.runId()))
                .extracting(EntryPayload.NodeFinished::nodeId)
                .containsExactlyInAnyOrder("n1", "n2", "n3", "n4", "n5");
    }

    private Kernel kernel(DagDefinition definition) {
        return kernel(agent(definition, defaultTools()), model);
    }

    private Kernel kernel(DagDefinition definition, ScriptedFakeModel scripted) {
        return kernel(agent(definition, defaultTools()), scripted);
    }

    private Kernel kernel(DagDefinition definition, ScriptedFakeModel scripted, Budget budget) {
        return kernel(agent(definition, defaultTools(), budget), scripted);
    }

    private Kernel kernel(AgentDefinition definition) {
        return kernel(definition, model);
    }

    private Kernel kernel(AgentDefinition definition, ScriptedFakeModel scripted) {
        return kernel(definition, scripted, null, null);
    }

    private Kernel kernel(AgentDefinition definition, ScriptedFakeModel scripted, Duration approvalTimeout,
            RunTelemetry telemetry) {
        Kernel.Builder builder = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(dagTools, tools)
                .model(CHANNEL, scripted)
                .agent(definition)
                .dagPredicate("bothPresent", input -> {
                    String left = input.input("left");
                    String right = input.input("right");
                    return left != null && left.startsWith("probe:") && right != null && right.startsWith("probe:");
                })
                .dagPredicate("failureObserved", input -> {
                    String bad = input.input("bad");
                    String good = input.input("good");
                    boolean observed = bad != null && bad.startsWith("ERROR: ");
                    dagTools.recordFailureObserved(observed);
                    return observed && good != null && good.startsWith("ok:");
                })
                .dagPredicate("longGoal", input -> input.goal().length() > 3);
        if (approvalTimeout != null) {
            builder.approvalTimeout(approvalTimeout);
        }
        if (telemetry != null) {
            builder.telemetry(telemetry);
        }
        return builder.build();
    }

    private RunHandle send(Kernel kernel) {
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        return session.send(Message.of(INPUT));
    }

    private RunStatus status(RunHandle handle) {
        return store.run(handle.runId()).orElseThrow().status();
    }

    private void approve(Kernel kernel, RunHandle handle, String callId) {
        decide(kernel, handle, callId, ApprovalStatus.APPROVED);
    }

    private void decide(Kernel kernel, RunHandle handle, String callId, ApprovalStatus status) {
        ApprovalRecord pending = store.approvals(handle.runId()).stream()
                .filter(approval -> approval.callId().equals(callId))
                .filter(approval -> ApprovalStatus.PENDING.code().equals(approval.status()))
                .findFirst().orElseThrow();
        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, status,
                "裁决").applied()).isTrue();
        kernel.sweepQueuedRuns();
    }

    private List<Entry> entries(RunHandle handle) {
        RunRecord run = store.run(handle.runId()).orElseThrow();
        return entries(run.sessionId(), run.runId());
    }

    private List<Entry> entries(io.github.ggbnffj.holdfast.port.SessionId sessionId,
            io.github.ggbnffj.holdfast.port.RunId runId) {
        List<Entry> entries = new ArrayList<>();
        for (Entry entry : store.entries(sessionId, 0L)) {
            if (entry.runId().equals(runId)) {
                entries.add(entry);
            }
        }
        return entries;
    }

    private List<EntryType> types(RunHandle handle) {
        List<EntryType> types = new ArrayList<>();
        for (Entry entry : entries(handle)) {
            types.add(entry.type());
        }
        return types;
    }

    private List<EntryPayload.NodeFinished> nodeFinished(RunHandle handle) {
        List<EntryPayload.NodeFinished> finished = new ArrayList<>();
        for (Entry entry : entries(handle)) {
            if (entry.payload() instanceof EntryPayload.NodeFinished node) {
                finished.add(node);
            }
        }
        return finished;
    }

    private List<EntryPayload.NodeFinished> nodeFinished(io.github.ggbnffj.holdfast.port.SessionId sessionId,
            RunId runId) {
        List<EntryPayload.NodeFinished> finished = new ArrayList<>();
        for (Entry entry : entries(sessionId, runId)) {
            if (entry.payload() instanceof EntryPayload.NodeFinished node) {
                finished.add(node);
            }
        }
        return finished;
    }

    private static int indexOf(List<Entry> entries, EntryType type, String nodeId) {
        for (int index = 0; index < entries.size(); index++) {
            Entry entry = entries.get(index);
            if (entry.type() == type && nodeId.equals(entry.nodeId())) {
                return index;
            }
        }
        return -1;
    }

    private static Set<String> defaultTools() {
        return Set.of("probe", "fail", "echoish", "hook", "write", "writeProbe", "flaky");
    }

    private static AgentDefinition agent(DagDefinition definition, Set<String> agentTools) {
        return agent(definition, agentTools, budget(TOKEN_BUDGET));
    }

    private static AgentDefinition agent(DagDefinition definition, Set<String> agentTools, Budget budget) {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools(agentTools.toArray(String[]::new))
                .mode(OrchestrationMode.DAG)
                .dag(definition)
                .budget(budget)
                .build();
    }

    private static Budget budget(long maxTokens) {
        return new Budget(MAX_TURNS, MAX_TOOL_CALLS, maxTokens, WALL_CLOCK);
    }

    private static DagDefinition dag(List<DagDefinition.Node> nodes, DagDefinition.Edge... edges) {
        return new DagDefinition(nodes, List.of(edges));
    }

    private static DagDefinition.Edge edge(String from, String to) {
        return new DagDefinition.Edge(from, to);
    }

    private static DagDefinition.Node node(String id, DagDefinition.NodeType type, String reference,
            Map<String, String> inputs, String outputKey, boolean write, int retries) {
        return new DagDefinition.Node(id, type, reference, inputs, outputKey, write, null, retries, null);
    }

    /**
     * DAG 测试用的可编排工具：并行探针、普通只读工具、可重试工具与串行写探针。
     */
    public static final class DagTools {

        /** 并行探针的并发计数。 */
        private final AtomicInteger probeCurrent = new AtomicInteger();

        /** 并行探针达到过的最大并发。 */
        private final AtomicInteger probeMax = new AtomicInteger();

        /** 两个并行探针都进入后放行。 */
        private final CountDownLatch probeEntered = new CountDownLatch(2);

        /** 写探针的并发计数。 */
        private final AtomicInteger writeCurrent = new AtomicInteger();

        /** 写探针达到过的最大并发。 */
        private final AtomicInteger writeMax = new AtomicInteger();

        /** 可重试工具的调用次数。 */
        private final AtomicInteger flakyCalls = new AtomicInteger();

        /** 失败隔离谓词是否观察到了失败输入。 */
        private volatile boolean failureObserved;

        /**
         * 两个并行分支都进入后才一起返回，用来证明只读节点确实并行。
         *
         * @param text 文本
         * @return 带前缀的文本
         */
        @AgentTool(name = "probe", description = "并行探针")
        public String probe(@ToolParam(value = "文本", name = "text") String text) {
            int current = probeCurrent.incrementAndGet();
            probeMax.accumulateAndGet(current, Math::max);
            probeEntered.countDown();
            try {
                probeEntered.await(2L, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
            probeCurrent.decrementAndGet();
            return "probe:" + text;
        }

        /**
         * 普通只读工具。
         *
         * @param text 文本
         * @return 带前缀的文本
         */
        @AgentTool(name = "echoish", description = "只读回显")
        public String echoish(@ToolParam(value = "文本", name = "text") String text) {
            return "ok:" + text;
        }

        /**
         * 第一次失败、第二次成功的只读工具，用来验证节点重试。
         *
         * @param text 文本
         * @return 带前缀的文本
         */
        @AgentTool(name = "flaky", description = "第一次失败")
        public String flaky(@ToolParam(value = "文本", name = "text") String text) {
            if (flakyCalls.incrementAndGet() == 1) {
                throw new IllegalStateException("第一次失败");
            }
            return "retry:" + text;
        }

        /**
         * 免确认写工具，用来验证写节点串行。
         *
         * @param text 文本
         * @return 带前缀的文本
         */
        @AgentTool(name = "writeProbe", description = "写探针", riskLevel = RiskLevel.WRITE,
                requiresApproval = ToolOption.DISABLED)
        public String writeProbe(@ToolParam(value = "文本", name = "text") String text) {
            int current = writeCurrent.incrementAndGet();
            writeMax.accumulateAndGet(current, Math::max);
            writeCurrent.decrementAndGet();
            return "write:" + text;
        }

        /**
         * 并行探针达到过的最大并发。
         *
         * @return 最大并发
         */
        int maxConcurrency() {
            return probeMax.get();
        }

        /**
         * 写探针达到过的最大并发。
         *
         * @return 最大并发
         */
        int maxWriteConcurrency() {
            return writeMax.get();
        }

        /**
         * 可重试工具被调用的次数。
         *
         * @return 次数
         */
        int flakyCalls() {
            return flakyCalls.get();
        }

        /**
         * 记录失败隔离谓词是否观察到了失败输入。
         *
         * @param observed 是否观察到
         */
        void recordFailureObserved(boolean observed) {
            this.failureObserved = observed;
        }

        /**
         * 失败隔离谓词是否观察到了失败输入。
         *
         * @return 观察到时为 true
         */
        boolean failureObserved() {
            return failureObserved;
        }
    }

    /**
     * 记录 DAG 恢复遥测的测试替身。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        /** 恢复时已完成的节点数，没有恢复时保持 -1。 */
        private volatile int completedNodes = -1;

        /** 恢复时待执行的节点数。 */
        private volatile int pendingNodes = -1;

        /** 从条目重建检查点的耗时毫秒数。 */
        private volatile long recoveryMillis = -1L;

        /**
         * 记一次 DAG 恢复。
         *
         * @param runId          运行标识
         * @param completedNodes 已完成的节点数
         * @param pendingNodes   待执行的节点数
         * @param recoveryMillis 重建检查点耗时毫秒数
         */
        @Override
        public void dagRecovered(RunId runId, int completedNodes, int pendingNodes, long recoveryMillis) {
            this.completedNodes = completedNodes;
            this.pendingNodes = pendingNodes;
            this.recoveryMillis = recoveryMillis;
        }

        int completedNodes() {
            return completedNodes;
        }

        int pendingNodes() {
            return pendingNodes;
        }

        long recoveryMillis() {
            return recoveryMillis;
        }
    }
}
