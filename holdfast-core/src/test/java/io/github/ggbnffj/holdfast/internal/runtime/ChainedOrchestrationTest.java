package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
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
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolCall;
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
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_RESUMED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static io.github.ggbnffj.holdfast.port.EntryType.STAGE_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.STAGE_STARTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 链式编排的端到端测试：阶段推进、门槛决策、工具子集、预算、取消、挂起唤醒与接管恢复。
 *
 * 测试接缝说明：
 * 全部走门面，用内存存储、手动执行器、虚拟时钟与脚本化假模型，不建线程也不用 sleep。
 * 接管现场由测试直接写进存储，之后由另一个内核实例按过期租约接管，断言已完成阶段不会被重新执行。
 *
 * @author liushuo
 * @date 2026/12/09
 */
@Timeout(30)
class ChainedOrchestrationTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String INPUT = "做一个任务";
    private static final String STAGE_A = "understand";
    private static final String STAGE_B = "collect";
    private static final String STAGE_C = "answer";
    private static final String PROMPT_A = "理解需求";
    private static final String PROMPT_B = "收集信息";
    private static final String PROMPT_C = "给出结论";
    private static final String GATE_INSTRUCTION = "判断阶段是否可以推进";
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final Usage USAGE = new Usage(1, 1);
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final long TOKEN_BUDGET = 40_000L;
    private static final long TIGHT_TOKEN_BUDGET = 4L;
    private static final int QUEUE_LIMIT = 8;
    private static final long FIRST_SEQ = 1L;
    private static final int NO_TURNS = 0;

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor executor = new ManualExecutor();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final FakeTools tools = new FakeTools();
    private final RecordingTelemetry telemetry = new RecordingTelemetry();

    @Test
    void shouldAdvanceLinearlyAndWriteStageEntries() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), null, false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false),
                stage(STAGE_C, PROMPT_C, Set.of(), null, false)), Set.of(), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel().willReply("一", USAGE).willReply("二", USAGE)
                .willReply("三", USAGE);
        Kernel kernel = kernel(definition, model);
        RunHandle handle = send(kernel);

        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        EntrySequences.assertSequence(entries(handle), SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                STAGE_STARTED, MESSAGE_ASSISTANT, STAGE_FINISHED,
                STAGE_STARTED, MESSAGE_ASSISTANT, STAGE_FINISHED,
                STAGE_STARTED, MESSAGE_ASSISTANT, STAGE_FINISHED, RUN_FINISHED);
        assertThat(stageFinished(handle)).extracting(EntryPayload.StageFinished::nextStage)
                .containsExactly(STAGE_B, STAGE_C, null);
        assertThat(telemetry.started()).containsExactly(STAGE_A, STAGE_B, STAGE_C);
        assertThat(telemetry.finished()).containsExactly(STAGE_A + ":ADVANCE", STAGE_B + ":ADVANCE",
                STAGE_C + ":EXIT");
        assertThat(stageStarted(handle)).extracting(EntryPayload.StageStarted::usageAtStart)
                .containsExactly(Usage.NONE, USAGE, new Usage(2, 2));
        assertThat(stageFinished(handle)).allSatisfy(finished -> {
            assertThat(finished.usage()).isEqualTo(USAGE);
            assertThat(finished.finishedAt()).isEqualTo(clock.now());
        });
    }

    @Test
    void shouldReplayAChainedRunByCopyingRecordedEntriesAndRejectHalfMode() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of("echo"), null, false)), Set.of("echo"), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(call("c1", "echo")), USAGE)
                .willReply("完成", USAGE);
        Kernel kernel = kernel(definition, model);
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
                .filteredOn(entry -> entry.type() == STAGE_STARTED).hasSize(1);

        ReplayReport half = kernel.replay(handle.runId(), ReplayMode.HALF);

        assertThat(half.completed()).isFalse();
        assertThat(half.failureReason()).contains("全量回放");
    }

    @Test
    void shouldStayThenAdvanceOnAValidGateDecision() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), gate(Set.of(STAGE_B), ChainedDefinition.InvalidGatePolicy.FAIL),
                        false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false)), Set.of(), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willReply("第一轮", USAGE)
                .willReply(gateJson("STAY", "还不够"), USAGE)
                .willReply("第二轮", USAGE)
                .willReply(gateJson("ADVANCE", "可以推进", STAGE_B), USAGE)
                .willReply("收集完成", USAGE);
        Kernel kernel = kernel(definition, model);

        RunHandle handle = send(kernel);
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(5);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == STAGE_STARTED
                && ((EntryPayload.StageStarted) entry.payload()).stage().equals(STAGE_A)).hasSize(1);
        assertThat(stageFinished(handle)).filteredOn(finished -> finished.stage().equals(STAGE_A))
                .singleElement().satisfies(finished -> assertThat(finished.transition()).isEqualTo("ADVANCE"));
        assertThat(telemetry.gateDecisions()).containsExactly("STAY:0", "ADVANCE:0");
    }

    @Test
    void shouldSkipStagesWithoutCallingTheirModels() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), gate(Set.of(STAGE_B, STAGE_C),
                        ChainedDefinition.InvalidGatePolicy.FAIL), false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, true),
                stage(STAGE_C, PROMPT_C, Set.of(), null, false)), Set.of(), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willReply("理解完成", USAGE)
                .willReply(gateJson("SKIP", "信息已经足够", STAGE_C), USAGE)
                .willReply("结论", USAGE);
        Kernel kernel = kernel(definition, model);

        RunHandle handle = send(kernel);
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(3);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == STAGE_STARTED)
                .extracting(entry -> ((EntryPayload.StageStarted) entry.payload()).stage())
                .containsExactly(STAGE_A, STAGE_C);
        assertThat(stageFinished(handle)).extracting(EntryPayload.StageFinished::stage)
                .containsExactly(STAGE_A, STAGE_B, STAGE_C);
        assertThat(stageFinished(handle).get(1).transition()).isEqualTo("SKIP");
    }

    @Test
    void shouldExitAndNeverStartTheNextStage() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), gate(Set.of(STAGE_B), ChainedDefinition.InvalidGatePolicy.FAIL),
                        false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false)), Set.of(), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willReply("理解完成", USAGE)
                .willReply(gateJson("EXIT", "目标已经达成"), USAGE);
        Kernel kernel = kernel(definition, model);

        RunHandle handle = send(kernel);
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(2);
        assertThat(stageFinished(handle)).singleElement().satisfies(finished -> {
            assertThat(finished.transition()).isEqualTo("EXIT");
            assertThat(finished.nextStage()).isNull();
        });
        assertThat(telemetry.started()).containsExactly(STAGE_A);
    }

    @Test
    void shouldFailTheRunWhenAStageModelCallFails() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), null, false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false)), Set.of(), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel().willReply("一", USAGE)
                .willFail(ModelErrorCategory.INVALID_REQUEST);
        Kernel kernel = kernel(definition, model);

        RunHandle handle = send(kernel);
        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.CALL_FAILED);
        assertThat(stageFinished(handle)).singleElement()
                .satisfies(finished -> assertThat(finished.stage()).isEqualTo(STAGE_A));
    }

    @Test
    void shouldRejectABackwardGateTransitionAtDefinitionTime() {
        assertThatThrownBy(() -> chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), null, false),
                stage(STAGE_B, PROMPT_B, Set.of(), gate(Set.of(STAGE_A), ChainedDefinition.InvalidGatePolicy.FAIL),
                        false)), Set.of(), budget(TOKEN_BUDGET)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("必须在当前阶段之后");
    }

    @Test
    void shouldStayOnceThenFailWhenTheGateOutputStaysInvalid() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), gate(Set.of(STAGE_B), ChainedDefinition.InvalidGatePolicy.STAY),
                        false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false)), Set.of(), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willReply("理解完成", USAGE)
                .willReply("坏输出一", USAGE)
                .willReply("再次理解完成", USAGE)
                .willReply("坏输出二", USAGE);
        Kernel kernel = kernel(definition, model);

        RunHandle handle = send(kernel);
        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.CALL_FAILED);
        assertThat(model.requests()).as("停留一次后再次无效，不再修复").hasSize(4);
        assertThat(telemetry.gateDecisions()).containsExactly("INVALID:0", "INVALID:1");
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == STAGE_STARTED
                && ((EntryPayload.StageStarted) entry.payload()).stage().equals(STAGE_A)).hasSize(1);
    }

    @Test
    void shouldRejectSkippingANonSkippableIntermediateStage() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), gate(Set.of(STAGE_C), ChainedDefinition.InvalidGatePolicy.FAIL),
                        false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false),
                stage(STAGE_C, PROMPT_C, Set.of(), null, false)), Set.of(), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willReply("理解完成", USAGE)
                .willReply(gateJson("SKIP", "直接进入结论", STAGE_C), USAGE)
                .willReply(gateJson("SKIP", "再次直接进入结论", STAGE_C), USAGE);
        Kernel kernel = kernel(definition, model);

        RunHandle handle = send(kernel);
        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.CALL_FAILED);
        assertThat(model.requests()).hasSize(3);
        assertThat(telemetry.invalidDecisions()).isEqualTo(2);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == STAGE_STARTED)
                .extracting(entry -> ((EntryPayload.StageStarted) entry.payload()).stage())
                .containsExactly(STAGE_A);
    }

    @Test
    void shouldRepairAnInvalidGateOutputOnce() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), gate(Set.of(STAGE_B), ChainedDefinition.InvalidGatePolicy.FAIL),
                        false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false)), Set.of(), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willReply("理解完成", USAGE)
                .willReply("这不是 JSON", USAGE)
                .willReply(gateJson("ADVANCE", "修复后推进", STAGE_B), USAGE)
                .willReply("收集完成", USAGE);
        Kernel kernel = kernel(definition, model);

        RunHandle handle = send(kernel);
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(4);
        assertThat(telemetry.invalidDecisions()).isEqualTo(1);
        assertThat(telemetry.gateDecisions()).containsExactly("INVALID:0", "ADVANCE:1");
    }

    @Test
    void shouldFailWhenTheGateIsStillInvalidAfterRepair() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), gate(Set.of(STAGE_B), ChainedDefinition.InvalidGatePolicy.FAIL),
                        false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false)), Set.of(), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willReply("理解完成", USAGE)
                .willReply("坏输出一", USAGE)
                .willReply("坏输出二", USAGE);
        Kernel kernel = kernel(definition, model);

        RunHandle handle = send(kernel);
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.FAILED);
        assertThat(store.run(handle.runId()).orElseThrow().finishCause()).isEqualTo(FinishCause.CALL_FAILED);
        assertThat(model.requests()).hasSize(3);
        assertThat(stageFinished(handle)).isEmpty();
    }

    @Test
    void shouldRejectAToolOutsideTheStageSubset() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of("echo"), null, false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false)), Set.of("echo", "write"), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(call("c1", "write")), USAGE)
                .willReply("阶段一完成", USAGE)
                .willReply("阶段二完成", USAGE);
        Kernel kernel = kernel(definition, model);

        RunHandle handle = send(kernel);
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).as("阶段工具子集之外的写工具不执行").isZero();
        assertThat(toolResults(handle)).singleElement().satisfies(result -> {
            assertThat(result.status()).isEqualTo(ToolStatus.FAILED);
            assertThat(result.content()).contains("不在智能体的白名单里");
        });
        assertThat(model.requests()).hasSize(3);
    }

    @Test
    void shouldCountGateUsageAgainstTheRunBudget() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), gate(Set.of(STAGE_B), ChainedDefinition.InvalidGatePolicy.FAIL),
                        false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false)), Set.of(),
                budget(TIGHT_TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willReply("理解完成", USAGE)
                .willReply(gateJson("STAY", "再来一轮"), USAGE);
        Kernel kernel = kernel(definition, model);

        RunHandle handle = send(kernel);
        executor.runAll();

        RunRecord finished = store.run(handle.runId()).orElseThrow();
        assertThat(finished.status()).isEqualTo(RunStatus.FAILED);
        assertThat(finished.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(finished.usage()).isEqualTo(new Usage(2, 2));
    }

    @Test
    void shouldCancelAtTheToolSafePointAndStopBeforeTheNextStage() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of("hook"), null, false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false)), Set.of("hook"), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(call("c1", "hook")), USAGE);
        Kernel kernel = kernel(definition, model);
        RunHandle handle = send(kernel);
        tools.onHook(() -> handle.cancel("用户取消"));

        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(telemetry.started()).containsExactly(STAGE_A);
        assertThat(model.requests()).as("取消后不再发起下一阶段模型调用").hasSize(1);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == STAGE_FINISHED).isEmpty();
    }

    @Test
    void shouldSuspendForApprovalAndResumeInsideTheCurrentStage() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of("write"), null, false)), Set.of("write"), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(call("c1", "write")), USAGE)
                .willReply("写完了", USAGE);
        Kernel kernel = kernel(definition, model);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(INPUT));

        executor.runAll();
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);
        assertThat(tools.calls()).isZero();

        ApprovalRecord pending = pending(handle);
        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "同意").applied()).isTrue();
        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord resumed = store.run(handle.runId()).orElseThrow();
        assertThat(resumed.status()).as("cause=%s, entries=%s", resumed.finishCause(),
                EntrySequences.describe(entries(handle))).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).as("批准后只执行一次").isEqualTo(1);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == RUN_RESUMED).hasSize(1);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == STAGE_STARTED
                && ((EntryPayload.StageStarted) entry.payload()).stage().equals(STAGE_A)).hasSize(1);
        assertThat(stageFinished(handle)).singleElement()
                .satisfies(finished -> assertThat(finished.transition()).isEqualTo("EXIT"));
    }

    @Test
    void shouldCancelAWaitingChainedRunWithoutExecutingTheTool() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of("write"), null, false)), Set.of("write"), budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(call("c1", "write")), USAGE);
        Kernel kernel = kernel(definition, model);
        RunHandle handle = send(kernel);

        executor.runAll();
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);

        assertThat(kernel.cancel(handle.runId(), "改主意")).isEqualTo(RunStatus.CANCELLED);
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(tools.calls()).as("等待中取消不执行写工具").isZero();
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == RUN_RESUMED).isEmpty();
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == STAGE_FINISHED).isEmpty();
    }

    @Test
    void shouldDiscardALateToolResultInsideTheCurrentStage() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of("graceful"), null, false)), Set.of("graceful"),
                budget(TOKEN_BUDGET));
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(call("c1", "graceful")), USAGE);
        Kernel kernel = kernel(definition, model);
        RunHandle handle = send(kernel);
        tools.onGraceful(() -> handle.cancel("阶段内取消"));

        executor.runAll();

        RunRecord cancelled = store.run(handle.runId()).orElseThrow();
        assertThat(cancelled.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(toolResults(handle)).singleElement().satisfies(result -> {
            assertThat(result.status()).isEqualTo(ToolStatus.CANCELLED);
            assertThat(result.content()).doesNotContain("late:");
        });
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == STAGE_FINISHED).isEmpty();
    }

    @Test
    void shouldTakeOverARequestLevelChainedPlanUsingOnlyTheStoredSnapshot() {
        ChainedDefinition plan = new ChainedDefinition(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), null, false),
                stage(STAGE_B, PROMPT_B, Set.of("write"), null, false)));
        AgentDefinition firstBase = chained(List.of(
                stage("base", PROMPT_C, Set.of(), null, false)), Set.of("write"), budget(TOKEN_BUDGET));
        ScriptedFakeModel firstModel = new ScriptedFakeModel()
                .willReply("理解完成", USAGE)
                .willCallTools(List.of(call("c1", "write")), USAGE);
        Kernel first = kernel(firstBase, firstModel);
        RunHandle handle = first.start(RunSpec.builder().agent(AGENT_KEY).caller(CALLER).input(INPUT)
                .plan(plan).build());

        executor.runAll();

        RunRecord waiting = store.run(handle.runId()).orElseThrow();
        assertThat(waiting.status()).isEqualTo(RunStatus.WAITING);
        ConfigSnapshotHash pinned = waiting.configHash();
        assertThat(pinned).isNotEqualTo(ConfigSnapshots.hash(firstBase));
        AgentDefinition otherBase = chained(List.of(
                stage("base", "另一个指令", Set.of(), null, false)), Set.of("write"), budget(TOKEN_BUDGET));
        ScriptedFakeModel secondModel = new ScriptedFakeModel().willReply("收集完成", USAGE);
        Kernel second = kernel(otherBase, secondModel);

        ApprovalRecord pending = pending(handle);
        assertThat(second.approvals().decide(handle.runId(), pending.callId(), CALLER, ApprovalStatus.APPROVED,
                "同意").applied()).isTrue();
        second.sweepQueuedRuns();
        executor.runAll();

        RunRecord recovered = store.run(handle.runId()).orElseThrow();
        assertThat(recovered.status()).as("cause=%s, entries=%s", recovered.finishCause(),
                EntrySequences.describe(store.entries(recovered.sessionId(), 0L))).isEqualTo(RunStatus.COMPLETED);
        assertThat(secondModel.requests()).as("只继续当前阶段的新回合").hasSize(1);
        assertThat(secondModel.requests().get(0).systemPrompt())
                .as("新实例即使注册了不同配置，也使用快照里钉住的阶段指令").contains(PROMPT_B);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == STAGE_STARTED
                && ((EntryPayload.StageStarted) entry.payload()).stage().equals(STAGE_A)).hasSize(1);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == STAGE_FINISHED
                && ((EntryPayload.StageFinished) entry.payload()).stage().equals(STAGE_A)).hasSize(1);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == RUN_RESUMED).hasSize(1);
    }

    @Test
    void shouldTakeOverFromTheNextStageWithoutRepeatingAFinishedStage() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), null, false),
                stage(STAGE_B, PROMPT_B, Set.of(), null, false),
                stage(STAGE_C, PROMPT_C, Set.of(), null, false)), Set.of(), budget(TOKEN_BUDGET));
        ConfigSnapshotHash hash = ConfigSnapshots.hash(definition);
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, INPUT, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING, CALLER, null, hash,
                INPUT, null, 2, 0, new Usage(2, 2), queued.createdAt(), null, null);
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, List.of(
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, NO_TURNS,
                        new EntryPayload.SessionCreated(AGENT_KEY))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, NO_TURNS,
                        new EntryPayload.RunStarted(hash))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, 1,
                        new EntryPayload.UserMessage(INPUT))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 4L, NO_TURNS,
                        STAGE_A, new EntryPayload.StageStarted(STAGE_A, Usage.NONE, clock.now()))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 5L, 1,
                        new EntryPayload.AssistantMessage("理解完成", USAGE))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 6L, NO_TURNS,
                        STAGE_A, new EntryPayload.StageFinished(STAGE_A, "ADVANCE", "阶段完成", USAGE,
                                clock.now(), STAGE_B))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 7L, NO_TURNS,
                        STAGE_B, new EntryPayload.StageStarted(STAGE_B, USAGE, clock.now()))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 8L, 2,
                        new EntryPayload.AssistantMessage("收集到一半", USAGE))),
                new ExecutionStore.UpdateRun(running)))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));
        ScriptedFakeModel model = new ScriptedFakeModel().willReply("收集完成", USAGE).willReply("结论完成", USAGE);
        Kernel kernel = kernel(definition, model);

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord recovered = store.run(queued.runId()).orElseThrow();
        List<Entry> recoveredEntries = store.entries(session.sessionId(), 0L);
        assertThat(recovered.status()).as("cause=%s, entries=%s", recovered.finishCause(),
                EntrySequences.describe(recoveredEntries)).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).as("只从当前阶段继续，不重跑已完成的阶段").hasSize(2);
        List<Entry> entries = store.entries(session.sessionId(), 0L);
        assertThat(entries).filteredOn(entry -> entry.type() == STAGE_STARTED
                && ((EntryPayload.StageStarted) entry.payload()).stage().equals(STAGE_A)).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.type() == STAGE_FINISHED
                && ((EntryPayload.StageFinished) entry.payload()).stage().equals(STAGE_A)).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.type() == RUN_RESUMED).hasSize(1);
    }

    @Test
    void shouldFailRecoveryWhenTheChainedConfigSnapshotIsMissing() {
        AgentDefinition definition = chained(List.of(
                stage(STAGE_A, PROMPT_A, Set.of(), null, false)), Set.of(), budget(TOKEN_BUDGET));
        ConfigSnapshotHash missing = new ConfigSnapshotHash("0123456789abcdef");
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, missing, INPUT, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING, CALLER, null,
                missing, INPUT, null, 1, 0, Usage.NONE, queued.createdAt(), null, null);
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, List.of(
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, NO_TURNS,
                        new EntryPayload.SessionCreated(AGENT_KEY))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, NO_TURNS,
                        new EntryPayload.RunStarted(missing))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, NO_TURNS,
                        STAGE_A, new EntryPayload.StageStarted(STAGE_A, Usage.NONE, clock.now()))),
                new ExecutionStore.UpdateRun(running)))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(definition, new ScriptedFakeModel());

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord failed = store.run(queued.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
    }

    private Kernel kernel(AgentDefinition definition, ModelPort model) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .telemetry(telemetry)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
    }

    private RunHandle send(Kernel kernel) {
        return kernel.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(INPUT));
    }

    private List<Entry> entries(RunHandle handle) {
        RunRecord run = store.run(handle.runId()).orElseThrow();
        return store.entries(run.sessionId(), 0L);
    }

    private List<EntryPayload.StageFinished> stageFinished(RunHandle handle) {
        List<EntryPayload.StageFinished> finished = new ArrayList<>();
        for (Entry entry : entries(handle)) {
            if (entry.payload() instanceof EntryPayload.StageFinished stage) {
                finished.add(stage);
            }
        }
        return finished;
    }

    private List<EntryPayload.StageStarted> stageStarted(RunHandle handle) {
        List<EntryPayload.StageStarted> started = new ArrayList<>();
        for (Entry entry : entries(handle)) {
            if (entry.payload() instanceof EntryPayload.StageStarted stage) {
                started.add(stage);
            }
        }
        return started;
    }

    private List<EntryPayload.ToolResult> toolResults(RunHandle handle) {
        List<EntryPayload.ToolResult> results = new ArrayList<>();
        for (Entry entry : entries(handle)) {
            if (entry.payload() instanceof EntryPayload.ToolResult result) {
                results.add(result);
            }
        }
        return results;
    }

    private ApprovalRecord pending(RunHandle handle) {
        return store.approvals(handle.runId()).stream()
                .filter(approval -> ApprovalStatus.PENDING.code().equals(approval.status()))
                .findFirst().orElseThrow();
    }

    private static ChainedDefinition.Stage stage(String name, String prompt, Set<String> stageTools,
            ChainedDefinition.Gate gate, boolean skippable) {
        return new ChainedDefinition.Stage(name, CHANNEL, prompt, stageTools, gate, skippable);
    }

    private static ChainedDefinition.Gate gate(Set<String> targets, ChainedDefinition.InvalidGatePolicy policy) {
        return new ChainedDefinition.Gate(GATE_INSTRUCTION, targets, policy);
    }

    private static AgentDefinition chained(List<ChainedDefinition.Stage> stages, Set<String> agentTools,
            Budget budget) {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools(agentTools.toArray(String[]::new))
                .mode(OrchestrationMode.CHAINED)
                .chained(new ChainedDefinition(stages))
                .budget(budget)
                .build();
    }

    private static Budget budget(long maxTokens) {
        return new Budget(MAX_TURNS, MAX_TOOL_CALLS, maxTokens, WALL_CLOCK);
    }

    private static String gateJson(String decision, String reason) {
        return "{\"decision\":\"" + decision + "\",\"reason\":\"" + reason + "\"}";
    }

    private static String gateJson(String decision, String reason, String target) {
        return "{\"decision\":\"" + decision + "\",\"reason\":\"" + reason + "\",\"targetStage\":\"" + target + "\"}";
    }

    private static ToolCall call(String callId, String toolName) {
        return new ToolCall(callId, toolName, ARGUMENTS);
    }

    /**
     * 记录阶段与门槛遥测的测试替身。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        private final List<String> started = new CopyOnWriteArrayList<>();
        private final List<String> finished = new CopyOnWriteArrayList<>();
        private final List<String> gates = new CopyOnWriteArrayList<>();
        private final List<String> invalid = new CopyOnWriteArrayList<>();

        /**
         * 记一次阶段开始。
         *
         * @param runId 运行标识
         * @param stage 阶段名
         */
        @Override
        public void stageStarted(RunId runId, String stage) {
            started.add(stage);
        }

        /**
         * 记一次阶段结束。
         *
         * @param runId      运行标识
         * @param stage      阶段名
         * @param transition 转移
         * @param reason     原因
         * @param usage      用量
         */
        @Override
        public void stageFinished(RunId runId, String stage, String transition, String reason, Usage usage) {
            finished.add(stage + ":" + transition);
        }

        /**
         * 记一次门槛决策。
         *
         * @param runId    运行标识
         * @param stage    阶段名
         * @param decision 决策或 INVALID
         * @param reason   原因
         * @param repairs  修复次数
         */
        @Override
        public void stageGateDecision(RunId runId, String stage, String decision, String reason, int repairs) {
            gates.add(decision + ":" + repairs);
            if ("INVALID".equals(decision)) {
                invalid.add(reason);
            }
        }

        List<String> started() {
            return List.copyOf(started);
        }

        List<String> finished() {
            return List.copyOf(finished);
        }

        List<String> gateDecisions() {
            return List.copyOf(gates);
        }

        int invalidDecisions() {
            return invalid.size();
        }
    }
}
