package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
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
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * DAG 节点预算与 Run 联合约束的端到端测试。
 *
 * 测试接缝说明：
 * 全部走门面，用内存存储、手动执行器、虚拟时钟、脚本化假模型与可编排假工具；并发场景用闩锁证明并行派发，
 * 接管场景直接把运行现场写进存储，再由另一个内核按过期租约接管。遥测记录器同时记录 Run 与节点预算耗尽事件，
 * 断言两种耗尽可以区分且闸门明确。
 *
 * @author liushuo
 * @date 2026/12/26
 */
@Timeout(30)
class DagNodeBudgetTest {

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
    private final DagOrchestrationTest.DagTools dagTools = new DagOrchestrationTest.DagTools();
    private final FakeTools tools = new FakeTools();
    private final BudgetTools budgetTools = new BudgetTools(clock);
    private final RecordingTelemetry telemetry = new RecordingTelemetry();
    private final AtomicInteger ruleCalls = new AtomicInteger();
    private volatile Duration ruleAdvance = Duration.ZERO;

    @Test
    void shouldIgnoreNodeBudgetWhenTheSwitchIsOff() {
        model.willReply("一", new Usage(10, 0));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, nodeBudget(1, 1, 1, WALL_CLOCK))));
        RunHandle handle = send(kernel(agent(definition, Set.of()), model, telemetry, false));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
        assertThat(telemetry.runBudgetEvents()).isEmpty();
    }

    @Test
    void shouldEnforceTheNodeBudgetOnlyWhenEnabled() {
        model.willReply("一", new Usage(10, 0));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, nodeBudget(1, 1, 1, WALL_CLOCK))));
        RunHandle handle = send(kernel(agent(definition, Set.of()), model, telemetry, true));

        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(telemetry.nodeBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.nodeId()).isEqualTo("a");
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(10L);
            assertThat(event.limit()).isEqualTo(1L);
        });
        assertThat(telemetry.runBudgetEvents()).isEmpty();
    }

    @Test
    void shouldAttributeNodeBudgetExhaustionBeforeRunBudget() {
        model.willReply("一", new Usage(10, 0));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, nodeBudget(MAX_TURNS, MAX_TOOL_CALLS, 5, WALL_CLOCK))));
        RunHandle handle = send(kernel(agent(definition, Set.of(), budget(100)), model, telemetry, true));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.FAILED);
        assertThat(store.run(handle.runId()).orElseThrow().finishCause())
                .isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(telemetry.nodeBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.nodeId()).isEqualTo("a");
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(10L);
            assertThat(event.limit()).isEqualTo(5L);
        });
        assertThat(telemetry.runBudgetEvents()).isEmpty();
    }

    @Test
    void shouldAttributeRunBudgetExhaustionWhenRunIsStricter() {
        model.willReply("一", new Usage(10, 0));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES,
                        nodeBudget(MAX_TURNS, MAX_TOOL_CALLS, 100, WALL_CLOCK))));
        RunHandle handle = send(kernel(agent(definition, Set.of(), budget(5)), model, telemetry, true));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.FAILED);
        assertThat(store.run(handle.runId()).orElseThrow().finishCause())
                .isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(telemetry.runBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(10L);
            assertThat(event.limit()).isEqualTo(5L);
        });
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
    }

    @Test
    void shouldInheritRunRemainingWhenNodeBudgetIsAbsent() {
        model.willReply("一", new Usage(6, 0)).willReply("二", new Usage(5, 0));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, null),
                modelNode("b", Map.of("a", TEXT), NO_RETRIES, null)), edge("a", "b"));
        RunHandle handle = send(kernel(agent(definition, Set.of(), budget(10)), model, telemetry, true));

        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(model.requests()).as("未配置节点预算时继承 Run 剩余，第二个节点仍按剩余额度派发").hasSize(2);
        assertThat(telemetry.runBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(11L);
            assertThat(event.limit()).isEqualTo(10L);
        });
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
    }

    @Test
    void shouldOnlyTightenTheRemainingRunBudget() {
        model.willReply("一", new Usage(6, 0)).willReply("二", new Usage(5, 0));
        Budget loose = nodeBudget(MAX_TURNS, MAX_TOOL_CALLS, 100, WALL_CLOCK);
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, loose),
                modelNode("b", Map.of("a", TEXT), NO_RETRIES, loose)), edge("a", "b"));
        RunHandle handle = send(kernel(agent(definition, Set.of(), budget(10)), model, telemetry, true));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.FAILED);
        assertThat(store.run(handle.runId()).orElseThrow().finishCause())
                .isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(telemetry.runBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(11L);
            assertThat(event.limit()).isEqualTo(10L);
        });
        assertThat(telemetry.nodeBudgetEvents()).as("宽松的节点预算不能放大 Run 剩余额度").isEmpty();
    }

    @Test
    void shouldCoverBelowEqualAndAboveTheNodeTokenLimit() {
        model.willReply("一", new Usage(5, 0)).willReply("二", new Usage(4, 0))
                .willReply("三", new Usage(6, 0));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES,
                        nodeBudget(MAX_TURNS, MAX_TOOL_CALLS, 5, WALL_CLOCK))));
        Kernel kernel = kernel(agent(definition, Set.of(), budget(100)), model, telemetry, true);

        RunHandle equal = send(kernel);
        executor.runAll();
        assertThat(status(equal)).as("等于节点上限允许完成").isEqualTo(RunStatus.COMPLETED);

        RunHandle below = send(kernel);
        executor.runAll();
        assertThat(status(below)).as("低于节点上限允许完成").isEqualTo(RunStatus.COMPLETED);

        RunHandle above = send(kernel);
        executor.runAll();
        assertThat(status(above)).as("高于节点上限以预算耗尽结束").isEqualTo(RunStatus.FAILED);
        assertThat(store.run(above.runId()).orElseThrow().finishCause())
                .isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(telemetry.nodeBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(6L);
            assertThat(event.limit()).isEqualTo(5L);
        });
    }

    @Test
    void shouldCoverEqualAndAboveTheRunTokenLimit() {
        model.willReply("一", new Usage(10, 0)).willReply("二", new Usage(11, 0));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES,
                        nodeBudget(MAX_TURNS, MAX_TOOL_CALLS, 100, WALL_CLOCK))));
        Kernel kernel = kernel(agent(definition, Set.of(), budget(10)), model, telemetry, true);

        RunHandle equal = send(kernel);
        executor.runAll();
        assertThat(status(equal)).as("等于 Run 上限允许完成").isEqualTo(RunStatus.COMPLETED);

        RunHandle above = send(kernel);
        executor.runAll();
        assertThat(status(above)).isEqualTo(RunStatus.FAILED);
        assertThat(telemetry.runBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(11L);
            assertThat(event.limit()).isEqualTo(10L);
        });
    }

    @Test
    void shouldIgnoreNonApplicableDimensionsOnRuleNodes() {
        DagDefinition definition = dag(List.of(
                ruleNode("rule", "flakyRule", Map.of(GOAL, TEXT), 1,
                        nodeBudget(1, 1, 1, WALL_CLOCK))));
        RunHandle handle = send(kernel(agent(definition, Set.of()), model, telemetry, true));

        executor.runAll();

        assertThat(status(handle)).as("规则节点不消耗轮次、工具次数与 token，重试不被误判耗尽")
                .isEqualTo(RunStatus.COMPLETED);
        assertThat(ruleCalls).hasValue(2);
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
    }

    @Test
    void shouldIgnoreNonApplicableDimensionsOnToolNodes() {
        DagDefinition definition = dag(List.of(
                toolNode("tool", "flaky", Map.of(GOAL, TEXT), false, 1,
                        nodeBudget(1, 2, 1, WALL_CLOCK))));
        RunHandle handle = send(kernel(agent(definition, defaultTools()), model, telemetry, true));

        executor.runAll();

        assertThat(status(handle)).as("工具节点不消耗轮次与 token，小上限不应误判耗尽").isEqualTo(RunStatus.COMPLETED);
        assertThat(dagTools.flakyCalls()).isEqualTo(2);
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
    }

    @Test
    void shouldIgnoreNonApplicableDimensionsOnModelNodes() {
        model.willFail(ModelErrorCategory.TIMEOUT).willReply("完成", new Usage(1, 1));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), 1,
                        nodeBudget(1, 1, 1000, WALL_CLOCK))));
        RunHandle handle = send(kernel(agent(definition, Set.of()), model, telemetry, true));

        executor.runAll();

        assertThat(status(handle)).as("模型节点不消耗工具次数与轮次，失败重试不应误判耗尽")
                .isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(2);
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
    }

    @Test
    void shouldApplyTheToolCallLimitToToolNodes() {
        DagDefinition definition = dag(List.of(
                toolNode("tool", "flaky", Map.of(GOAL, TEXT), false, 1,
                        nodeBudget(1, 1, 100, WALL_CLOCK))));
        RunHandle handle = send(kernel(agent(definition, defaultTools()), model, telemetry, true));

        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(dagTools.flakyCalls()).as("节点工具次数上限阻止第二次尝试").isEqualTo(1);
        assertThat(telemetry.nodeBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.nodeId()).isEqualTo("tool");
            assertThat(event.gate()).isEqualTo(BudgetGate.TOOL_CALLS);
            assertThat(event.used()).isEqualTo(1L);
            assertThat(event.limit()).isEqualTo(1L);
        });
    }

    @Test
    void shouldAllowToolNodeUsageAtTheToolCallLimit() {
        DagDefinition definition = dag(List.of(
                toolNode("tool", "echoish", Map.of(GOAL, TEXT), false, NO_RETRIES,
                        nodeBudget(1, 1, 100, WALL_CLOCK))));
        RunHandle handle = send(kernel(agent(definition, defaultTools()), model, telemetry, true));

        executor.runAll();

        assertThat(status(handle)).as("等于工具次数上限允许完成").isEqualTo(RunStatus.COMPLETED);
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
    }

    @Test
    void shouldAttributeRunToolCallExhaustionWhenNodeBudgetIsLooser() {
        DagDefinition definition = dag(List.of(
                toolNode("a", "echoish", Map.of(GOAL, TEXT), false, NO_RETRIES,
                        nodeBudget(1, 100, 100, WALL_CLOCK)),
                toolNode("b", "echoish", Map.of(GOAL, TEXT), false, NO_RETRIES,
                        nodeBudget(1, 100, 100, WALL_CLOCK))));
        RunHandle handle = send(kernel(agent(definition, defaultTools(),
                new Budget(MAX_TURNS, 1, TOKEN_BUDGET, WALL_CLOCK)), model, telemetry, true));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.FAILED);
        assertThat(store.run(handle.runId()).orElseThrow().finishCause())
                .isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(telemetry.runBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TOOL_CALLS);
            assertThat(event.used()).isEqualTo(1L);
            assertThat(event.limit()).isEqualTo(1L);
        });
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
    }

    @Test
    void shouldCoverBelowEqualAndAboveTheNodeWallClockLimit() {
        DagDefinition definition = dag(List.of(
                ruleNode("rule", "clockAdvance", Map.of(GOAL, TEXT), NO_RETRIES,
                        nodeBudget(1, 1, 1, Duration.ofSeconds(1)))));
        Kernel kernel = kernel(agent(definition, Set.of()), model, telemetry, true);

        ruleAdvance = Duration.ofMillis(500);
        RunHandle below = send(kernel);
        executor.runAll();
        assertThat(status(below)).as("低于节点墙钟上限允许完成").isEqualTo(RunStatus.COMPLETED);

        ruleAdvance = Duration.ofSeconds(1);
        RunHandle equal = send(kernel);
        executor.runAll();
        assertThat(status(equal)).as("等于节点墙钟上限允许完成").isEqualTo(RunStatus.COMPLETED);

        ruleAdvance = Duration.ofSeconds(2);
        RunHandle above = send(kernel);
        executor.runAll();
        assertThat(status(above)).isEqualTo(RunStatus.FAILED);
        assertThat(store.run(above.runId()).orElseThrow().finishCause())
                .isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(telemetry.nodeBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.nodeId()).isEqualTo("rule");
            assertThat(event.gate()).isEqualTo(BudgetGate.WALL_CLOCK);
            assertThat(event.used()).isEqualTo(2000L);
            assertThat(event.limit()).isEqualTo(1000L);
        });
    }

    @Test
    void shouldAttributeRunWallClockWhenItIsStricter() {
        DagDefinition definition = dag(List.of(
                ruleNode("rule", "clockAdvance", Map.of(GOAL, TEXT), NO_RETRIES,
                        nodeBudget(1, 1, 1, Duration.ofMinutes(5)))));
        ruleAdvance = Duration.ofSeconds(2);
        RunHandle handle = send(kernel(agent(definition, Set.of(),
                new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, Duration.ofSeconds(1))), model, telemetry, true));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.FAILED);
        assertThat(telemetry.runBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.WALL_CLOCK);
            assertThat(event.used()).isGreaterThanOrEqualTo(2000L);
            assertThat(event.limit()).isEqualTo(1000L);
        });
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
    }

    @Test
    void shouldApplyTheWallClockLimitToToolNodes() {
        budgetTools.advance = Duration.ofSeconds(2);
        DagDefinition definition = dag(List.of(
                toolNode("tool", "advanceClock", Map.of(GOAL, TEXT), false, NO_RETRIES,
                        nodeBudget(1, 1, 1, Duration.ofSeconds(1)))));
        RunHandle handle = send(kernel(agent(definition, Set.of("advanceClock")), model, telemetry, true));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.FAILED);
        assertThat(store.run(handle.runId()).orElseThrow().finishCause())
                .isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(telemetry.nodeBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.nodeId()).isEqualTo("tool");
            assertThat(event.gate()).isEqualTo(BudgetGate.WALL_CLOCK);
            assertThat(event.used()).isEqualTo(2000L);
            assertThat(event.limit()).isEqualTo(1000L);
        });
    }

    @Test
    void shouldApplyTheWallClockLimitToModelNodes() {
        ParallelModel clockModel = new ParallelModel(clock, new Usage(1, 1), 1, Duration.ofSeconds(2));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES,
                        nodeBudget(1, 1, 100, Duration.ofSeconds(1)))));
        RunHandle handle = send(kernel(agent(definition, Set.of()), clockModel, telemetry, true));

        executor.runAll();

        assertThat(status(handle)).isEqualTo(RunStatus.FAILED);
        assertThat(store.run(handle.runId()).orElseThrow().finishCause())
                .isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(telemetry.nodeBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.nodeId()).isEqualTo("a");
            assertThat(event.gate()).isEqualTo(BudgetGate.WALL_CLOCK);
            assertThat(event.used()).isEqualTo(2000L);
            assertThat(event.limit()).isEqualTo(1000L);
        });
    }

    @Test
    void shouldReserveTurnsAcrossParallelReadOnlyNodes() {
        DagDefinition definition = dag(List.of(
                toolNode("left", "echoish", Map.of(GOAL, TEXT), false, NO_RETRIES, null),
                toolNode("right", "echoish", Map.of(GOAL, TEXT), false, NO_RETRIES, null)));
        RunHandle handle = send(kernel(agent(definition, defaultTools(),
                new Budget(1, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK)), model, telemetry, true));

        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(failed.turnCount()).as("并发分支合计回合数不超 Run 上限").isEqualTo(1);
        assertThat(nodeStarted(handle)).as("只派发一个节点，另一分支不重复花费同一份剩余回合").hasSize(1);
        assertThat(telemetry.runBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TURNS);
            assertThat(event.used()).isEqualTo(1L);
            assertThat(event.limit()).isEqualTo(1L);
        });
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
    }

    @Test
    void shouldReserveTokensAcrossParallelModelNodes() {
        ParallelModel parallel = new ParallelModel(clock, new Usage(5, 0), 2, Duration.ZERO);
        Budget nodeLimit = nodeBudget(MAX_TURNS, MAX_TOOL_CALLS, 5, WALL_CLOCK);
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, nodeLimit),
                modelNode("b", Map.of(GOAL, TEXT), NO_RETRIES, nodeLimit),
                modelNode("c", Map.of(GOAL, TEXT), NO_RETRIES, nodeLimit)));
        RunHandle handle = send(kernel(agent(definition, Set.of(), budget(10)), parallel, telemetry, true));

        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(parallel.requests()).as("只剩一份额度，第三个分支不派发").hasSize(2);
        assertThat(parallel.maxConcurrency()).isEqualTo(2);
        assertThat(totalTokens(failed.usage())).as("实际消耗不超 Run 上限").isLessThanOrEqualTo(10L);
        assertThat(telemetry.runBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(10L);
            assertThat(event.limit()).isEqualTo(10L);
        });
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
    }

    @Test
    void shouldRunParallelModelNodesWithinTheRemainingRunBudget() {
        ParallelModel parallel = new ParallelModel(clock, new Usage(5, 0), 2, Duration.ZERO);
        Budget nodeLimit = nodeBudget(MAX_TURNS, MAX_TOOL_CALLS, 5, WALL_CLOCK);
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, nodeLimit),
                modelNode("b", Map.of(GOAL, TEXT), NO_RETRIES, nodeLimit)));
        RunHandle handle = send(kernel(agent(definition, Set.of(), budget(10)), parallel, telemetry, true));

        executor.runAll();

        RunRecord completed = store.run(handle.runId()).orElseThrow();
        assertThat(completed.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(parallel.requests()).hasSize(2);
        assertThat(parallel.maxConcurrency()).as("两个分支在剩余额度内并行执行").isEqualTo(2);
        assertThat(totalTokens(completed.usage())).isEqualTo(10L);
    }

    @Test
    void shouldKeepRunUsageAcrossApprovalWait() {
        model.willReply("一", new Usage(6, 0)).willReply("二", new Usage(5, 0));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, null),
                toolNode("w", "write", Map.of("a", TEXT), true, NO_RETRIES,
                        nodeBudget(1, 1, 100, WALL_CLOCK)),
                modelNode("c", Map.of("w", TEXT), NO_RETRIES, null)),
                edge("a", "w"), edge("w", "c"));
        Kernel kernel = kernel(agent(definition, defaultTools(), budget(10)), model, telemetry, true);
        RunHandle handle = send(kernel);
        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.WAITING);

        approve(kernel, handle, "w");
        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(tools.calls()).isEqualTo(1);
        assertThat(totalTokens(failed.usage())).as("审批等待后已用量不复位").isEqualTo(11L);
        assertThat(telemetry.runBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(11L);
            assertThat(event.limit()).isEqualTo(10L);
        });
    }

    @Test
    void shouldKeepRunWallClockAcrossApprovalWait() {
        model.willReply("一", new Usage(1, 1));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, null),
                toolNode("w", "write", Map.of("a", TEXT), true, NO_RETRIES, null)),
                edge("a", "w"));
        Kernel kernel = kernel(agent(definition, defaultTools(),
                new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, Duration.ofMinutes(1))), model, telemetry, true);
        RunHandle handle = send(kernel);
        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.WAITING);

        clock.advance(Duration.ofMinutes(2));
        approve(kernel, handle, "w");
        executor.runAll();

        RunRecord failed = store.run(handle.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(tools.calls()).as("Run 墙钟含审批等待，恢复后不再执行写节点").isZero();
        assertThat(telemetry.runBudgetEvents()).singleElement()
                .satisfies(event -> assertThat(event.gate()).isEqualTo(BudgetGate.WALL_CLOCK));
    }

    @Test
    void shouldStartNodeWallClockAfterApprovalWait() {
        DagDefinition definition = dag(List.of(
                toolNode("w", "write", Map.of(GOAL, TEXT), true, NO_RETRIES,
                        nodeBudget(1, 1, 100, Duration.ofSeconds(1)))));
        Kernel kernel = kernel(agent(definition, defaultTools(),
                new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, Duration.ofMinutes(10))), model, telemetry, true);
        RunHandle handle = send(kernel);
        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.WAITING);

        clock.advance(Duration.ofMinutes(2));
        approve(kernel, handle, "w");
        executor.runAll();

        assertThat(status(handle)).as("节点墙钟从 node.started 起算，不含审批等待").isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).isEqualTo(1);
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
    }

    @Test
    void shouldKeepUsageAcrossCancel() {
        model.willReply("一", new Usage(6, 0));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, null),
                toolNode("w", "write", Map.of("a", TEXT), true, NO_RETRIES, null)),
                edge("a", "w"));
        Kernel kernel = kernel(agent(definition, defaultTools(), budget(10)), model, telemetry, true);
        RunHandle handle = send(kernel);
        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.WAITING);

        handle.cancel("用户取消");

        RunRecord cancelled = store.run(handle.runId()).orElseThrow();
        assertThat(cancelled.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(totalTokens(cancelled.usage())).as("取消后已用量不复位").isEqualTo(6L);
        assertThat(tools.calls()).isZero();
        assertThat(nodeFinished(handle)).filteredOn(finished -> finished.nodeId().equals("a"))
                .singleElement().satisfies(finished -> assertThat(finished.status()).isEqualTo(ToolStatus.SUCCEEDED));
    }

    @Test
    void shouldSkipCompletedNodesAndKeepRunUsageAfterTakeover() {
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES,
                        nodeBudget(MAX_TURNS, MAX_TOOL_CALLS, 10, WALL_CLOCK)),
                modelNode("b", Map.of("a", TEXT), NO_RETRIES, null)), edge("a", "b"));
        AgentDefinition agent = agent(definition, Set.of(), budget(10));
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent);
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, INPUT, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING, CALLER, null,
                hash, INPUT, null, 1, 0, new Usage(6, 0), queued.createdAt(), null, null);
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
                        new EntryPayload.NodeFinished("a", ToolStatus.SUCCEEDED, OUT, "node:a", "一",
                                new Usage(6, 0), "", clock.now()))),
                new ExecutionStore.UpdateRun(running)))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));
        ScriptedFakeModel replay = new ScriptedFakeModel().willReply("二", new Usage(5, 0));
        Kernel kernel = kernel(agent, replay, telemetry, true);

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord failed = store.run(queued.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(replay.requests()).as("已完成节点 a 不重跑，只执行 b").hasSize(1);
        assertThat(entries(session.sessionId(), queued.runId()))
                .filteredOn(entry -> entry.type() == EntryType.NODE_STARTED
                        && ((EntryPayload.NodeStarted) entry.payload()).nodeId().equals("a"))
                .hasSize(1);
        assertThat(totalTokens(failed.usage())).as("接管后 Run 已用量不复位").isEqualTo(11L);
        assertThat(telemetry.runBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(11L);
            assertThat(event.limit()).isEqualTo(10L);
        });
    }

    @Test
    void shouldRestoreNodeUsageAfterTakeover() {
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), 1,
                        nodeBudget(MAX_TURNS, MAX_TOOL_CALLS, 5, WALL_CLOCK))));
        AgentDefinition agent = agent(definition, Set.of(), budget(10));
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent);
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, INPUT, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING, CALLER, null,
                hash, INPUT, null, 1, 0, new Usage(4, 0), queued.createdAt(), null, null);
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
                        new EntryPayload.NodeFinished("a", ToolStatus.FAILED, OUT, "node:a", "",
                                new Usage(4, 0), "第一次失败", clock.now()))),
                new ExecutionStore.UpdateRun(running)))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));
        ScriptedFakeModel replay = new ScriptedFakeModel().willReply("二", new Usage(2, 0));
        Kernel kernel = kernel(agent, replay, telemetry, true);

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord failed = store.run(queued.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(replay.requests()).hasSize(1);
        assertThat(telemetry.nodeBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.nodeId()).isEqualTo("a");
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).as("节点已用量从条目恢复，重试后累计").isEqualTo(6L);
            assertThat(event.limit()).isEqualTo(5L);
        });
    }

    @Test
    void shouldReportNodeBudgetExceededByAFinishedNodeAfterTakeover() {
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES,
                        nodeBudget(MAX_TURNS, MAX_TOOL_CALLS, 5, WALL_CLOCK)),
                modelNode("b", Map.of("a", TEXT), NO_RETRIES, null)), edge("a", "b"));
        AgentDefinition agent = agent(definition, Set.of(), budget(100));
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent);
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, INPUT, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING, CALLER, null,
                hash, INPUT, null, 1, 1, new Usage(6, 0), queued.createdAt(), null, null);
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
                        new EntryPayload.NodeFinished("a", ToolStatus.SUCCEEDED, OUT, "node:a", "一",
                                new Usage(6, 0), "", clock.now()))),
                new ExecutionStore.UpdateRun(running)))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));
        ScriptedFakeModel replay = new ScriptedFakeModel();
        Kernel kernel = kernel(agent, replay, telemetry, true);

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord failed = store.run(queued.runId()).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(replay.requests()).as("接管时补上已完成节点超限的判定，不再派发后续节点").isEmpty();
        assertThat(telemetry.nodeBudgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.nodeId()).isEqualTo("a");
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(6L);
            assertThat(event.limit()).isEqualTo(5L);
        });
        assertThat(telemetry.runBudgetEvents()).isEmpty();
    }

    @Test
    void shouldNotDuplicateApprovalOrWriteAfterRecovery() {
        model.willReply("一", new Usage(1, 1));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, null),
                toolNode("w", "write", Map.of("a", TEXT), true, NO_RETRIES,
                        nodeBudget(1, 1, 100, WALL_CLOCK))),
                edge("a", "w"));
        AgentDefinition agent = agent(definition, defaultTools());
        Kernel first = kernel(agent, model, telemetry, true);
        RunHandle handle = send(first);
        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.WAITING);
        assertThat(store.approvals(handle.runId())).hasSize(1);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == EntryType.APPROVAL_REQUESTED).hasSize(1);
        assertThat(tools.calls()).isZero();

        ScriptedFakeModel replay = new ScriptedFakeModel();
        Kernel second = kernel(agent, replay, telemetry, true);
        approve(second, handle, "w");
        executor.runAll();

        RunRecord completed = store.run(handle.runId()).orElseThrow();
        assertThat(completed.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(replay.requests()).as("已完成节点不重跑").isEmpty();
        assertThat(store.approvals(handle.runId())).as("恢复不产生重复审批").hasSize(1);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == EntryType.APPROVAL_REQUESTED).hasSize(1);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == EntryType.APPROVAL_DECIDED).hasSize(1);
        assertThat(entries(handle)).filteredOn(entry -> entry.type() == EntryType.NODE_FINISHED
                && ((EntryPayload.NodeFinished) entry.payload()).nodeId().equals("w")).hasSize(1);
        assertThat(tools.calls()).as("写业务只执行一次").isEqualTo(1);
    }

    @Test
    void shouldKeepRejectedWriteNodeWithoutFalseBudgetExhaustion() {
        model.willReply("一", new Usage(1, 1));
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), NO_RETRIES, null),
                toolNode("w", "write", Map.of("a", TEXT), true, NO_RETRIES,
                        nodeBudget(1, 1, 1, Duration.ofSeconds(1)))),
                edge("a", "w"));
        Kernel kernel = kernel(agent(definition, defaultTools()), model, telemetry, true);
        RunHandle handle = send(kernel);
        executor.runAll();
        assertThat(status(handle)).isEqualTo(RunStatus.WAITING);

        decide(kernel, handle, "w", ApprovalStatus.REJECTED);
        executor.runAll();

        RunRecord finished = store.run(handle.runId()).orElseThrow();
        assertThat(finished.status()).isEqualTo(RunStatus.FAILED);
        assertThat(finished.finishCause()).as("拒绝的写节点按拒绝结束，不误判预算耗尽")
                .isEqualTo(FinishCause.REJECTED);
        assertThat(tools.calls()).as("被拒绝的写业务不执行").isZero();
        assertThat(telemetry.nodeBudgetEvents()).isEmpty();
        assertThat(telemetry.runBudgetEvents()).isEmpty();
    }

    @Test
    void shouldRoundTripNodeBudgetThroughConfigSnapshot() {
        DagDefinition definition = dag(List.of(
                modelNode("a", Map.of(GOAL, TEXT), 1, nodeBudget(3, 4, 50, Duration.ofSeconds(9)))));
        AgentDefinition agent = agent(definition, Set.of());
        ConfigSnapshot snapshot = ConfigSnapshots.snapshot(agent, List.of(), Map.of());

        AgentDefinition decoded = ConfigSnapshots.definition(snapshot);

        assertThat(decoded.dag()).isEqualTo(definition);
        assertThat(decoded.dag().nodes().get(0).budget()).isEqualTo(nodeBudget(3, 4, 50, Duration.ofSeconds(9)));
        assertThat(ConfigSnapshots.hash(decoded)).isEqualTo(ConfigSnapshots.hash(agent));
    }

    private Kernel kernel(AgentDefinition definition, ModelPort port, RunTelemetry telemetry, boolean nodeBudget) {
        Kernel.Builder builder = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(dagTools, tools, budgetTools)
                .model(CHANNEL, port)
                .agent(definition)
                .dagNodeBudgetEnabled(nodeBudget)
                .dagPredicate("clockAdvance", input -> {
                    clock.advance(ruleAdvance);
                    return true;
                })
                .dagPredicate("flakyRule", input -> {
                    if (ruleCalls.incrementAndGet() == 1) {
                        throw new IllegalStateException("规则第一次失败");
                    }
                    return true;
                });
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
        assertThat(kernel.approvals().decide(handle.runId(), pending.callId(), CALLER, status, "裁决").applied())
                .isTrue();
        kernel.sweepQueuedRuns();
    }

    private List<Entry> entries(RunHandle handle) {
        RunRecord run = store.run(handle.runId()).orElseThrow();
        return entries(run.sessionId(), run.runId());
    }

    private List<Entry> entries(io.github.ggbnffj.holdfast.port.SessionId sessionId, RunId runId) {
        List<Entry> entries = new ArrayList<>();
        for (Entry entry : store.entries(sessionId, 0L)) {
            if (entry.runId().equals(runId)) {
                entries.add(entry);
            }
        }
        return entries;
    }

    private List<Entry> nodeStarted(RunHandle handle) {
        return entries(handle).stream().filter(entry -> entry.type() == EntryType.NODE_STARTED).toList();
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

    private static long totalTokens(Usage usage) {
        return (long) usage.inputTokens() + usage.outputTokens();
    }

    private static Set<String> defaultTools() {
        return Set.of("echoish", "flaky", "write");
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

    private static Budget nodeBudget(int maxTurns, int maxToolCalls, long maxTokens, Duration maxWallClock) {
        return new Budget(maxTurns, maxToolCalls, maxTokens, maxWallClock);
    }

    private static DagDefinition dag(List<DagDefinition.Node> nodes, DagDefinition.Edge... edges) {
        return new DagDefinition(nodes, List.of(edges));
    }

    private static DagDefinition.Edge edge(String from, String to) {
        return new DagDefinition.Edge(from, to);
    }

    private static DagDefinition.Node modelNode(String id, Map<String, String> inputs, int retries, Budget budget) {
        return new DagDefinition.Node(id, DagDefinition.NodeType.MODEL, CHANNEL, inputs, OUT, false, null, retries,
                budget);
    }

    private static DagDefinition.Node toolNode(String id, String tool, Map<String, String> inputs, boolean write,
            int retries, Budget budget) {
        return new DagDefinition.Node(id, DagDefinition.NodeType.TOOL, tool, inputs, OUT, write, null, retries,
                budget);
    }

    private static DagDefinition.Node ruleNode(String id, String predicate, Map<String, String> inputs, int retries,
            Budget budget) {
        return new DagDefinition.Node(id, DagDefinition.NodeType.RULE, predicate, inputs, OUT, false, null, retries,
                budget);
    }

    /**
     * 推进虚拟时钟的工具，用来验证工具节点的墙钟上限。
     */
    public static final class BudgetTools {

        /** 虚拟时钟。 */
        private final VirtualClock clock;

        /** 每次调用推进的时长。 */
        private volatile Duration advance = Duration.ZERO;

        /**
         * 用虚拟时钟构造。
         *
         * @param clock 虚拟时钟
         */
        BudgetTools(VirtualClock clock) {
            this.clock = clock;
        }

        /**
         * 推进虚拟时钟并返回结果。
         *
         * @param text 文本
         * @return 带前缀的文本
         */
        @AgentTool(name = "advanceClock", description = "推进虚拟时钟")
        public String advanceClock(@ToolParam(value = "文本", name = "text") String text) {
            clock.advance(advance);
            return "advanced:" + text;
        }
    }

    /**
     * 可制造并发与推进时钟的模型替身。
     */
    private static final class ParallelModel implements ModelPort {

        private final VirtualClock clock;
        private final Usage usage;
        private final int expectedConcurrency;
        private final Duration advance;
        private final CountDownLatch entered;
        private final AtomicInteger current = new AtomicInteger();
        private final AtomicInteger max = new AtomicInteger();
        private final List<ModelRequest> requests = new CopyOnWriteArrayList<>();

        ParallelModel(VirtualClock clock, Usage usage, int expectedConcurrency, Duration advance) {
            this.clock = clock;
            this.usage = usage;
            this.expectedConcurrency = expectedConcurrency;
            this.advance = advance;
            this.entered = new CountDownLatch(Math.max(1, expectedConcurrency));
        }

        /**
         * 发出一次模型调用，按预期并发数用闩锁住直到另一个分支也进入，再推进虚拟时钟并返回用量。
         *
         * @param request 模型请求
         * @return 模型流
         */
        @Override
        public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
            requests.add(request);
            return subscriber -> subscriber.onSubscribe(new Flow.Subscription() {

                /** 是否已经处理过本次订阅。 */
                private boolean done;

                /**
                 * 在首次请求时产出回复；订阅取消后不再产出。
                 *
                 * @param count 请求的条目数
                 */
                @Override
                public void request(long count) {
                    if (done) {
                        return;
                    }
                    done = true;
                    int concurrent = current.incrementAndGet();
                    max.accumulateAndGet(concurrent, Math::max);
                    try {
                        if (expectedConcurrency > 1) {
                            entered.countDown();
                            entered.await(2L, TimeUnit.SECONDS);
                        }
                        if (!advance.isZero()) {
                            clock.advance(advance);
                        }
                        subscriber.onNext(new ModelChunk.TextDelta("ok"));
                        subscriber.onNext(new ModelChunk.Completed(usage));
                        subscriber.onComplete();
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                        subscriber.onError(new IllegalStateException("模型等待被中断", exception));
                    } finally {
                        current.decrementAndGet();
                    }
                }

                /**
                 * 订阅被取消，后续请求不再产出。
                 */
                @Override
                public void cancel() {
                    done = true;
                }
            });
        }

        List<ModelRequest> requests() {
            return List.copyOf(requests);
        }

        int maxConcurrency() {
            return max.get();
        }
    }

    /**
     * 记录 Run 预算与节点预算耗尽事件的遥测替身。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        private final List<RunBudgetEvent> runBudgets = new CopyOnWriteArrayList<>();
        private final List<NodeBudgetEvent> nodeBudgets = new CopyOnWriteArrayList<>();

        /**
         * 记下一次整次运行的预算耗尽。
         *
         * @param runId 运行标识
         * @param gate  预算闸
         * @param used  已使用量
         * @param limit 上限
         */
        @Override
        public void budgetExhausted(RunId runId, BudgetGate gate, long used, long limit) {
            runBudgets.add(new RunBudgetEvent(gate, used, limit));
        }

        /**
         * 记下一次 DAG 节点的预算耗尽。
         *
         * @param runId  运行标识
         * @param nodeId 触发节点标识
         * @param gate   预算闸
         * @param used   节点已使用量
         * @param limit  节点上限
         */
        @Override
        public void nodeBudgetExhausted(RunId runId, String nodeId, BudgetGate gate, long used, long limit) {
            nodeBudgets.add(new NodeBudgetEvent(nodeId, gate, used, limit));
        }

        List<RunBudgetEvent> runBudgetEvents() {
            return List.copyOf(runBudgets);
        }

        List<NodeBudgetEvent> nodeBudgetEvents() {
            return List.copyOf(nodeBudgets);
        }
    }

    /**
     * 一次整次运行预算耗尽事件的记录。
     *
     * @param gate  预算闸
     * @param used  已使用量
     * @param limit 上限
     */
    private record RunBudgetEvent(BudgetGate gate, long used, long limit) {
    }

    /**
     * 一次 DAG 节点预算耗尽事件的记录。
     *
     * @param nodeId 触发节点标识
     * @param gate   预算闸
     * @param used   节点已使用量
     * @param limit  节点上限
     */
    private record NodeBudgetEvent(String nodeId, BudgetGate gate, long used, long limit) {
    }
}
