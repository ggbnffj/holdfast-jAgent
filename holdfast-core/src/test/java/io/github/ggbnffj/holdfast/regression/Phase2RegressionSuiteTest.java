package io.github.ggbnffj.holdfast.regression;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.DagPredicateInput;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.internal.runtime.OperationsFacade;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.internal.state.Run;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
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
import io.github.ggbnffj.holdfast.testing.FenceRejectingStore;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static io.github.ggbnffj.holdfast.port.EntryType.APPROVAL_DECIDED;
import static io.github.ggbnffj.holdfast.port.EntryType.APPROVAL_REQUESTED;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.NODE_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.NODE_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_RESUMED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_CALL;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_RESULT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 二期回归套件：把回归清单、一期既有能力与 MUSE 脱敏案例放在同一条可重复的接缝上。
 *
 * 测试接缝说明：
 * 用门面驱动运行，模型、工具、时钟与存储都是测试替身：脚本化假模型、可编排假工具、虚拟时钟与内存存储。
 * 不访问真实模型，不执行真实写工具，不靠真实时延。每个用例的脚本由固定种子派生，失败信息带上种子与用例标识，
 * 用同一个种子重跑即可复现。整个套件标记 slow，常规套件不跑，CI 的 Slow tests 作业（push/PR 触发）用 -Pslow 运行。
 *
 * @author liushuo
 * @date 2026/12/09
 */
@Tag("slow")
@Timeout(120)
class Phase2RegressionSuiteTest {

    /** 智能体键。 */
    private static final String AGENT_KEY = "assistant";

    /** 调用者标识，也是默认审批策略允许的审批人。 */
    private static final String CALLER = "alice";

    /** 模型渠道。 */
    private static final String CHANNEL = "default";

    /** 用户问题。 */
    private static final String QUESTION = "回归问题";

    /** 取消后立即发出的第二个问题。 */
    private static final String SECOND_QUESTION = "取消后的新问题";

    /** 一次运行的墙钟时限。 */
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);

    /** 租约时长。 */
    private static final Duration LEASE = Duration.ofSeconds(30);

    /** 巡检周期。 */
    private static final Duration SCAN = Duration.ofMillis(10);

    /** 等待终态或信号的秒数。 */
    private static final long WAIT_SECONDS = 30L;

    /** 每会话排队上限。 */
    private static final int QUEUE_LIMIT = 8;

    /** 最大回合数。 */
    private static final int MAX_TURNS = 12;

    /** 最大工具调用数。 */
    private static final int MAX_TOOL_CALLS = 40;

    /** token 预算。 */
    private static final long TOKEN_BUDGET = 40000L;

    /** 默认种子。 */
    private static final long DEFAULT_SEED = 20261209L;

    /** 种子来源：用 -Dholdfast.regression.seed 指定，重跑同一个值即可复现。 */
    private static final long BASE_SEED = Long.getLong("holdfast.regression.seed", DEFAULT_SEED);

    /** MUSE 案例资源路径。 */
    private static final String MUSE_RESOURCE = "holdfast/regression/muse-cases.json";

    /** 回归报告归档目录。 */
    private static final Path REPORT_DIR = Path.of("target", "holdfast-regression");

    /** 未设置结束时长的轮询间隔，纳秒。 */
    private static final long POLL_NANOS = 1_000_000L;

    /** 一个确定性的正常问答用例。 */
    @Test
    void shouldAnswerNormallyWithDeterministicScript() {
        runCase(0, "normal-qa", (seed, snapshot) -> {
            VirtualClock clock = new VirtualClock();
            InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
            ScriptedFakeModel model = new ScriptedFakeModel();
            Usage usage = usage(seed);
            String answer = "回归回答-" + Math.floorMod(seed, 1000L);
            model.willReply(answer, usage);
            Kernel kernel = kernel(store, clock, model, definition(), Duration.ZERO);
            try {
                AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
                RunOutcome outcome = await(session.send(Message.of(QUESTION)));
                List<Entry> entries = session.entries(0L);
                List<String> differences = differences(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                        MESSAGE_ASSISTANT, RUN_FINISHED);
                RegressionReport report = report("normal-qa", seed, outcome.runId(), outcome.status(),
                        outcome.cause(), outcome.usage(), differences, store, "");
                snapshot.set(report);
                assertThat(differences).isEmpty();
                assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
                assertThat(outcome.usage()).isEqualTo(usage);
                assertThat(outcome.text()).isEqualTo(answer);
                return report;
            } finally {
                kernel.shutdown();
            }
        });
    }

    /** 同批工具里一个成功、一个失败，分支失败被隔离在对应调用上。 */
    @Test
    void shouldIsolateABranchFailureInTheSameToolBatch() {
        runCase(1, "branch-failure", (seed, snapshot) -> {
            VirtualClock clock = new VirtualClock();
            InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
            FakeTools tools = new FakeTools();
            ScriptedFakeModel model = new ScriptedFakeModel();
            Usage firstUsage = usage(seed);
            Usage secondUsage = usage(seed + 1L);
            String answer = "分支失败已隔离-" + Math.floorMod(seed, 1000L);
            model.willCallTools(List.of(call("ok", "echo", arguments("分段成功")),
                    call("bad", "fail", arguments("分段失败"))), firstUsage).willReply(answer, secondUsage);
            Kernel kernel = kernel(store, clock, model, definition("echo", "fail"), Duration.ZERO, tools);
            try {
                AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
                RunOutcome outcome = await(session.send(Message.of(QUESTION)));
                List<Entry> entries = session.entries(0L);
                List<String> differences = differences(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                        MESSAGE_ASSISTANT, TOOL_CALL, TOOL_CALL, TOOL_RESULT, TOOL_RESULT, MESSAGE_ASSISTANT,
                        RUN_FINISHED);
                RegressionReport report = report("branch-failure", seed, outcome.runId(), outcome.status(),
                        outcome.cause(), outcome.usage(), differences, store, "");
                snapshot.set(report);
                assertThat(differences).isEmpty();
                assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
                assertThat(toolResult(entries, "ok").status()).isEqualTo(ToolStatus.SUCCEEDED);
                assertThat(toolResult(entries, "ok").content()).isEqualTo("echo:分段成功");
                assertThat(toolResult(entries, "bad").status()).isEqualTo(ToolStatus.FAILED);
                assertThat(tools.calls()).isEqualTo(2);
                return report;
            } finally {
                kernel.shutdown();
            }
        });
    }

    /** 取消后工具迟到的结果被丢弃，调用仍补写配对结果。 */
    @Test
    void shouldDiscardALateToolResultAfterCancellation() {
        runCase(2, "late-tool", (seed, snapshot) -> {
            VirtualClock clock = new VirtualClock();
            InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
            LateTool lateTool = new LateTool();
            ScriptedFakeModel model = new ScriptedFakeModel().willCallTools(
                    List.of(call("late-1", "late", arguments("迟到"))), usage(seed));
            ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                    new LinkedBlockingQueue<>(), runnable -> {
                        Thread thread = new Thread(runnable, "holdfast-regression-run");
                        thread.setDaemon(true);
                        return thread;
                    });
            Kernel kernel = Kernel.builder()
                    .executionStore(store)
                    .clock(clock)
                    .executor(executor)
                    .scanInterval(Duration.ZERO)
                    .leaseRenewInterval(Duration.ZERO)
                    .jsonCodec(new SimpleJsonCodec())
                    .tools(lateTool)
                    .model(CHANNEL, model)
                    .agent(definition("late"))
                    .build();
            try {
                AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
                RunHandle handle = session.send(Message.of(QUESTION));
                assertThat(lateTool.awaitEntered(WAIT_SECONDS)).isTrue();
                handle.cancel("回归：取消后工具迟到");
                RunOutcome outcome = await(handle);
                List<Entry> entries = session.entries(0L);
                List<String> differences = differences(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                        MESSAGE_ASSISTANT, TOOL_CALL, TOOL_RESULT, RUN_FINISHED);
                RegressionReport report = report("late-tool", seed, outcome.runId(), outcome.status(),
                        outcome.cause(), outcome.usage(), differences, store, "");
                snapshot.set(report);
                assertThat(differences).isEmpty();
                assertThat(outcome.status()).isEqualTo(RunStatus.CANCELLED);
                assertThat(outcome.cause()).isEqualTo(FinishCause.CANCELLED);
                EntryPayload.ToolResult result = toolResult(entries, "late-1");
                assertThat(result.status()).isEqualTo(ToolStatus.CANCELLED);
                assertThat(result.content()).doesNotContain("late:");
                assertThat(lateTool.calls()).isEqualTo(1);
                return report;
            } finally {
                lateTool.release();
                kernel.shutdown();
                executor.shutdownNow();
            }
        });
    }

    /** 取消后立即发新请求：新运行排队，旧运行收尾后才开始，条目不交错。 */
    @Test
    void shouldStartANewRequestAfterCancelAndKeepEntryOrder() {
        runCase(3, "cancel-then-new-request", (seed, snapshot) -> {
            VirtualClock clock = new VirtualClock();
            InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
            LateTool lateTool = new LateTool();
            ScriptedFakeModel model = new ScriptedFakeModel();
            model.willCallTools(List.of(call("late-2", "late", arguments("取消中"))), usage(seed))
                    .willReply("第二个回答-" + Math.floorMod(seed, 1000L), usage(seed + 1L));
            ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                    new LinkedBlockingQueue<>(), runnable -> {
                        Thread thread = new Thread(runnable, "holdfast-regression-new-request");
                        thread.setDaemon(true);
                        return thread;
                    });
            Kernel kernel = Kernel.builder()
                    .executionStore(store)
                    .clock(clock)
                    .executor(executor)
                    .scanInterval(Duration.ZERO)
                    .leaseRenewInterval(Duration.ZERO)
                    .jsonCodec(new SimpleJsonCodec())
                    .tools(lateTool)
                    .model(CHANNEL, model)
                    .agent(definition("late"))
                    .build();
            try {
                AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
                RunHandle first = session.send(Message.of(QUESTION));
                assertThat(lateTool.awaitEntered(WAIT_SECONDS)).isTrue();
                first.cancel("回归：取消后立即发新请求");
                RunHandle second = session.send(Message.of(SECOND_QUESTION));
                RunOutcome firstOutcome = await(first);
                RunOutcome secondOutcome = await(second);
                List<Entry> entries = session.entries(0L);
                List<String> differences = differences(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                        MESSAGE_ASSISTANT, TOOL_CALL, TOOL_RESULT, RUN_FINISHED, RUN_STARTED, MESSAGE_USER,
                        MESSAGE_ASSISTANT, RUN_FINISHED);
                RegressionReport report = report("cancel-then-new-request", seed, secondOutcome.runId(),
                        secondOutcome.status(), secondOutcome.cause(), secondOutcome.usage(), differences, store, "");
                snapshot.set(report);
                assertThat(differences).isEmpty();
                assertThat(firstOutcome.status()).isEqualTo(RunStatus.CANCELLED);
                assertThat(secondOutcome.status()).isEqualTo(RunStatus.COMPLETED);
                assertThat(secondOutcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
                return report;
            } finally {
                lateTool.release();
                kernel.shutdown();
                executor.shutdownNow();
            }
        });
    }

    /** 过闸提交被拒：旧持有者停在安全点，不再写入，也不释放别人的执行权。 */
    @Test
    void shouldStopAtTheSafePointWhenTheCommitIsFenced() {
        runCase(4, "fenced-commit", (seed, snapshot) -> {
            VirtualClock clock = new VirtualClock();
            InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
            FenceRejectingStore fenced = new FenceRejectingStore(store);
            ManualExecutor executor = new ManualExecutor();
            ScriptedFakeModel model = new ScriptedFakeModel().willReply("不会写出的回答", usage(seed));
            Kernel kernel = Kernel.builder()
                    .executionStore(fenced)
                    .clock(clock)
                    .executor(executor)
                    .scanInterval(Duration.ZERO)
                    .leaseRenewInterval(Duration.ZERO)
                    .model(CHANNEL, model)
                    .agent(definition())
                    .build();
            try {
                AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
                RunHandle handle = session.send(Message.of(QUESTION));
                fenced.rejectCommit(2);
                executor.runAll();
                List<Entry> entries = session.entries(0L);
                List<String> differences = differences(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER);
                RunRecord record = store.run(handle.runId()).orElseThrow();
                RegressionReport report = report("fenced-commit", seed, handle.runId(), record.status(), null,
                        Usage.NONE, differences, store, "执行权失效：过闸提交被拒，运行停在安全点");
                snapshot.set(report);
                assertThat(differences).isEmpty();
                assertThat(fenced.commits()).as("被拒之后不再提交").isEqualTo(2);
                assertThatThrownBy(() -> handle.outcome().toCompletableFuture().join())
                        .hasCauseInstanceOf(IllegalStateException.class);
                assertThat(store.acquire(session.sessionId(), handle.runId(), HolderToken.issue(), LEASE))
                        .as("执行权不由失去它的实例释放").isFalse();
                return report;
            } finally {
                kernel.shutdown();
            }
        });
    }

    /** 检查点恢复：租约过期后由另一个实例接管，从条目重建并续跑，不重复开场。 */
    @Test
    void shouldResumeFromCheckpointAfterTakeover() {
        runCase(5, "checkpoint-recovery", (seed, snapshot) -> {
            VirtualClock clock = new VirtualClock();
            InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
            AgentDefinition definition = definition();
            ConfigSnapshotHash hash = ConfigSnapshots.hash(definition);
            Seed seedRun = seedCrashedRun(store, clock, hash);
            clock.advance(LEASE.plusSeconds(1L));
            ScriptedFakeModel model = new ScriptedFakeModel()
                    .willReply("接管后的回答-" + Math.floorMod(seed, 1000L), usage(seed));
            Kernel kernel = Kernel.builder()
                    .executionStore(store)
                    .clock(clock)
                    .scanInterval(SCAN)
                    .leaseTtl(LEASE)
                    .leaseRenewInterval(Duration.ZERO)
                    .recoveryEnabled(true)
                    .model(CHANNEL, model)
                    .agent(definition)
                    .build();
            try {
                awaitStatus(store, seedRun.runId(), RunStatus.COMPLETED, WAIT_SECONDS);
                List<Entry> entries = store.entries(seedRun.session().sessionId(), 0L);
                List<String> differences = differences(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                        RUN_RESUMED, MESSAGE_ASSISTANT, RUN_FINISHED);
                RunRecord finished = store.run(seedRun.runId()).orElseThrow();
                RegressionReport report = report("checkpoint-recovery", seed, seedRun.runId(), finished.status(),
                        finished.finishCause(), finished.usage(), differences, store,
                        "检查点恢复：租约过期后由另一个实例接管续跑");
                snapshot.set(report);
                assertThat(differences).isEmpty();
                assertThat(resumeCause(entries)).isEqualTo(io.github.ggbnffj.holdfast.port.ResumeCause.TAKEOVER);
                assertThat(finished.status()).isEqualTo(RunStatus.COMPLETED);
                assertThat(finished.finishCause()).isEqualTo(FinishCause.GOAL_REACHED);
                assertThat(finished.interruptions()).isZero();
                return report;
            } finally {
                kernel.shutdown();
            }
        });
    }

    /** DAG 两分支一个失败、汇总节点按规则收尾：失败只影响该分支，运行仍按规则完成。 */
    @Test
    void shouldIsolateADagBranchFailureAndCloseTheAggregate() {
        runCase(6, "dag-branch-failure", (seed, snapshot) -> {
            VirtualClock clock = new VirtualClock();
            InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
            FakeTools tools = new FakeTools();
            Map<String, String> goal = Map.of("$goal", "text");
            DagDefinition dag = new DagDefinition(List.of(
                    new DagDefinition.Node("bad", DagDefinition.NodeType.TOOL, "fail", goal, "out", false, null, 0,
                            null),
                    new DagDefinition.Node("good", DagDefinition.NodeType.TOOL, "echo", goal, "out", false, null, 0,
                            null),
                    new DagDefinition.Node("join", DagDefinition.NodeType.RULE, "failureObserved",
                            Map.of("bad", "text", "good", "text"), "out", false, null, 0, null)),
                    List.of(new DagDefinition.Edge("bad", "join"), new DagDefinition.Edge("good", "join")));
            AgentDefinition definition = AgentDefinition.builder()
                    .key(AGENT_KEY)
                    .systemPrompt("你是回归测试助理。")
                    .modelChannel(CHANNEL)
                    .tools("fail", "echo")
                    .mode(OrchestrationMode.DAG)
                    .dag(dag)
                    .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                    .parallelism(2)
                    .build();
            Kernel kernel = Kernel.builder()
                    .executionStore(store)
                    .clock(clock)
                    .executor(Runnable::run)
                    .scanInterval(Duration.ZERO)
                    .leaseRenewInterval(Duration.ZERO)
                    .jsonCodec(new SimpleJsonCodec())
                    .tools(tools)
                    .model(CHANNEL, new ScriptedFakeModel())
                    .agent(definition)
                    .dagPredicate("failureObserved", input -> failureObserved(input))
                    .build();
            try {
                AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
                RunOutcome outcome = await(session.send(Message.of(QUESTION)));
                List<Entry> entries = session.entries(0L);
                List<String> differences = missingTypes(entries, List.of(SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                        NODE_STARTED, NODE_FINISHED, RUN_FINISHED));
                RegressionReport report = report("dag-branch-failure", seed, outcome.runId(), outcome.status(),
                        outcome.cause(), outcome.usage(), differences, store,
                        "DAG 分支失败：一个工具节点失败，另一个成功，汇总节点按规则收尾");
                snapshot.set(report);
                assertThat(differences).isEmpty();
                assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
                assertThat(nodeFinished(entries, "bad").status()).isEqualTo(ToolStatus.FAILED);
                assertThat(nodeFinished(entries, "good").status()).isEqualTo(ToolStatus.SUCCEEDED);
                assertThat(nodeFinished(entries, "join").output()).isEqualTo("true");
                return report;
            } finally {
                kernel.shutdown();
            }
        });
    }

    /** 同一个种子跑两次，条目序列必须完全一致。 */
    @Test
    void shouldReproduceTheSameEntrySequenceWithTheSameSeed() {
        List<EntryType> first = normalEntryTypes(BASE_SEED);
        List<EntryType> second = normalEntryTypes(BASE_SEED);

        assertThat(second).as("同 seed 两次运行条目序列一致").isEqualTo(first);
    }

    /** 故意失败的用例也要把运行事实写进归档，供按种子与运行标识复现。 */
    @Test
    void shouldArchiveRunFactsWhenACaseFails() throws IOException {
        String caseId = "archive-selftest";
        AssertionError failure = null;
        try {
            runCase(30, caseId, (seed, snapshot) -> {
                VirtualClock clock = new VirtualClock();
                InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
                ScriptedFakeModel model = new ScriptedFakeModel().willReply("归档自检回答", usage(seed));
                Kernel kernel = kernel(store, clock, model, definition(), Duration.ZERO);
                try {
                    AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
                    RunOutcome outcome = await(session.send(Message.of(QUESTION)));
                    List<String> differences = differences(session.entries(0L), SESSION_CREATED, RUN_STARTED,
                            MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED);
                    RegressionReport report = report(caseId, seed, outcome.runId(), outcome.status(),
                            outcome.cause(), outcome.usage(), differences, store, "");
                    snapshot.set(report);
                    assertThat(false).as("故意失败").isTrue();
                    return report;
                } finally {
                    kernel.shutdown();
                }
            });
        } catch (AssertionError error) {
            failure = error;
        }

        assertThat(failure).as("用例确实失败").isNotNull();
        assertThat(failure.getMessage()).contains("seed=" + (BASE_SEED + 30)).contains("case=" + caseId);
        Path archived = REPORT_DIR.resolve(caseId + ".json");
        assertThat(Files.exists(archived)).isTrue();
        Map<?, ?> json = new SimpleJsonCodec().decode(Files.readString(archived, StandardCharsets.UTF_8), Map.class);
        assertThat(text(json, "caseId")).isEqualTo(caseId);
        assertThat(((Number) json.get("seed")).longValue()).isEqualTo(BASE_SEED + 30);
        assertThat(text(json, "runId")).isNotBlank();
        assertThat(json.get("passed")).isEqualTo(false);
        assertThat(text(json, "status")).isEqualTo(RunStatus.COMPLETED.name());
        assertThat(text(json, "finishCause")).isEqualTo(FinishCause.GOAL_REACHED.name());
        Map<?, ?> usage = object(json.get("usage"));
        assertThat(number(usage, "inputTokens")).isPositive();
        assertThat(json.get("entryDifferences")).isInstanceOf(List.class);
        assertThat(text(json, "configHash")).isNotBlank();
        assertThat(json.containsKey("skillHash")).as("技能哈希字段仍在").isTrue();
        assertThat(text(json, "detail")).contains("故意失败");
    }

    /**
     * 跑一次正常问答并只取条目类型序列。
     *
     * @param seed 种子
     * @return 条目类型序列
     */
    private static List<EntryType> normalEntryTypes(long seed) {
        VirtualClock clock = new VirtualClock();
        InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willReply("复现回答-" + Math.floorMod(seed, 1000L), usage(seed));
        Kernel kernel = kernel(store, clock, model, definition(), Duration.ZERO);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            await(session.send(Message.of(QUESTION)));
            return EntrySequences.typesOf(session.entries(0L));
        } finally {
            kernel.shutdown();
        }
    }

    /**
     * 汇总节点的命名规则：失败分支带失败前缀，成功分支仍有输出。
     *
     * @param input 谓词输入
     * @return 规则是否成立
     */
    private static boolean failureObserved(DagPredicateInput input) {
        String bad = input.input("bad");
        String good = input.input("good");
        return bad != null && bad.startsWith("ERROR: ") && good != null;
    }

    /**
     * 按节点标识取节点结束事实。
     *
     * @param entries 条目
     * @param nodeId  节点标识
     * @return 节点结束事实
     */
    private static EntryPayload.NodeFinished nodeFinished(List<Entry> entries, String nodeId) {
        return entries.stream()
                .filter(entry -> entry.payload() instanceof EntryPayload.NodeFinished finished
                        && finished.nodeId().equals(nodeId))
                .map(entry -> (EntryPayload.NodeFinished) entry.payload())
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("没有节点结束事实：" + nodeId));
    }

    /** 加载所有 MUSE 脱敏案例并校验结构与期望字段。 */
    @Test
    void shouldLoadAndValidateAllMuseCases() throws IOException {
        List<MuseCase> cases = loadMuseCases();
        assertThat(cases.size()).isGreaterThanOrEqualTo(3);
        assertThat(cases).extracting(MuseCase::id).doesNotHaveDuplicates();
        for (MuseCase muse : cases) {
            assertThat(muse.id()).isNotBlank();
            assertThat(muse.source()).isNotBlank();
            assertThat(muse.input()).isNotBlank();
            assertThat(muse.tools()).isNotEmpty();
            assertThat(muse.steps()).isNotEmpty();
            assertThat(muse.expected().entryTypes()).contains(SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                    RUN_FINISHED);
            assertThat(muse.expected().toolResults()).isNotEmpty();
        }
    }

    /** 跑通全部 MUSE 案例，并对标了 replay 的案例走一遍全量回放。 */
    @Test
    void shouldRunMuseCasesAndReplayInFullMode() throws IOException {
        List<MuseCase> cases = loadMuseCases();
        AtomicInteger replayed = new AtomicInteger();
        for (int index = 0; index < cases.size(); index++) {
            MuseCase muse = cases.get(index);
            runCase(10 + index, muse.id(), (seed, snapshot) -> {
                AtomicBoolean hit = new AtomicBoolean();
                RegressionReport report = museCase(muse, seed, hit, snapshot);
                if (hit.get()) {
                    replayed.incrementAndGet();
                }
                return report;
            });
        }
        assertThat(replayed.get()).isGreaterThanOrEqualTo(1);
    }

    /**
     * 执行一个 MUSE 案例，可选中走后全量回放。
     *
     * @param muse     MUSE 案例
     * @param seed     本轮种子
     * @param replayed 本次是否走了全量回放
     * @param snapshot 断言前保留的运行事实
     * @return 回归报告
     */
    private RegressionReport museCase(MuseCase muse, long seed, AtomicBoolean replayed,
            AtomicReference<RegressionReport> snapshot) {
        VirtualClock clock = new VirtualClock();
        InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
        FakeTools tools = new FakeTools();
        ScriptedFakeModel model = script(muse);
        Kernel kernel = kernel(store, clock, model, definition(muse.tools().toArray(String[]::new)), SCAN, tools);
        OperationsFacade operations = new OperationsFacade(kernel);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(muse.input()));
            if (muse.approval() != null) {
                awaitStatus(store, handle.runId(), RunStatus.WAITING, WAIT_SECONDS);
                var decision = operations.decideApproval(handle.runId(), muse.approval().callId(),
                        muse.approval().approverRef(), ApprovalStatus.valueOf(muse.approval().decision()),
                        muse.approval().reason());
                assertThat(decision.outcome()).isEqualTo(io.github.ggbnffj.holdfast.OperationsClient
                        .ApprovalDecision.Outcome.DECIDED);
            }
            RunOutcome outcome = await(handle);
            List<Entry> entries = session.entries(0L);
            List<String> differences = missingTypes(entries, muse.expected().entryTypes());
            RegressionReport report = report(muse.id(), seed, handle.runId(), outcome.status(), outcome.cause(),
                    outcome.usage(), differences, store, "");
            snapshot.set(report);
            assertThat(outcome.status()).isEqualTo(muse.expected().status());
            assertThat(outcome.cause()).isEqualTo(muse.expected().finishCause());
            assertThat(differences).isEmpty();
            for (ToolResultExpectation expectation : muse.expected().toolResults()) {
                assertThat(toolResult(entries, expectation.callId()).status()).isEqualTo(expectation.status());
            }
            assertThat(tools.calls()).isEqualTo(muse.expected().toolInvocations());
            if (muse.replay()) {
                List<Entry> original = session.entries(0L);
                ReplayReport replay = operations.replay(handle.runId(), ReplayMode.FULL, null, null);
                assertThat(replay.completed()).isTrue();
                assertThat(replay.entriesMatch()).isTrue();
                assertThat(replay.status()).isEqualTo(muse.expected().status());
                assertThat(replay.finishCause()).isEqualTo(muse.expected().finishCause());
                assertThat(session.entries(0L)).isEqualTo(original);
                differences = replay.entryDifferences().stream()
                        .map(difference -> "index=" + difference.index() + " recorded=" + difference.recorded()
                                + " replayed=" + difference.replayed())
                        .toList();
                report = report(muse.id(), seed, handle.runId(), outcome.status(), outcome.cause(),
                        outcome.usage(), differences, store, "");
                snapshot.set(report);
                replayed.set(true);
            }
            return report;
        } finally {
            kernel.shutdown();
        }
    }

    /**
     * 跑一个回归用例；失败时用断言前保留的运行事实归档现场，并把种子与用例标识写进异常消息。
     *
     * @param index    用例序号，与种子一起决定脚本
     * @param caseId   用例标识
     * @param scenario 用例主体
     */
    private void runCase(int index, String caseId, Scenario scenario) {
        long seed = BASE_SEED + index;
        AtomicReference<RegressionReport> snapshot = new AtomicReference<>();
        try {
            archive(scenario.run(seed, snapshot));
        } catch (AssertionError | RuntimeException failure) {
            archive(failureReport(caseId, seed, snapshot.get(), failure));
            throw new AssertionError("回归用例失败，seed=" + seed + "，case=" + caseId, failure);
        }
    }

    /**
     * 用最后一次运行事实构造失败报告；没有事实时退回只带种子、用例标识与失败说明的报告。
     *
     * @param caseId  用例标识
     * @param seed    种子
     * @param last    断言前保留的运行事实，可能为空
     * @param failure 失败
     * @return 失败报告
     */
    private static RegressionReport failureReport(String caseId, long seed, RegressionReport last,
            Throwable failure) {
        String description = failure.getClass().getSimpleName() + ": " + failure.getMessage();
        if (last == null) {
            return new RegressionReport(caseId, seed, "", false, null, null, Usage.NONE, List.of(), "", "",
                    description);
        }
        String detail = last.detail().isBlank() ? description : last.detail() + "；失败：" + description;
        return new RegressionReport(last.caseId(), last.seed(), last.runId(), false, last.status(),
                last.finishCause(), last.usage(), last.entryDifferences(), last.configHash(), last.skillHash(),
                detail);
    }

    /**
     * 构造一个使用同步执行器与脚本化模型的内核。
     *
     * @param store        内存存储
     * @param clock        虚拟时钟
     * @param model        脚本化假模型
     * @param definition   智能体定义
     * @param scanInterval 巡检周期
     * @param toolBeans    工具对象
     * @return 内核
     */
    private static Kernel kernel(InMemoryExecutionStore store, VirtualClock clock, ScriptedFakeModel model,
            AgentDefinition definition, Duration scanInterval, Object... toolBeans) {
        Kernel.Builder builder = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(Runnable::run)
                .scanInterval(scanInterval)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .progressPersistInterval(Duration.ZERO)
                .model(CHANNEL, model)
                .agent(definition);
        if (toolBeans.length > 0) {
            builder.jsonCodec(new SimpleJsonCodec()).tools(toolBeans);
        }
        return builder.build();
    }

    /**
     * 测试使用的智能体定义。
     *
     * @param tools 工具白名单
     * @return 智能体定义
     */
    private static AgentDefinition definition(String... tools) {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是回归测试助理。")
                .modelChannel(CHANNEL)
                .tools(tools)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 用种子派生一个确定的用量。
     *
     * @param seed 种子
     * @return 用量
     */
    private static Usage usage(long seed) {
        return new Usage(1 + (int) Math.floorMod(seed, 5L), 1 + (int) Math.floorMod(seed / 5L, 7L));
    }

    /**
     * 构造一次工具调用。
     *
     * @param callId  调用标识
     * @param toolName 工具名
     * @param arguments 参数 JSON 文本
     * @return 工具调用
     */
    private static ToolCall call(String callId, String toolName, String arguments) {
        return new ToolCall(callId, toolName, arguments);
    }

    /**
     * 构造工具参数 JSON 文本。
     *
     * @param text 文本
     * @return 参数 JSON 文本
     */
    private static String arguments(String text) {
        return new SimpleJsonCodec().encode(Map.of("text", text));
    }

    /**
     * 等待运行进入终态并取回结果。
     *
     * @param handle 运行句柄
     * @return 最终结果
     */
    private static RunOutcome await(RunHandle handle) {
        try {
            return handle.outcome().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("等待运行结束失败", exception);
        }
    }

    /**
     * 有界等待运行进入指定状态，不做与场景有关的真实等待。
     *
     * @param store   内存存储
     * @param runId   运行标识
     * @param expected 期望状态
     * @param seconds 最长等待秒数
     */
    private static void awaitStatus(InMemoryExecutionStore store, RunId runId, RunStatus expected, long seconds) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (System.nanoTime() < deadline) {
            RunRecord record = store.run(runId).orElse(null);
            if (record != null && record.status() == expected) {
                return;
            }
            LockSupport.parkNanos(POLL_NANOS);
        }
        assertThat(store.run(runId).orElseThrow().status()).as("等待运行状态 " + expected).isEqualTo(expected);
    }

    /**
     * 比较实际条目类型序列与期望，返回逐条差异。
     *
     * @param entries  实际条目
     * @param expected 期望类型
     * @return 差异，完全一致时为空
     */
    private static List<String> differences(List<Entry> entries, EntryType... expected) {
        List<EntryType> actual = EntrySequences.typesOf(entries);
        List<String> differences = new ArrayList<>();
        int size = Math.max(actual.size(), expected.length);
        for (int index = 0; index < size; index++) {
            EntryType left = index < expected.length ? expected[index] : null;
            EntryType right = index < actual.size() ? actual.get(index) : null;
            if (left != right) {
                differences.add("index=" + index + " expected=" + left + " actual=" + right);
            }
        }
        return differences;
    }

    /**
     * 找出期望条目类型里缺失的那些。
     *
     * @param entries  实际条目
     * @param expected 期望类型
     * @return 缺失说明，全部存在时为空
     */
    private static List<String> missingTypes(List<Entry> entries, List<EntryType> expected) {
        List<EntryType> actual = EntrySequences.typesOf(entries);
        return expected.stream().filter(type -> !actual.contains(type)).map(type -> "缺少 " + type).toList();
    }

    /**
     * 按调用标识取工具结果。
     *
     * @param entries 条目
     * @param callId  调用标识
     * @return 工具结果内容
     */
    private static EntryPayload.ToolResult toolResult(List<Entry> entries, String callId) {
        return entries.stream()
                .filter(entry -> entry.payload() instanceof EntryPayload.ToolResult result
                        && result.callId().equals(callId))
                .map(entry -> (EntryPayload.ToolResult) entry.payload())
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("没有工具结果：" + callId));
    }

    /**
     * 取运行续跑原因。
     *
     * @param entries 条目
     * @return 续跑原因
     */
    private static io.github.ggbnffj.holdfast.port.ResumeCause resumeCause(List<Entry> entries) {
        return entries.stream()
                .filter(entry -> entry.payload() instanceof EntryPayload.RunResumed)
                .map(entry -> ((EntryPayload.RunResumed) entry.payload()).cause())
                .findFirst()
                .orElseThrow();
    }

    /**
     * 构造通过的报告，填入配置哈希与技能哈希。
     *
     * @param caseId     用例标识
     * @param seed       种子
     * @param runId      运行标识
     * @param status     终态
     * @param cause      结束原因
     * @param usage      用量
     * @param differences 条目差异
     * @param store      内存存储
     * @param detail     说明
     * @return 回归报告
     */
    private static RegressionReport report(String caseId, long seed, RunId runId, RunStatus status,
            FinishCause cause, Usage usage, List<String> differences, InMemoryExecutionStore store, String detail) {
        RunRecord record = store.run(runId).orElseThrow();
        String skillHash = store.runAttempts(runId).stream()
                .map(RunAttemptRecord::skillHash)
                .filter(Objects::nonNull)
                .findFirst()
                .orElse("");
        return new RegressionReport(caseId, seed, runId.value(), true, status, cause, usage, differences,
                record.configHash().value(), skillHash, detail);
    }

    /**
     * 构造一份崩溃现场：受理运行、取得执行权、写开场条目，然后让租约过期交给接管路径。
     *
     * @param store 内存存储
     * @param clock 虚拟时钟
     * @param hash  配置快照哈希
     * @return 崩溃现场
     */
    private static Seed seedCrashedRun(InMemoryExecutionStore store, VirtualClock clock, ConfigSnapshotHash hash) {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, QUESTION, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        Run running = Run.acquire(queued);
        List<ExecutionStore.Write> opening = List.of(
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, 0,
                        new EntryPayload.SessionCreated(AGENT_KEY))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, 0,
                        new EntryPayload.RunStarted(hash))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, 1,
                        new EntryPayload.UserMessage(QUESTION))),
                new ExecutionStore.UpdateRun(running.record()));
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, opening)).isTrue();
        return new Seed(session, queued.runId());
    }

    /**
     * 按 MUSE 案例的步骤排好脚本化模型。
     *
     * @param muse MUSE 案例
     * @return 脚本化假模型
     */
    private static ScriptedFakeModel script(MuseCase muse) {
        ScriptedFakeModel model = new ScriptedFakeModel();
        for (Step step : muse.steps()) {
            if ("reply".equals(step.type())) {
                model.willReply(step.text(), step.usage());
            } else if ("tool_calls".equals(step.type())) {
                model.willCallTools(step.calls(), step.usage());
            } else if ("truncated_tool_calls".equals(step.type())) {
                model.willCallToolsAndTruncate(step.calls(), step.usage());
            } else if ("fail".equals(step.type())) {
                model.willFail(ModelErrorCategory.valueOf(step.category()));
            } else {
                throw new IllegalArgumentException("未知的 MUSE 步骤类型：" + step.type());
            }
        }
        return model;
    }

    /**
     * 读取并解析 MUSE 脱敏案例。
     *
     * @return 案例列表
     * @throws IOException 资源读取失败
     */
    private static List<MuseCase> loadMuseCases() throws IOException {
        try (InputStream input = Phase2RegressionSuiteTest.class.getClassLoader()
                .getResourceAsStream(MUSE_RESOURCE)) {
            assertThat(input).as("MUSE 案例资源").isNotNull();
            String text = new String(Objects.requireNonNull(input).readAllBytes(), StandardCharsets.UTF_8);
            Map<?, ?> root = new SimpleJsonCodec().decode(text, Map.class);
            List<MuseCase> cases = new ArrayList<>();
            for (Object element : list(root, "cases")) {
                cases.add(museCase(object(element)));
            }
            return cases;
        }
    }

    /**
     * 解析一个 MUSE 案例对象。
     *
     * @param value 对象
     * @return 案例
     */
    private static MuseCase museCase(Map<?, ?> value) {
        List<String> tools = new ArrayList<>();
        for (Object tool : list(value, "tools")) {
            tools.add(String.valueOf(tool));
        }
        List<Step> steps = new ArrayList<>();
        for (Object element : list(value, "steps")) {
            steps.add(step(object(element)));
        }
        Approval approval = null;
        Object approvalValue = value.get("approval");
        if (approvalValue instanceof Map<?, ?> approvalMap) {
            approval = new Approval(text(approvalMap, "callId"), text(approvalMap, "decision"),
                    text(approvalMap, "approverRef"), text(approvalMap, "reason"));
        }
        Map<?, ?> expectedMap = object(value.get("expected"));
        List<EntryType> entryTypes = new ArrayList<>();
        for (Object type : list(expectedMap, "entryTypes")) {
            entryTypes.add(EntryType.valueOf(String.valueOf(type)));
        }
        List<ToolResultExpectation> results = new ArrayList<>();
        for (Object element : list(expectedMap, "toolResults")) {
            Map<?, ?> result = object(element);
            results.add(new ToolResultExpectation(text(result, "callId"),
                    ToolStatus.valueOf(text(result, "status"))));
        }
        Expected expected = new Expected(RunStatus.valueOf(text(expectedMap, "status")),
                FinishCause.valueOf(text(expectedMap, "finishCause")), entryTypes, results,
                number(expectedMap, "toolInvocations"));
        return new MuseCase(text(value, "id"), text(value, "source"), text(value, "input"), tools, steps,
                approval, expected, Boolean.TRUE.equals(value.get("replay")));
    }

    /**
     * 解析一个模型步骤。
     *
     * @param value 对象
     * @return 步骤
     */
    private static Step step(Map<?, ?> value) {
        String type = text(value, "type");
        String stepText = value.get("text") instanceof String string ? string : "";
        String category = value.get("category") instanceof String string ? string : "";
        List<ToolCall> calls = new ArrayList<>();
        if (value.get("calls") instanceof List<?> callList) {
            for (Object element : callList) {
                Map<?, ?> call = object(element);
                calls.add(new ToolCall(text(call, "callId"), text(call, "toolName"),
                        text(call, "arguments")));
            }
        }
        Usage usage = new Usage(number(value, "inputTokens"), number(value, "outputTokens"));
        return new Step(type, stepText, category, calls, usage);
    }

    /**
     * 把一个值转成对象。
     *
     * @param element 值
     * @return 对象
     */
    private static Map<?, ?> object(Object element) {
        if (element instanceof Map<?, ?> map) {
            return map;
        }
        throw new IllegalArgumentException("期望一个 JSON 对象");
    }

    /**
     * 取对象里的数组字段。
     *
     * @param value 对象
     * @param key   字段名
     * @return 数组
     */
    private static List<?> list(Map<?, ?> value, String key) {
        Object field = value.get(key);
        if (field instanceof List<?> items) {
            return items;
        }
        throw new IllegalArgumentException("字段不是数组：" + key);
    }

    /**
     * 取对象里的字符串字段。
     *
     * @param value 对象
     * @param key   字段名
     * @return 字符串
     */
    private static String text(Map<?, ?> value, String key) {
        Object field = value.get(key);
        if (field instanceof String string) {
            return string;
        }
        throw new IllegalArgumentException("字段不是字符串：" + key);
    }

    /**
     * 取对象里的整数字段。
     *
     * @param value 对象
     * @param key   字段名
     * @return 整数
     */
    private static int number(Map<?, ?> value, String key) {
        Object field = value.get(key);
        if (field instanceof Number number) {
            return number.intValue();
        }
        throw new IllegalArgumentException("字段不是数字：" + key);
    }

    /**
     * 把回归报告写到 target 目录，失败不影响用例结论。
     *
     * @param report 回归报告
     */
    private static void archive(RegressionReport report) {
        try {
            Files.createDirectories(REPORT_DIR);
            String name = report.caseId().replace(':', '-').replace('/', '-') + ".json";
            Files.writeString(REPORT_DIR.resolve(name), report.toJson(), StandardCharsets.UTF_8);
        } catch (IOException | RuntimeException exception) {
            // 归档失败只丢报告，不改变用例结论。
        }
    }

    /**
     * 一个回归用例的主体。
     */
    @FunctionalInterface
    private interface Scenario {

        /**
         * 用给定种子执行用例并返回报告；断言之前必须把运行事实写入 snapshot，失败归档据此保留现场。
         *
         * @param seed     种子
         * @param snapshot 运行事实，断言前写入
         * @return 回归报告
         */
        RegressionReport run(long seed, AtomicReference<RegressionReport> snapshot);
    }

    /**
     * 一份回归报告：结论、结束原因、用量、条目差异与配置、技能哈希。
     *
     * @param caseId          用例标识
     * @param seed            种子
     * @param runId           运行标识
     * @param passed          是否通过
     * @param status          终态，未进入终态时为空
     * @param finishCause     结束原因，未进入终态时为空
     * @param usage           用量
     * @param entryDifferences 条目差异
     * @param configHash      配置快照哈希
     * @param skillHash       技能哈希
     * @param detail          说明
     */
    private record RegressionReport(String caseId, long seed, String runId, boolean passed, RunStatus status,
            FinishCause finishCause, Usage usage, List<String> entryDifferences, String configHash,
            String skillHash, String detail) {

        /**
         * 把报告编码成 JSON 文本。
         *
         * @return JSON 文本
         */
        private String toJson() {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("caseId", caseId);
            value.put("seed", seed);
            value.put("runId", runId);
            value.put("passed", passed);
            value.put("status", status == null ? null : status.name());
            value.put("finishCause", finishCause == null ? null : finishCause.name());
            Map<String, Object> usageValue = new LinkedHashMap<>();
            usageValue.put("inputTokens", usage.inputTokens());
            usageValue.put("outputTokens", usage.outputTokens());
            value.put("usage", usageValue);
            value.put("entryDifferences", entryDifferences);
            value.put("configHash", configHash);
            value.put("skillHash", skillHash);
            value.put("detail", detail);
            return new SimpleJsonCodec().encode(value);
        }
    }

    /**
     * 一个 MUSE 脱敏案例。
     *
     * @param id       案例标识
     * @param source   来源说明
     * @param input    用户输入
     * @param tools    工具白名单
     * @param steps    脚本化模型步骤
     * @param approval 审批裁决，没有时为 null
     * @param expected 期望结果
     * @param replay   是否走全量回放
     */
    private record MuseCase(String id, String source, String input, List<String> tools, List<Step> steps,
            Approval approval, Expected expected, boolean replay) {
    }

    /**
     * 一步脚本化模型输出。
     *
     * @param type     步骤类型
     * @param text     回复文本
     * @param category 失败类别
     * @param calls    工具调用
     * @param usage    用量
     */
    private record Step(String type, String text, String category, List<ToolCall> calls, Usage usage) {
    }

    /**
     * 一次审批裁决。
     *
     * @param callId      调用标识
     * @param decision    裁决
     * @param approverRef 审批人
     * @param reason      理由
     */
    private record Approval(String callId, String decision, String approverRef, String reason) {
    }

    /**
     * MUSE 案例的期望结果。
     *
     * @param status          期望终态
     * @param finishCause     期望结束原因
     * @param entryTypes      期望出现的条目类型
     * @param toolResults     期望的工具结果
     * @param toolInvocations 期望真实执行的工具次数
     */
    private record Expected(RunStatus status, FinishCause finishCause, List<EntryType> entryTypes,
            List<ToolResultExpectation> toolResults, int toolInvocations) {
    }

    /**
     * 一条期望的工具结果。
     *
     * @param callId 调用标识
     * @param status 期望状态
     */
    private record ToolResultExpectation(String callId, ToolStatus status) {
    }

    /**
     * 一份崩溃现场：会话与运行标识。
     *
     * @param session 会话记录
     * @param runId   运行标识
     */
    private record Seed(SessionRecord session, RunId runId) {
    }

    /**
     * 中断后返回迟到结果的工具：不睡眠，靠闭锁与中断模拟工具迟到。
     */
    private static final class LateTool {

        /** 工具方法已经进入。 */
        private final CountDownLatch entered = new CountDownLatch(1);

        /** 非取消路径下放开工具。 */
        private final CountDownLatch release = new CountDownLatch(1);

        /** 工具方法真正进入的次数。 */
        private final AtomicInteger calls = new AtomicInteger();

        /**
         * 收到中断后返回迟到结果。
         *
         * @param text 文本
         * @return 迟到结果
         * @throws InterruptedException 等待被中断
         */
        @AgentTool(name = "late", description = "中断后返回迟到结果")
        public String late(@ToolParam(value = "文本", name = "text") String text) throws InterruptedException {
            calls.incrementAndGet();
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return "late:" + text;
            }
            return "late:" + text;
        }

        /**
         * 等工具进入。
         *
         * @param seconds 最长等待秒数
         * @return 在时限内进入时为 true
         */
        private boolean awaitEntered(long seconds) {
            try {
                return entered.await(seconds, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        /**
         * 放开工具，避免异常路径一直挂住。
         */
        private void release() {
            release.countDown();
        }

        /**
         * 工具进入的次数。
         *
         * @return 次数
         */
        private int calls() {
            return calls.get();
        }
    }
}
