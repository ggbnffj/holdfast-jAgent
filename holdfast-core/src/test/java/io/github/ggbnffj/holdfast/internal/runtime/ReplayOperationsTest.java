package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.InMemoryReplayReportStore;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.CandidateComparison;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 管理类操作门面上的回放入口与候选配置对比。
 *
 * 测试接缝说明：
 * 从内核门面发起一次性运行，再经管理类操作门面回放与对比。模型是脚本替身、执行器同步运行，
 * 断言的是报告、幂等、作用域校验与导出格式，不依赖 HTTP 与真实时延。
 *
 * @author liushuo
 * @date 2026/12/09
 */
@Timeout(30)
class ReplayOperationsTest {

    /** 智能体键。 */
    private static final String AGENT_KEY = "assistant";

    /** 模型渠道。 */
    private static final String CHANNEL = "default";

    /** 调用者。 */
    private static final String CALLER = "alice";

    /** 作用域。 */
    private static final String SCOPE = "tenant-a";

    /** 用户输入。 */
    private static final String QUESTION = "查一下订单";

    /** 回答。 */
    private static final String ANSWER = "订单正常";

    /** 墙钟预算。 */
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);

    /** 虚拟时钟。 */
    private final VirtualClock clock = new VirtualClock();

    /** 内存执行存储。 */
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    /** 脚本化假模型。 */
    private final ScriptedFakeModel model = new ScriptedFakeModel();

    /** 内核。 */
    private Kernel kernel;

    /** 管理类操作门面。 */
    private OperationsFacade facade;

    @BeforeEach
    void setUp() {
        kernel = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(Runnable::run)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL, model)
                .agent(definition())
                .build();
        facade = new OperationsFacade(kernel);
    }

    @AfterEach
    void tearDown() {
        kernel.shutdown();
    }

    @Test
    void shouldReplayByRunIdAndExposeTheReportThroughBothIdentifiers() {
        model.willReply(ANSWER, new Usage(3, 4));
        RunRecord original = run();

        ReplayReport report = facade.replay(original.runId(), ReplayMode.FULL, SCOPE, null);

        assertThat(report.completed()).isTrue();
        assertThat(report.entriesMatch()).isTrue();
        assertThat(report.originalRunId()).isEqualTo(original.runId());
        assertThat(facade.replayReport(original.runId())).isEqualTo(report);
        assertThat(facade.replayReport(report.replayRunId())).isEqualTo(report);
    }

    @Test
    void shouldRejectAReplayWhenTheScopeDoesNotMatch() {
        model.willReply(ANSWER, new Usage(3, 4));
        RunRecord original = run();

        assertThatThrownBy(() -> facade.replay(original.runId(), ReplayMode.FULL, "tenant-b", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("作用域");
        assertThatThrownBy(() -> facade.replay(original.runId(), ReplayMode.FULL, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("作用域");
        assertThatThrownBy(() -> facade.replay(original.runId(), ReplayMode.FULL, " ", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("作用域");
    }

    @Test
    void shouldAllowAMissingScopeWhenTheOriginalRunHasNoScope() {
        model.willReply(ANSWER, new Usage(3, 4));
        RunHandle handle = kernel.start(RunSpec.builder().agent(AGENT_KEY).caller(CALLER).input(QUESTION).build());
        try {
            handle.outcome().toCompletableFuture().get();
        } catch (Exception exception) {
            throw new IllegalStateException("等待运行结束失败", exception);
        }

        ReplayReport report = facade.replay(handle.runId(), ReplayMode.FULL, null, null);

        assertThat(report.completed()).isTrue();
        assertThat(report.entriesMatch()).isTrue();
    }

    @Test
    void shouldBeIdempotentWithTheSameReplayKey() {
        model.willReply(ANSWER, new Usage(3, 4));
        RunRecord original = run();

        ReplayReport first = facade.replay(original.runId(), ReplayMode.FULL, SCOPE, "key-1");
        ReplayReport second = facade.replay(original.runId(), ReplayMode.FULL, SCOPE, "key-1");

        assertThat(second.replayRunId()).isEqualTo(first.replayRunId());
        assertThat(store.runsBySession(first.replaySessionId(), 10)).hasSize(1);
    }

    @Test
    void shouldReturnAClearFailureReportWithoutCreatingAReplayForMissingMaterial() {
        var session = store.createSession(AGENT_KEY, CALLER, clock.now());
        var run = store.admitRun(session.sessionId(), new ExecutionStore.RunDraft(CALLER, null,
                new ConfigSnapshotHash("missing-config"), QUESTION, clock.now(), SCOPE), 8).run();

        ReplayReport report = facade.replay(run.runId(), ReplayMode.FULL, SCOPE, null);

        assertThat(report.completed()).isFalse();
        assertThat(report.replayRunId()).isNull();
        assertThat(report.failureReason()).contains("配置快照缺失");
        assertThatThrownBy(() -> facade.replayReport(run.runId())).isInstanceOf(NoSuchElementException.class);
    }

    @Test
    void shouldQueryReportsAcrossInstancesAndKeepASingleWinnerForTheSameKey() {
        model.willReply(ANSWER, new Usage(3, 4));
        RunRecord original = run();
        InMemoryReplayReportStore shared = new InMemoryReplayReportStore();
        Kernel firstKernel = kernelWith(shared);
        OperationsFacade first = new OperationsFacade(firstKernel);
        ReplayReport firstReport;
        try {
            firstReport = first.replay(original.runId(), ReplayMode.FULL, SCOPE, "key-1");
        } finally {
            firstKernel.shutdown();
        }
        assertThat(firstReport.completed()).isTrue();
        assertThat(shared.findByReplayRunId(firstReport.replayRunId())).contains(firstReport);
        int requestsAfterFirst = model.requests().size();

        Kernel secondKernel = kernelWith(shared);
        OperationsFacade second = new OperationsFacade(secondKernel);
        try {
            assertThat(second.replayReport(firstReport.replayRunId())).isEqualTo(firstReport);

            ReplayReport winner = second.replay(original.runId(), ReplayMode.FULL, SCOPE, "key-1");

            assertThat(winner.replayRunId()).isEqualTo(firstReport.replayRunId());
            assertThat(shared.findByReplayRunId(winner.replayRunId())).contains(firstReport);
            assertThat(model.requests()).hasSize(requestsAfterFirst);
        } finally {
            secondKernel.shutdown();
        }
    }

    @Test
    void shouldNotPersistAPreflightFailureWithoutAReplayRunId() {
        InMemoryReplayReportStore shared = new InMemoryReplayReportStore();
        Kernel target = kernelWith(shared);
        try {
            OperationsFacade targetFacade = new OperationsFacade(target);
            var session = store.createSession(AGENT_KEY, CALLER, clock.now());
            var run = store.admitRun(session.sessionId(), new ExecutionStore.RunDraft(CALLER, null,
                    new ConfigSnapshotHash("missing-config"), QUESTION, clock.now(), SCOPE), 8).run();

            ReplayReport report = targetFacade.replay(run.runId(), ReplayMode.FULL, SCOPE, "key-missing");

            assertThat(report.replayRunId()).isNull();
            String runValue = run.runId().value();
            String storedKey = runValue.length() + ":" + runValue + ":key-missing";
            assertThat(shared.findByReplayRunId(run.runId())).isEmpty();
            assertThat(shared.findByIdempotencyKey(storedKey)).isEmpty();
            assertThatThrownBy(() -> targetFacade.replayReport(run.runId()))
                    .isInstanceOf(NoSuchElementException.class);
        } finally {
            target.shutdown();
        }
    }

    /**
     * 用共享的回放报告存储构造第二个内核实例。
     *
     * @param shared 共享的回放报告存储
     * @return 内核
     */
    private Kernel kernelWith(InMemoryReplayReportStore shared) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(Runnable::run)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL, model)
                .agent(definition())
                .replayReportStore(shared)
                .build();
    }

    @Test
    void shouldCompareTwoRunsWithTheSameInputAndExportVersionedJsonl() {
        model.willReply(ANSWER, new Usage(3, 4)).willFail(ModelErrorCategory.INVALID_REQUEST)
                .willReply(ANSWER, new Usage(1, 1));
        RunRecord baseline = run();
        RunRecord candidate = run();

        CandidateComparison comparison = facade.compareRuns(baseline.runId(), candidate.runId());

        assertThat(comparison.input()).isEqualTo(QUESTION);
        assertThat(comparison.baseline().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(comparison.baseline().quality()).isEqualTo(CandidateComparison.Quality.GOOD);
        assertThat(comparison.baseline().costTokens()).isEqualTo(7L);
        assertThat(comparison.candidate().status()).isEqualTo(RunStatus.FAILED);
        assertThat(comparison.candidate().quality()).isEqualTo(CandidateComparison.Quality.FAILED);
        String jsonl = comparison.toJsonl();
        assertThat(jsonl.lines()).hasSize(2);
        assertThat(jsonl).contains("\"version\":1").contains("\"type\":\"candidate\"")
                .contains("\"quality\":\"GOOD\"").contains("\"quality\":\"FAILED\"");
    }

    @Test
    void shouldRejectComparingDifferentInputsOrUnfinishedRuns() {
        model.willReply(ANSWER, new Usage(3, 4));
        RunRecord first = run();
        RunRecord second = runWithInput("另一个问题");

        assertThatThrownBy(() -> facade.compareRuns(first.runId(), second.runId()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("输入不同");

        var session = store.createSession(AGENT_KEY, CALLER, clock.now());
        var queued = store.admitRun(session.sessionId(), new ExecutionStore.RunDraft(CALLER, null,
                new ConfigSnapshotHash("any"), QUESTION, clock.now(), SCOPE), 8).run();
        assertThatThrownBy(() -> facade.compareRuns(first.runId(), queued.runId()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("尚未结束");
    }

    /**
     * 发起一次同输入的一次性运行并等它结束。
     *
     * @return 运行记录
     */
    private RunRecord run() {
        return runWithInput(QUESTION);
    }

    /**
     * 发起一次指定输入的一次性运行并等它结束。
     *
     * @param input 用户输入
     * @return 运行记录
     */
    private RunRecord runWithInput(String input) {
        RunHandle handle = kernel.start(RunSpec.builder()
                .agent(AGENT_KEY)
                .caller(CALLER)
                .input(input)
                .scopeRef(SCOPE)
                .build());
        try {
            handle.outcome().toCompletableFuture().get();
        } catch (Exception exception) {
            throw new IllegalStateException("等待运行结束失败", exception);
        }
        return kernel.run(handle.runId());
    }

    /**
     * 测试使用的智能体定义。
     *
     * @return 智能体定义
     */
    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(12, 40, 40000L, WALL_CLOCK))
                .build();
    }
}
