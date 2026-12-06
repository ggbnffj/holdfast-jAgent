package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 预算四道闸、无进展与回合结束检查：从门面驱动，用虚拟时钟与脚本化假模型断言结束原因。
 *
 * 测试接缝说明：
 * 预算与无进展都在回合结束时判定，所以用例只需要把模型脚本排到命中的那一回合。
 * 遥测用记录器代替日志，核对标明的是哪一道闸、连续空闲了几回合。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class BudgetAndProgressTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "你好";
    private static final String INTERJECTION = "补充条件";
    private static final String ANSWER = "答";
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final String SECOND_ARGUMENTS = "{\"text\":\"再见\"}";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final Usage SMALL_USAGE = new Usage(2, 1);

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor executor = new ManualExecutor();
    private final ScriptedFakeModel model = new ScriptedFakeModel();
    private final FakeTools tools = new FakeTools();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final RecordingTelemetry telemetry = new RecordingTelemetry();

    @Test
    void shouldExhaustTheTurnBudgetWhenAnotherTurnIsNeeded() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), SMALL_USAGE);
        Kernel kernel = kernel(new Budget(1, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome outcome = finished(session.send(Message.of(QUESTION)));

        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(model.requests()).hasSize(1);
        assertThat(telemetry.budgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TURNS);
            assertThat(event.used()).isEqualTo(1L);
            assertThat(event.limit()).isEqualTo(1L);
        });
    }

    @Test
    void shouldExhaustTheToolCallBudgetWhenAnotherTurnIsNeeded() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), SMALL_USAGE);
        Kernel kernel = kernel(new Budget(MAX_TURNS, 1, TOKEN_BUDGET, WALL_CLOCK));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome outcome = finished(session.send(Message.of(QUESTION)));

        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(model.requests()).hasSize(1);
        assertThat(telemetry.budgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TOOL_CALLS);
            assertThat(event.used()).isEqualTo(1L);
            assertThat(event.limit()).isEqualTo(1L);
        });
    }

    @Test
    void shouldExhaustTheTokenBudgetWhenTheReplyOverruns() {
        model.willReply(ANSWER, new Usage(10, 0));
        Kernel kernel = kernel(new Budget(MAX_TURNS, MAX_TOOL_CALLS, 5L, WALL_CLOCK));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome outcome = finished(session.send(Message.of(QUESTION)));

        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(telemetry.budgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
            assertThat(event.used()).isEqualTo(10L);
            assertThat(event.limit()).isEqualTo(5L);
        });
    }

    @Test
    void shouldExhaustTheWallClockBudget() {
        model.willReply(ANSWER, SMALL_USAGE);
        Kernel kernel = kernel(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, Duration.ofSeconds(1)));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        clock.advance(Duration.ofSeconds(2));
        executor.runAll();

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(telemetry.budgetEvents()).singleElement().satisfies(event -> {
            assertThat(event.gate()).isEqualTo(BudgetGate.WALL_CLOCK);
            assertThat(event.used()).isGreaterThanOrEqualTo(2000L);
            assertThat(event.limit()).isEqualTo(1000L);
        });
    }

    @Test
    void shouldEndWithNoProgressAfterConsecutiveIdleTurns() {
        model.willCallTools(List.of(call("c1", "fail", ARGUMENTS)), SMALL_USAGE);
        model.willCallTools(List.of(call("c2", "fail", SECOND_ARGUMENTS)), SMALL_USAGE);
        Kernel kernel = kernel(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK), 2);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome outcome = finished(session.send(Message.of(QUESTION)));

        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.NO_PROGRESS);
        assertThat(model.requests()).hasSize(2);
        assertThat(telemetry.progressEvents()).singleElement().satisfies(event -> {
            assertThat(event.idleTurns()).isEqualTo(2);
            assertThat(event.repeatedCall()).isFalse();
        });
    }

    @Test
    void shouldEndWithNoProgressWhenTheSameCallRepeats() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), SMALL_USAGE);
        model.willCallTools(List.of(call("c2", "echo", ARGUMENTS)), SMALL_USAGE);
        Kernel kernel = kernel(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome outcome = finished(session.send(Message.of(QUESTION)));

        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.NO_PROGRESS);
        assertThat(model.requests()).hasSize(2);
        assertThat(telemetry.progressEvents()).singleElement()
                .satisfies(event -> assertThat(event.repeatedCall()).isTrue());
    }

    @Test
    void shouldUseTheConfiguredNoProgressThreshold() {
        model.willCallTools(List.of(call("c1", "fail", ARGUMENTS)), SMALL_USAGE);
        Kernel kernel = kernel(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK), 1);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome outcome = finished(session.send(Message.of(QUESTION)));

        assertThat(outcome.cause()).isEqualTo(FinishCause.NO_PROGRESS);
        assertThat(model.requests()).hasSize(1);
    }

    @Test
    void shouldConsumeTheInboxBeforeTheBudgetCheck() {
        model.willCallTools(List.of(call("c1", "hook", ARGUMENTS)), SMALL_USAGE);
        Kernel kernel = kernel(new Budget(MAX_TURNS, 1, TOKEN_BUDGET, WALL_CLOCK));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        tools.onHook(() -> session.send(Message.of(INTERJECTION, BusyPolicy.STEER)));

        RunOutcome outcome = finished(session.send(Message.of(QUESTION)));

        assertThat(outcome.cause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        List<Entry> entries = session.entries(0L);
        assertThat(entries).filteredOn(entry -> entry.type() == EntryType.MESSAGE_USER)
                .anyMatch(entry -> entry.payload().equals(new EntryPayload.UserMessage(INTERJECTION, true)));
        assertThat(entries.get(entries.size() - 1).type()).isEqualTo(EntryType.RUN_FINISHED);
    }

    @Test
    void shouldResetTheBudgetForTheNextRun() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), SMALL_USAGE);
        model.willReply(ANSWER, SMALL_USAGE);
        Kernel kernel = kernel(new Budget(1, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome first = finished(session.send(Message.of(QUESTION)));
        RunOutcome second = finished(session.send(Message.of(SECOND_ARGUMENTS)));

        assertThat(first.cause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(second.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(second.cause()).isEqualTo(FinishCause.GOAL_REACHED);
    }

    /**
     * 造一个内核，预算与无进展阈值由用例给出。
     *
     * @param budget          预算
     * @return 内核
     */
    private Kernel kernel(Budget budget) {
        return kernel(budget, AgentDefinition.DEFAULT_NO_PROGRESS_TURNS);
    }

    /**
     * 造一个内核，预算与无进展阈值由用例给出。
     *
     * @param budget          预算
     * @param noProgressTurns 无进展阈值
     * @return 内核
     */
    private Kernel kernel(Budget budget, int noProgressTurns) {
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("echo", "fail", "hook")
                .budget(budget)
                .noProgressTurns(noProgressTurns)
                .build();
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, model)
                .agent(definition)
                .telemetry(telemetry)
                .build();
    }

    /**
     * 跑完执行器里的任务，等运行收尾。
     *
     * @param handle 运行句柄
     * @return 最终结果
     */
    private RunOutcome finished(RunHandle handle) {
        executor.runAll();
        return handle.outcome().toCompletableFuture().join();
    }

    /**
     * 造一个工具调用。
     *
     * @param callId    调用标识
     * @param toolName  工具名
     * @param arguments 参数
     * @return 工具调用
     */
    private static ToolCall call(String callId, String toolName, String arguments) {
        return new ToolCall(callId, toolName, arguments);
    }

    /**
     * 记录预算与无进展事件的遥测。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        private final List<BudgetEvent> budgets = new CopyOnWriteArrayList<>();
        private final List<ProgressEvent> progress = new CopyOnWriteArrayList<>();

        /**
         * 记下一次预算耗尽事件。
         *
         * @param runId 运行标识
         * @param gate  预算闸
         * @param used  已用量
         * @param limit 上限
         */
        @Override
        public void budgetExhausted(RunId runId, BudgetGate gate, long used, long limit) {
            budgets.add(new BudgetEvent(gate, used, limit));
        }

        /**
         * 记下一次无进展事件。
         *
         * @param runId        运行标识
         * @param idleTurns    连续空闲回合数
         * @param repeatedCall 是否重复调用
         */
        @Override
        public void noProgress(RunId runId, int idleTurns, boolean repeatedCall) {
            progress.add(new ProgressEvent(idleTurns, repeatedCall));
        }

        List<BudgetEvent> budgetEvents() {
            return List.copyOf(budgets);
        }

        List<ProgressEvent> progressEvents() {
            return List.copyOf(progress);
        }
    }

    /**
     * 一次预算耗尽事件。
     *
     * @param gate  预算闸
     * @param used  已用量
     * @param limit 上限
     */
    private record BudgetEvent(BudgetGate gate, long used, long limit) {
    }

    /**
     * 一次无进展事件。
     *
     * @param idleTurns    连续空闲回合数
     * @param repeatedCall 是否重复调用
     */
    private record ProgressEvent(int idleTurns, boolean repeatedCall) {
    }
}
