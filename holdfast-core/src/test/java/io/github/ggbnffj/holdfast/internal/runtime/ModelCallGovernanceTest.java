package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallLimits;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallStatus;
import io.github.ggbnffj.holdfast.internal.port.ControlledModel;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelPriceTable;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.EventCollector;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 模型调用治理的端到端契约：三种超时、每次尝试的用量与成本、失败与取消的尝试、压缩摘要调用。
 *
 * 测试接缝说明：
 * 全程使用虚拟时钟与手动执行器。可控假模型让运行线程停在等待输出上，测试拨动单调时钟触发超时；
 * 脚本化假模型用于成功、失败与压缩路径。遥测替身记录每次尝试，断言用量、成本与结局。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class ModelCallGovernanceTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String SYSTEM_PROMPT = "你是助理。";
    private static final String QUESTION = "你好";
    private static final String ANSWER = "答";
    private static final String SUMMARY = "短期摘要";
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int CONTEXT_WINDOW = 100;
    private static final Usage SMALL_USAGE = new Usage(0, 1);
    private static final long INPUT_PRICE_MICROS = 1000L;
    private static final long OUTPUT_PRICE_MICROS = 2000L;
    private static final long EXPECTED_COST_MICROS = 13000L;

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor executor = new ManualExecutor();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final FakeTools tools = new FakeTools();
    private final RecordingTelemetry telemetry = new RecordingTelemetry();

    @Test
    void shouldTimeOutWhenTheFirstTokenNeverArrives() throws Exception {
        ControlledModel model = new ControlledModel();
        Kernel kernel = kernel(model, ModelPriceTable.NONE,
                limits(Duration.ofSeconds(30), Duration.ofSeconds(60), Duration.ofSeconds(300)));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        CompletableFuture<Void> running = CompletableFuture.runAsync(executor::runAll);
        assertThat(model.awaitSubscribed(WAIT)).isTrue();
        clock.advance(Duration.ofSeconds(31));
        running.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.CALL_FAILED);
        assertThat(telemetry.attempts()).singleElement().satisfies(attempt -> {
            assertThat(attempt.status()).isEqualTo(ModelCallStatus.TIMED_OUT);
            assertThat(attempt.failure()).isEqualTo(ModelErrorCategory.TIMEOUT);
            assertThat(attempt.usage()).isEqualTo(Usage.NONE);
            assertThat(attempt.firstTokenMillis()).isZero();
        });
    }

    @Test
    void shouldResetTheIdleTimeoutWhenAnotherChunkArrives() throws Exception {
        ControlledModel model = new ControlledModel();
        Kernel kernel = kernel(model, ModelPriceTable.NONE,
                limits(Duration.ofSeconds(30), Duration.ofSeconds(60), Duration.ofSeconds(300)));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        EventCollector events = EventCollector.subscribe(handle.events());

        CompletableFuture<Void> running = CompletableFuture.runAsync(executor::runAll);
        assertThat(model.awaitSubscribed(WAIT)).isTrue();
        model.delta("一");
        assertThat(events.awaitEventCount(2, WAIT)).isTrue();
        clock.advance(Duration.ofSeconds(59));
        model.delta("二");
        assertThat(events.awaitEventCount(3, WAIT)).isTrue();
        clock.advance(Duration.ofSeconds(59));
        model.complete(new Usage(1, 2));
        running.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(telemetry.attempts()).singleElement().satisfies(attempt ->
                assertThat(attempt.status()).isEqualTo(ModelCallStatus.COMPLETED));
    }

    @Test
    void shouldTimeOutWhenTheTotalElapsedIsReached() throws Exception {
        ControlledModel model = new ControlledModel();
        Kernel kernel = kernel(model, ModelPriceTable.NONE,
                limits(Duration.ofSeconds(30), Duration.ofSeconds(120), Duration.ofSeconds(90)));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        EventCollector events = EventCollector.subscribe(handle.events());

        CompletableFuture<Void> running = CompletableFuture.runAsync(executor::runAll);
        assertThat(model.awaitSubscribed(WAIT)).isTrue();
        model.delta("一");
        assertThat(events.awaitEventCount(2, WAIT)).isTrue();
        clock.advance(Duration.ofSeconds(61));
        model.delta("二");
        assertThat(events.awaitEventCount(3, WAIT)).isTrue();
        clock.advance(Duration.ofSeconds(30));
        running.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(telemetry.attempts()).singleElement().satisfies(attempt -> {
            assertThat(attempt.status()).isEqualTo(ModelCallStatus.TIMED_OUT);
            assertThat(attempt.failure()).isEqualTo(ModelErrorCategory.TIMEOUT);
        });
    }

    @Test
    void shouldRecordACancelledAttempt() throws Exception {
        ControlledModel model = new ControlledModel();
        Kernel kernel = kernel(model, ModelPriceTable.NONE,
                limits(Duration.ofSeconds(30), Duration.ofSeconds(60), Duration.ofSeconds(300)));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        CompletableFuture<Void> running = CompletableFuture.runAsync(executor::runAll);
        assertThat(model.awaitSubscribed(WAIT)).isTrue();
        handle.cancel("用户取消");
        running.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(telemetry.attempts()).singleElement().satisfies(attempt -> {
            assertThat(attempt.status()).isEqualTo(ModelCallStatus.CANCELLED);
            assertThat(attempt.failure()).isNull();
            assertThat(attempt.usage()).isEqualTo(Usage.NONE);
        });
    }

    @Test
    void shouldRecordUsageAndCostForASuccessfulAttempt() {
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, new Usage(3, 5));
        ModelPriceTable prices = (channel, usage) -> channel.equals(CHANNEL)
                ? usage.inputTokens() * INPUT_PRICE_MICROS + usage.outputTokens() * OUTPUT_PRICE_MICROS
                : 0L;
        Kernel kernel = kernel(model, prices,
                limits(Duration.ofSeconds(30), Duration.ofSeconds(60), Duration.ofSeconds(300)));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        executor.runAll();
        RunOutcome outcome = handle.outcome().toCompletableFuture().join();

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(telemetry.attempts()).singleElement().satisfies(attempt -> {
            assertThat(attempt.status()).isEqualTo(ModelCallStatus.COMPLETED);
            assertThat(attempt.channel()).isEqualTo(CHANNEL);
            assertThat(attempt.usage()).isEqualTo(new Usage(3, 5));
            assertThat(attempt.costMicros()).isEqualTo(EXPECTED_COST_MICROS);
            assertThat(attempt.failure()).isNull();
        });
    }

    @Test
    void shouldEndWithRateLimitedWhenTheModelReportsChannelThrottling() {
        ScriptedFakeModel model = new ScriptedFakeModel().willFail(ModelErrorCategory.RATE_LIMITED);
        Kernel kernel = kernel(model, ModelPriceTable.NONE,
                limits(Duration.ofSeconds(30), Duration.ofSeconds(60), Duration.ofSeconds(300)));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        executor.runAll();
        RunOutcome outcome = handle.outcome().toCompletableFuture().join();

        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.RATE_LIMITED);
        assertThat(telemetry.attempts()).singleElement().satisfies(attempt -> {
            assertThat(attempt.status()).isEqualTo(ModelCallStatus.FAILED);
            assertThat(attempt.failure()).isEqualTo(ModelErrorCategory.RATE_LIMITED);
        });
    }

    @Test
    void shouldRecordAFailedAttemptWithZeroUsage() {
        ScriptedFakeModel model = new ScriptedFakeModel().willFail(ModelErrorCategory.SERVICE_UNAVAILABLE);
        ModelPriceTable prices = (channel, usage) ->
                usage.inputTokens() * INPUT_PRICE_MICROS + usage.outputTokens() * OUTPUT_PRICE_MICROS;
        Kernel kernel = kernel(model, prices,
                limits(Duration.ofSeconds(30), Duration.ofSeconds(60), Duration.ofSeconds(300)));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        executor.runAll();
        RunOutcome outcome = handle.outcome().toCompletableFuture().join();

        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(telemetry.attempts()).singleElement().satisfies(attempt -> {
            assertThat(attempt.status()).isEqualTo(ModelCallStatus.FAILED);
            assertThat(attempt.failure()).isEqualTo(ModelErrorCategory.SERVICE_UNAVAILABLE);
            assertThat(attempt.usage()).isEqualTo(Usage.NONE);
            assertThat(attempt.costMicros()).isZero();
        });
    }

    @Test
    void shouldRecordTheCompactionSummaryCall() {
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(new ToolCall("c1", "echo", ARGUMENTS)), SMALL_USAGE)
                .willReply(SUMMARY, SMALL_USAGE)
                .willReply(ANSWER, SMALL_USAGE);
        Kernel kernel = compactionKernel(model);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        executor.runAll();
        RunOutcome outcome = handle.outcome().toCompletableFuture().join();

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(3);
        assertThat(telemetry.attempts()).hasSize(3);
        assertThat(telemetry.attempts().get(1).usage()).isEqualTo(SMALL_USAGE);
        assertThat(telemetry.attempts()).allSatisfy(attempt ->
                assertThat(attempt.status()).isEqualTo(ModelCallStatus.COMPLETED));
    }

    @Test
    void shouldRejectNonPositiveModelTimeouts() {
        assertThatThrownBy(() -> Kernel.builder().modelFirstTokenTimeout(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Kernel.builder().modelIdleTimeout(Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Kernel.builder().modelTotalTimeout(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 造一个使用正常回合定义的内核。
     *
     * @param model   模型端口
     * @param prices  单价表
     * @param limits  三种超时
     * @return 内核
     */
    private Kernel kernel(ModelPort model, ModelPriceTable prices, ModelCallLimits limits) {
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt(SYSTEM_PROMPT)
                .modelChannel(CHANNEL)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .model(CHANNEL, model)
                .agent(definition)
                .telemetry(telemetry)
                .modelPriceTable(prices)
                .modelFirstTokenTimeout(limits.firstToken())
                .modelIdleTimeout(limits.idle())
                .modelTotalTimeout(limits.total())
                .build();
    }

    /**
     * 造一个上下文窗口很小、带只读工具的内核，用来触发压缩。
     *
     * @param model 模型端口
     * @return 内核
     */
    private Kernel compactionKernel(ModelPort model) {
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt(SYSTEM_PROMPT)
                .modelChannel(CHANNEL)
                .tools("echo")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, model)
                .contextWindow(CHANNEL, CONTEXT_WINDOW)
                .agent(definition)
                .telemetry(telemetry)
                .build();
    }

    /**
     * 造一组超时。
     *
     * @param first 首字超时
     * @param idle  空闲超时
     * @param total 总超时
     * @return 超时配置
     */
    private static ModelCallLimits limits(Duration first, Duration idle, Duration total) {
        return new ModelCallLimits(first, idle, total);
    }

    /**
     * 记录模型尝试事件的遥测替身。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        /** 收到的尝试事件。 */
        private final List<Attempt> attempts = new CopyOnWriteArrayList<>();

        /**
         * 记下一次模型尝试。
         *
         * @param runId            运行标识
         * @param channel          渠道
         * @param usage            用量
         * @param costMicros       成本
         * @param elapsedMillis    耗时
         * @param firstTokenMillis 首字耗时
         * @param status           结局
         * @param failure          错误类别
         */
        @Override
        public void modelAttempt(RunId runId, String channel, Usage usage, long costMicros, long elapsedMillis,
                long firstTokenMillis, ModelCallStatus status, ModelErrorCategory failure) {
            attempts.add(new Attempt(channel, usage, costMicros, elapsedMillis, firstTokenMillis, status, failure));
        }

        /**
         * 收到的尝试事件。
         *
         * @return 尝试列表
         */
        List<Attempt> attempts() {
            return List.copyOf(attempts);
        }
    }

    /**
     * 一次模型尝试事件。
     *
     * @param channel          渠道
     * @param usage            用量
     * @param costMicros       成本
     * @param elapsedMillis    耗时
     * @param firstTokenMillis 首字耗时
     * @param status           结局
     * @param failure          错误类别
     */
    private record Attempt(String channel, Usage usage, long costMicros, long elapsedMillis,
            long firstTokenMillis, ModelCallStatus status, ModelErrorCategory failure) {
    }
}
