package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.testing.EntrySequences;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledForJreRange;
import org.junit.jupiter.api.condition.JRE;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 每实例并发上限的契约：取满之后不再取新运行，排队的运行留在存储里，容量空出后继续推进。
 *
 * 测试接缝说明：
 * 默认模式与上限来自构造配置；排队与接力用手动执行器掌握时机，不睡等、不用真实时延。
 * 虚拟线程模式的用例按运行中的 JDK 版本启用或跳过，与 CI 的 17 与 21 矩阵合起来覆盖四种组合。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class ConcurrencyCapTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String SYSTEM_PROMPT = "你是助理。";
    private static final String QUESTION = "你好";
    private static final String FIRST_ANSWER = "第一答";
    private static final String SECOND_ANSWER = "第二答";
    private static final String THIRD_ANSWER = "第三答";
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final long TOKEN_BUDGET = 40000L;
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final int ONE_PERMIT = 1;
    private static final long FROM_START = 0L;
    private static final long FIRST_SEQ = 1L;
    private static final long TIMEOUT_SECONDS = 10L;

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor manual = new ManualExecutor();
    private final ScriptedFakeModel model = new ScriptedFakeModel();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final AgentDefinition definition = AgentDefinition.builder()
            .key(AGENT_KEY)
            .systemPrompt(SYSTEM_PROMPT)
            .modelChannel(CHANNEL)
            .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
            .build();

    @Test
    void shouldDefaultToPlatformThreadsAndFiveHundredRuns() {
        Kernel kernel = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(manual)
                .scanInterval(Duration.ZERO)
                .model(CHANNEL, model)
                .agent(definition)
                .build();

        assertThat(kernel.runs().mode()).isEqualTo(ThreadMode.PLATFORM);
        assertThat(kernel.runs().capacity()).isEqualTo(RunExecutor.DEFAULT_CAPACITY);
    }

    @Test
    void shouldRejectANonPositiveConcurrencyCap() {
        assertThatThrownBy(() -> kernel(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldKeepQueuedRunsInStorageUntilCapacityFrees() {
        model.willReply(FIRST_ANSWER);
        model.willReply(SECOND_ANSWER);
        model.willReply(THIRD_ANSWER);
        Kernel kernel = kernel(ONE_PERMIT);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle first = session.send(Message.of(QUESTION));
        RunHandle second = session.send(Message.of(QUESTION));
        RunHandle third = session.send(Message.of(QUESTION));

        assertThat(manual.pendingCount()).as("取满之后不再取新运行").isEqualTo(ONE_PERMIT);
        assertThat(store.run(second.runId()).orElseThrow().status()).isEqualTo(RunStatus.QUEUED);
        assertThat(store.run(third.runId()).orElseThrow().status()).isEqualTo(RunStatus.QUEUED);
        assertThat(first.outcome().toCompletableFuture()).isNotDone();

        manual.runAll();

        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(second.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(third.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        EntrySequences.assertSequence(session.entries(FROM_START), SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                MESSAGE_ASSISTANT, RUN_FINISHED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED,
                RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED);
        EntrySequences.assertContiguous(session.entries(FROM_START), FIRST_SEQ);
    }

    @Test
    @EnabledForJreRange(max = JRE.JAVA_17)
    void shouldFailStartupWhenVirtualModeIsConfiguredOnJdk17() {
        Kernel.Builder builder = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(Duration.ZERO)
                .model(CHANNEL, model)
                .agent(definition);

        assertThatThrownBy(() -> builder.executorMode(ThreadMode.VIRTUAL).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("JDK 21");
    }

    @Test
    @EnabledForJreRange(min = JRE.JAVA_21)
    void shouldRunOnVirtualThreadsWhenExplicitlyEnabledOnJdk21() throws Exception {
        Kernel kernel = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executorMode(ThreadMode.VIRTUAL)
                .scanInterval(Duration.ZERO)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
        try {
            model.willReply(FIRST_ANSWER);
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

            RunHandle handle = session.send(Message.of(QUESTION));
            RunOutcome outcome = handle.outcome().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        } finally {
            kernel.runs().shutdown();
        }
    }

    /**
     * 构造一个限定了并发上限的内核，执行者用手动执行器。
     *
     * @param maxConcurrentRuns 并发上限
     * @return 内核
     */
    private Kernel kernel(int maxConcurrentRuns) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(manual)
                .scanInterval(Duration.ZERO)
                .maxConcurrentRuns(maxConcurrentRuns)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
    }
}
