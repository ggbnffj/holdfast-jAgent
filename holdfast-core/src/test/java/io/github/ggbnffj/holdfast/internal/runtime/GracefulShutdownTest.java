package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.ControlledModel;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 优雅停机的核心测试：停止受理、写回排队并释放执行权、宽限在途工具、另一实例立即接手。
 *
 * 测试接缝说明：
 * 只跑内存适配器。进行中的运行停在手动控制的模型流里，停机在测试线程上发起；接手用第二个内核实例的
 * 真实巡检线程验证，周期压到二十毫秒，所以一秒内必须看到运行离开排队。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class GracefulShutdownTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "你好";
    private static final String ANSWER = "已经接手";
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration GRACE = Duration.ofMillis(50L);
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration HANDOVER = Duration.ofSeconds(1);
    private static final Duration POLL = Duration.ofMillis(10);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final long FROM_START = 0L;

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final ControlledModel model = new ControlledModel();
    private final ScriptedFakeModel takeoverModel = new ScriptedFakeModel();
    private final RecordingTelemetry telemetry = new RecordingTelemetry();

    @Test
    void shouldRejectNewAdmissionsOnceShutdownStarts() {
        Kernel kernel = manualKernel(definition(), model);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        kernel.shutdown();

        assertThatThrownBy(() -> session.send(Message.of(QUESTION)))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected ->
                        assertThat(rejected.reason()).isEqualTo(AdmissionRejectedException.Reason.SHUTTING_DOWN));
        assertThatThrownBy(() -> kernel.open(SessionSpec.of(AGENT_KEY, CALLER)))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected ->
                        assertThat(rejected.reason()).isEqualTo(AdmissionRejectedException.Reason.SHUTTING_DOWN));
        assertThatThrownBy(() -> kernel.start(new RunSpec(AGENT_KEY, CALLER, QUESTION, null)))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected ->
                        assertThat(rejected.reason()).isEqualTo(AdmissionRejectedException.Reason.SHUTTING_DOWN));
    }

    @Test
    void shouldWriteTheRunBackToQueuedAndReleaseTheRightOnShutdown() throws Exception {
        Kernel kernel = kernel(definition(), model, Duration.ZERO);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        assertThat(model.awaitSubscribed(WAIT)).isTrue();
        int entriesBefore = session.entries(FROM_START).size();

        kernel.shutdown();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.QUEUED);
        assertThat(store.activeRun(session.sessionId())).as("执行权在同一事务里交回").isEmpty();
        assertThat(session.entries(FROM_START)).as("排队中的运行不写终态条目").hasSize(entriesBefore);
        assertThat(handle.outcome().toCompletableFuture()).as("运行仍会由别的实例继续").isNotDone();
    }

    @Test
    void shouldHandOverTheRequeuedRunToAnotherInstanceWithinOneSecond() throws Exception {
        Kernel first = kernel(definition(), model, Duration.ZERO);
        AgentSession session = first.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        assertThat(model.awaitSubscribed(WAIT)).isTrue();
        first.shutdown();

        takeoverModel.willReply(ANSWER, new Usage(1, 1));
        Kernel second = kernel(definition(), takeoverModel, POLL);
        long started = System.nanoTime();
        long deadline = started + HANDOVER.toNanos();
        while (System.nanoTime() < deadline
                && store.run(handle.runId()).orElseThrow().status() == RunStatus.QUEUED) {
            Thread.sleep(POLL.toMillis());
        }

        assertThat(store.run(handle.runId()).orElseThrow().status())
                .as("另一实例在巡检里接手了排队中的运行").isNotEqualTo(RunStatus.QUEUED);
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(HANDOVER);
        second.shutdown();
    }

    @Test
    void shouldWaitForAnInflightToolOnlyUpToTheGrace() throws Exception {
        FakeTools tools = new FakeTools();
        ScriptedFakeModel toolModel = new ScriptedFakeModel();
        toolModel.willCallTools(List.of(new ToolCall("c1", "stubborn", ARGUMENTS)), new Usage(5, 2));
        Kernel kernel = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .cancelGrace(GRACE)
                .telemetry(telemetry)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, toolModel)
                .agent(definitionWithStubborn())
                .build();
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        assertThat(tools.awaitStubborn(WAIT)).isTrue();

        long started = System.nanoTime();
        kernel.shutdown();
        Duration elapsed = Duration.ofNanos(System.nanoTime() - started);

        assertThat(elapsed).as("最多等到宽限时间就返回").isLessThan(WAIT);
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.QUEUED);
        assertThat(store.activeRun(session.sessionId())).isEmpty();
        assertThat(store.toolCalls(handle.runId())).singleElement()
                .satisfies(ledger -> assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.DISPATCHING));
        assertThat(telemetry.leftovers()).isPositive();

        tools.releaseStubborn();
        assertThat(tools.awaitStubbornExited(WAIT)).isTrue();
    }

    private Kernel manualKernel(AgentDefinition definition, ModelPort port) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(new ManualExecutor())
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .cancelGrace(GRACE)
                .telemetry(telemetry)
                .model(CHANNEL, port)
                .agent(definition)
                .build();
    }

    private Kernel kernel(AgentDefinition definition, ModelPort port, Duration scanInterval) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(scanInterval)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .cancelGrace(GRACE)
                .telemetry(telemetry)
                .model(CHANNEL, port)
                .agent(definition)
                .build();
    }

    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    private static AgentDefinition definitionWithStubborn() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("stubborn")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 记录遗留工具的遥测替身。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        private final AtomicInteger leftovers = new AtomicInteger();

        /**
         * 记录遗留调用。
         *
         * @param runId         运行标识
         * @param callId        调用标识
         * @param elapsedMillis 已等待毫秒数
         */
        @Override
        public void toolLeftBehind(RunId runId, String callId, long elapsedMillis) {
            leftovers.incrementAndGet();
        }

        int leftovers() {
            return leftovers.get();
        }
    }
}
