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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 取消协议的核心测试：三个时刻、遗留工具与并发许可。
 *
 * 测试接缝说明：
 * 只跑内存适配器与手动执行器。顽固工具在工具线程上触发取消，之后故意不响应中断，运行层在很短的宽限时间后
 * 记它为遗留并写终态；只留一个并发许可，第二个运行在遗留退出前不能开始，退出后由归还方接力。
 * 存储契约里的取消操作用例在内存与 JDBC 上各跑一遍，这里只验证运行层的编排。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class CancellationProtocolTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "查一下";
    private static final String ANSWER = "二答";
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final String CANCEL_REASON = "用户取消";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration GRACE = Duration.ofMillis(50L);
    private static final Duration WAIT = Duration.ofSeconds(5L);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int MAX_TURNS = 12;
    private static final int ONE_PERMIT = 1;

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor executor = new ManualExecutor();
    private final ScriptedFakeModel model = new ScriptedFakeModel();
    private final FakeTools fakeTools = new FakeTools();
    private final RecordingTelemetry telemetry = new RecordingTelemetry();

    @Test
    void shouldRecordTheThreeMomentsAndKeepThePermitForALeftoverTool() throws InterruptedException {
        InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
        Kernel kernel = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .maxConcurrentRuns(ONE_PERMIT)
                .cancelGrace(GRACE)
                .telemetry(telemetry)
                .jsonCodec(new SimpleJsonCodec())
                .tools(fakeTools)
                .model(CHANNEL, model)
                .agent(definition())
                .build();
        model.willCallTools(List.of(new ToolCall("c1", "stubborn", ARGUMENTS)), new Usage(5, 2));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        fakeTools.onStubborn(() -> handle.cancel(CANCEL_REASON));

        executor.runAll();

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(telemetry.names()).containsExactly("cancelAccepted", "outputStopped", "toolLeftBehind",
                "cleanupCompleted");
        assertThat(telemetry.leftovers()).isEqualTo(1);
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.DISPATCHING));
        assertThat(handle.cancel("再次取消")).isEqualTo(RunStatus.CANCELLED);
        assertThat(telemetry.accepted()).isEqualTo(1);

        RunHandle second = session.send(Message.of("二"));
        model.willReply(ANSWER, new Usage(1, 1));
        executor.runAll();
        assertThat(second.outcome().toCompletableFuture()).as("许可还在遗留工具手里").isNotDone();

        fakeTools.releaseStubborn();
        assertThat(fakeTools.awaitStubbornExited(WAIT)).isTrue();
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!second.outcome().toCompletableFuture().isDone() && System.nanoTime() < deadline) {
            executor.runAll();
            Thread.sleep(5L);
        }
        assertThat(second.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
    }

    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("stubborn")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 记录遥测事件的测试替身。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        private final List<String> events = new CopyOnWriteArrayList<>();
        private final AtomicInteger accepted = new AtomicInteger();
        private final AtomicInteger leftovers = new AtomicInteger();

        /**
         * 记录取消受理。
         *
         * @param runId  运行标识
         * @param at     受理时刻
         * @param reason 取消原因
         */
        @Override
        public void cancelAccepted(RunId runId, Instant at, String reason) {
            accepted.incrementAndGet();
            events.add("cancelAccepted");
        }

        /**
         * 记录停止输出。
         *
         * @param runId 运行标识
         * @param at    停止时刻
         */
        @Override
        public void outputStopped(RunId runId, Instant at) {
            events.add("outputStopped");
        }

        /**
         * 记录清理完成与遗留数。
         *
         * @param runId         运行标识
         * @param at            清理完成时刻
         * @param leftoverTools 遗留工具数
         * @param cleanupMillis 清理毫秒数
         */
        @Override
        public void cleanupCompleted(RunId runId, Instant at, int leftoverTools, long cleanupMillis) {
            events.add("cleanupCompleted");
            leftovers.addAndGet(leftoverTools);
        }

        /**
         * 记录遗留调用。
         *
         * @param runId         运行标识
         * @param callId        调用标识
         * @param elapsedMillis 已等待毫秒数
         */
        @Override
        public void toolLeftBehind(RunId runId, String callId, long elapsedMillis) {
            events.add("toolLeftBehind");
        }

        List<String> names() {
            return List.copyOf(events);
        }

        int accepted() {
            return accepted.get();
        }

        int leftovers() {
            return leftovers.get();
        }
    }
}
