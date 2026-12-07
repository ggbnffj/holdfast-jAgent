package io.github.ggbnffj.holdfast.benchmark;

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
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.CommitRecordingStore;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 内核开销基准：一次运行在模型与工具之外花掉的时间与提交数，提交数必须符合 7.2 的预算。
 *
 * 测试接缝说明：模型与工具都是同步的测试替身，模型与工具本身几乎不花时间；手动执行器把运行推进到终态，
 * 计时有宽松的数量级上限，只拦明显退化。三种场景分别是一问一答、一次只读工具、一次免确认写工具。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@Timeout(60L)
class KernelOverheadBenchmarkTest {

    private static final String AGENT = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "你好";
    private static final String ANSWER = "回答";
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final String NO_TOOL = "no-tool";
    private static final String READ_TOOL = "read-tool";
    private static final String WRITE_TOOL = "write-tool";
    private static final int NO_TOOL_COMMITS = 3;
    private static final int READ_TOOL_COMMITS = 5;
    private static final int WRITE_TOOL_COMMITS = 6;
    private static final long MAX_OVERHEAD_MILLIS = 500L;
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5L);
    private static final Usage USAGE = new Usage(1, 1);

    @Test
    void shouldStayWithinTheCommitBudgetAndOverheadCeiling() {
        Scenario noTool = run(NO_TOOL, false, false);
        Scenario readTool = run(READ_TOOL, true, false);
        Scenario writeTool = run(WRITE_TOOL, true, true);

        BenchmarkResults.write("kernel-overhead", json(List.of(noTool, readTool, writeTool)));
        assertThat(noTool.commits()).as("一问一答三个提交").isEqualTo(NO_TOOL_COMMITS);
        assertThat(readTool.commits()).as("只读工具加两个提交").isEqualTo(READ_TOOL_COMMITS);
        assertThat(writeTool.commits()).as("免确认写工具再加一个放行提交").isEqualTo(WRITE_TOOL_COMMITS);
        for (Scenario scenario : List.of(noTool, readTool, writeTool)) {
            assertThat(scenario.durationMillis()).as(scenario.name() + " 的内核开销").isLessThan(MAX_OVERHEAD_MILLIS);
        }
    }

    /**
     * 跑一个场景。
     *
     * @param name   场景名
     * @param tool   是否有工具调用
     * @param write  是否调用免确认写工具
     * @return 场景结果
     */
    private static Scenario run(String name, boolean tool, boolean write) {
        VirtualClock clock = new VirtualClock();
        InMemoryExecutionStore memory = new InMemoryExecutionStore(clock);
        CommitRecordingStore store = new CommitRecordingStore(memory);
        ScriptedFakeModel model = new ScriptedFakeModel();
        if (tool) {
            model.willCallTools(List.of(new ToolCall("c1", write ? "writeFree" : "echo", ARGUMENTS)), USAGE);
            model.willReply(ANSWER, USAGE);
        } else {
            model.willReply(ANSWER, USAGE);
        }
        FakeTools tools = new FakeTools();
        ManualExecutor executor = new ManualExecutor();
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("echo", "writeFree")
                .budget(new Budget(12, 40, 40000L, WALL_CLOCK))
                .build();
        Kernel kernel = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .maxConcurrentRuns(1)
                .scanInterval(Duration.ZERO)
                .leaseTtl(Duration.ofSeconds(30L))
                .leaseRenewInterval(Duration.ZERO)
                .progressPersistInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT, CALLER));
            long started = System.nanoTime();
            RunHandle handle = session.send(Message.of(QUESTION));
            executor.runAll();
            RunOutcome outcome = handle.outcome().toCompletableFuture().join();
            long durationMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertThat(outcome.status()).as(name + " 正常完成").isEqualTo(RunStatus.COMPLETED);
            return new Scenario(name, store.commits().size(), durationMillis);
        } finally {
            kernel.shutdown();
        }
    }

    /**
     * 把场景结果编成归档 JSON。
     *
     * @param scenarios 场景结果
     * @return JSON 文本
     */
    private static String json(List<Scenario> scenarios) {
        List<String> items = new ArrayList<>();
        for (Scenario scenario : scenarios) {
            items.add(String.format(Locale.ROOT,
                    "{\"name\":\"%s\",\"commits\":%d,\"durationMillis\":%d}",
                    scenario.name(), scenario.commits(), scenario.durationMillis()));
        }
        return String.format(Locale.ROOT,
                "{\"benchmark\":\"kernel-overhead\",\"maxOverheadMillis\":%d,\"scenarios\":[%s]}",
                MAX_OVERHEAD_MILLIS, String.join(",", items));
    }

    /**
     * 一个场景的结果。
     *
     * @param name           场景名
     * @param commits        成功提交数
     * @param durationMillis 运行耗时毫秒数
     */
    private record Scenario(String name, int commits, long durationMillis) {
    }
}
