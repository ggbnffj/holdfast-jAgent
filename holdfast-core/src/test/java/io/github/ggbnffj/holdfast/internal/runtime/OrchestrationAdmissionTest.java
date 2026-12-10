package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 编排模式的受理与执行：链式与 DAG 都通过受理校验，并各自写出自己的进度条目。
 *
 * 测试接缝说明：
 * 用内存存储、手写执行器与脚本假模型走门面受理。断言运行完成、模型调用次数符合预期，
 * 并且排队列表已经清空，证明没有静默落到 ReAct。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Timeout(30)
class OrchestrationAdmissionTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String INPUT = "你好";
    private static final int LIMIT = 10;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final long MAX_TOKENS = 40000L;
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor executor = new ManualExecutor();
    private final ScriptedFakeModel model = new ScriptedFakeModel();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    @Test
    void shouldAdmitAChainedMessageAndRunEveryStage() {
        model.willReply("理解完成").willReply("收集完成");
        Kernel kernel = kernel(chained());
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = session.send(Message.of(INPUT));
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(2);
        assertThat(store.entries(session.sessionId(), 0L)).filteredOn(entry ->
                entry.type() == EntryType.STAGE_STARTED).hasSize(2);
    }

    @Test
    void shouldAdmitADagOneOffRunAndExecuteItsNode() {
        model.willReply("草稿");
        Kernel kernel = kernel(dag());

        RunHandle handle = kernel.start(RunSpec.builder().agent(AGENT_KEY).caller(CALLER).input(INPUT).build());
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
        assertThat(store.queuedRuns(LIMIT)).isEmpty();
        assertThat(store.entries(store.run(handle.runId()).orElseThrow().sessionId(), 0L))
                .filteredOn(entry -> entry.type() == EntryType.NODE_STARTED).hasSize(1);
    }

    /**
     * 造一个两阶段链式定义；阶段不引用工具，避免依赖工具登记。
     *
     * @return 链式定义
     */
    private static AgentDefinition chained() {
        ChainedDefinition definition = new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("understand", CHANNEL, "理解需求", Set.of(), null, false),
                new ChainedDefinition.Stage("collect", CHANNEL, "收集信息", Set.of(), null, true)));
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .modelChannel(CHANNEL)
                .mode(OrchestrationMode.CHAINED)
                .chained(definition)
                .budget(budget())
                .build();
    }

    /**
     * 造一个只有一个模型节点的 DAG 定义。
     *
     * @return DAG 定义
     */
    private static AgentDefinition dag() {
        DagDefinition definition = new DagDefinition(List.of(
                new DagDefinition.Node("draft", DagDefinition.NodeType.MODEL, CHANNEL,
                        Map.of("$goal", "goal"), "draft", false, null, 0, null)), List.of());
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .modelChannel(CHANNEL)
                .mode(OrchestrationMode.DAG)
                .dag(definition)
                .budget(budget())
                .build();
    }

    /**
     * 一套最小可用的预算。
     *
     * @return 预算
     */
    private static Budget budget() {
        return new Budget(MAX_TURNS, MAX_TOOL_CALLS, MAX_TOKENS, WALL_CLOCK);
    }

    /**
     * 用内存存储、手写执行器与脚本假模型造一个内核。
     *
     * @param definition 智能体定义
     * @return 内核
     */
    private Kernel kernel(AgentDefinition definition) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL, model)
                .agent(definition)
                .build();
    }
}
