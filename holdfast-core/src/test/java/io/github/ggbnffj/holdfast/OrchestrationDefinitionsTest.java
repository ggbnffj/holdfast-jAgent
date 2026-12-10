package io.github.ggbnffj.holdfast;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 编排定义、智能体模式匹配与请求级计划的规则测试。
 *
 * 测试接缝说明：
 * 纯内存对象，不涉及内核与存储。定义类型在构造时挡住结构性错误，智能体定义再校验模式与工具子集，
 * 请求级计划只接受链式或 DAG 规格。
 *
 * @author liushuo
 * @date 2026/12/08
 */
class OrchestrationDefinitionsTest {

    private static final String KEY = "assistant";
    private static final String CHANNEL = "default";
    private static final String CALLER = "alice";
    private static final String INPUT = "你好";
    private static final String TOOL = "search";
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final long MAX_TOKENS = 40000L;
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);

    @Test
    void aChainedDefinitionShouldCarryItsStages() {
        ChainedDefinition definition = chained();

        assertThat(definition.mode()).isEqualTo(OrchestrationMode.CHAINED);
        assertThat(definition.stages()).extracting(ChainedDefinition.Stage::name)
                .containsExactly("understand", "collect");
    }

    @Test
    void aChainedDefinitionShouldRejectDuplicateStageNames() {
        assertThatThrownBy(() -> new ChainedDefinition(List.of(stage("same"), stage("same"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("阶段名重复");
    }

    @Test
    void aChainedDefinitionShouldRejectUnknownTransitionTargets() {
        ChainedDefinition.Gate gate = new ChainedDefinition.Gate("判断", Set.of("missing"),
                ChainedDefinition.InvalidGatePolicy.STAY);

        assertThatThrownBy(() -> new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("first", CHANNEL, "指令", Set.of(), gate, false))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("不存在的转移目标");
    }

    @Test
    void aChainedDefinitionShouldRejectATransitionBackToItsOwnStage() {
        ChainedDefinition.Gate gate = new ChainedDefinition.Gate("判断", Set.of("first"),
                ChainedDefinition.InvalidGatePolicy.FAIL);

        assertThatThrownBy(() -> new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("first", CHANNEL, "指令", Set.of(), gate, false))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("转移回它自己");
    }

    @Test
    void aChainedDefinitionShouldRejectBlankReferencesAndAnEmptyStageList() {
        assertThatThrownBy(() -> new ChainedDefinition(List.of())).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("阶段列表不能为空");
        assertThatThrownBy(() -> new ChainedDefinition(List.of(
                new ChainedDefinition.Stage(" ", CHANNEL, "指令", Set.of(), null, false))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("阶段名不能是空白");
        assertThatThrownBy(() -> new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("first", " ", "指令", Set.of(), null, false))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("模型渠道不能是空白");
        assertThatThrownBy(() -> new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("first", CHANNEL, " ", Set.of(), null, false))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("系统指令不能为空");
        assertThatThrownBy(() -> new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("first", CHANNEL, "指令", Set.of(" "), null, false))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("工具名不能是空白");
        assertThatThrownBy(() -> new ChainedDefinition.Gate(" ", Set.of(),
                ChainedDefinition.InvalidGatePolicy.STAY))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("门槛指令不能是空白");
        assertThatThrownBy(() -> new ChainedDefinition.Gate("判断", Set.of(),
                ChainedDefinition.InvalidGatePolicy.STAY))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("转移目标不能为空");
    }

    @Test
    void aDagDefinitionShouldCarryNodesAndEdges() {
        DagDefinition definition = dag();

        assertThat(definition.mode()).isEqualTo(OrchestrationMode.DAG);
        assertThat(definition.nodes()).extracting(DagDefinition.Node::id)
                .containsExactly("fetch", "summarize");
        assertThat(definition.edges()).extracting(DagDefinition.Edge::to).containsExactly("summarize");
    }

    @Test
    void aDagDefinitionShouldRejectDuplicateNodeIds() {
        assertThatThrownBy(() -> new DagDefinition(
                List.of(node("same", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("$goal", "x"), "out"),
                        node("same", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("$goal", "x"), "out")),
                List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("节点标识重复");
    }

    @Test
    void aDagDefinitionShouldRejectMissingDependencies() {
        assertThatThrownBy(() -> new DagDefinition(
                List.of(node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("$goal", "x"), "out")),
                List.of(new DagDefinition.Edge("a", "missing"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("不存在的节点");
    }

    @Test
    void aDagDefinitionShouldRejectCycles() {
        assertThatThrownBy(() -> new DagDefinition(
                List.of(node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("b", "out"), "out"),
                        node("b", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("a", "out"), "out")),
                List.of(new DagDefinition.Edge("a", "b"), new DagDefinition.Edge("b", "a"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("存在环");
    }

    @Test
    void aDagDefinitionShouldRejectMissingAggregateInputs() {
        assertThatThrownBy(() -> new DagDefinition(
                List.of(node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("$goal", "x"), "out"),
                        node("b", DagDefinition.NodeType.MODEL, CHANNEL, Map.of(), "out")),
                List.of(new DagDefinition.Edge("a", "b"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("缺少前驱");
    }

    @Test
    void aDagDefinitionShouldRejectInputsFromANonDependency() {
        assertThatThrownBy(() -> new DagDefinition(
                List.of(node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("$goal", "x"), "out"),
                        node("b", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("a", "out", "c", "out"), "out"),
                        node("c", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("$goal", "x"), "out")),
                List.of(new DagDefinition.Edge("a", "b"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("非直接前驱");
    }

    @Test
    void aDagDefinitionShouldRejectCodeNodes() {
        assertThatThrownBy(() -> DagDefinition.NodeType.parse("CODE"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CODE");
        assertThatThrownBy(() -> DagDefinition.NodeType.parse("script"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("不认识的 DAG 节点类型");
    }

    @Test
    void aDagDefinitionShouldRejectWriteNodesThatAreNotTools() {
        assertThatThrownBy(() -> new DagDefinition.Node("summarize", DagDefinition.NodeType.MODEL, CHANNEL,
                Map.of("$goal", "x"), "out", true, null, 0, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("只有工具节点可以标记为写节点");
    }

    @Test
    void aDagDefinitionShouldRejectDuplicateAndSelfEdges() {
        assertThatThrownBy(() -> new DagDefinition(
                List.of(node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("$goal", "x"), "out")),
                List.of(new DagDefinition.Edge("a", "a"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("连向自己");
        assertThatThrownBy(() -> new DagDefinition(
                List.of(node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("$goal", "x"), "out"),
                        node("b", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("a", "out"), "out")),
                List.of(new DagDefinition.Edge("a", "b"), new DagDefinition.Edge("a", "b"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("依赖边重复");
    }

    @Test
    void anAgentDefinitionShouldMatchItsOrchestrationModeAndDefinition() {
        assertThatThrownBy(() -> agent().mode(OrchestrationMode.REACT).chained(chained()).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("只有链式编排模式");
        assertThatThrownBy(() -> agent().mode(OrchestrationMode.REACT).dag(dag()).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("只有 DAG 编排模式");
        assertThatThrownBy(() -> agent().mode(OrchestrationMode.CHAINED).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("必须提供链式定义");
        assertThatThrownBy(() -> agent().mode(OrchestrationMode.CHAINED).chained(chained()).dag(dag()).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("只有 DAG 编排模式");
        assertThatThrownBy(() -> agent().mode(OrchestrationMode.DAG).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("必须提供 DAG 定义");
        assertThatThrownBy(() -> agent().mode(OrchestrationMode.DAG).dag(dag()).chained(chained()).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("只有链式编排模式");
    }

    @Test
    void anAgentDefinitionShouldAcceptMatchingDefinitionsAndKeepOldConstructors() {
        AgentDefinition chained = agent().tools(TOOL).mode(OrchestrationMode.CHAINED).chained(chained()).build();
        AgentDefinition dag = agent().tools(TOOL).mode(OrchestrationMode.DAG).dag(dag()).build();
        AgentDefinition old = new AgentDefinition(KEY, "提示", CHANNEL, Set.of(TOOL),
                OrchestrationMode.REACT, budget());
        AgentDefinition oldBusy = new AgentDefinition(KEY, "提示", CHANNEL, Set.of(TOOL),
                OrchestrationMode.REACT, budget(), BusyPolicy.REJECT);
        AgentDefinition oldFull = new AgentDefinition(KEY, "提示", CHANNEL, Set.of(TOOL),
                OrchestrationMode.REACT, budget(), BusyPolicy.REJECT, 2);

        assertThat(chained.chained()).isEqualTo(chained());
        assertThat(chained.dag()).isNull();
        assertThat(dag.dag()).isEqualTo(dag());
        assertThat(dag.chained()).isNull();
        assertThat(old.chained()).isNull();
        assertThat(old.dag()).isNull();
        assertThat(oldBusy.defaultBusyPolicy()).isEqualTo(BusyPolicy.REJECT);
        assertThat(oldFull.noProgressTurns()).isEqualTo(2);
    }

    @Test
    void anAgentDefinitionShouldDefaultParallelismAndRejectNonPositiveValues() {
        AgentDefinition defaults = agent().build();
        AgentDefinition limited = agent().parallelism(1).build();
        AgentDefinition old = new AgentDefinition(KEY, "提示", CHANNEL, Set.of(TOOL),
                OrchestrationMode.REACT, budget(), BusyPolicy.REJECT, 2);

        assertThat(defaults.parallelism()).isEqualTo(AgentDefinition.DEFAULT_PARALLELISM);
        assertThat(limited.parallelism()).isEqualTo(1);
        assertThat(old.parallelism()).as("旧构造默认并行度不变").isEqualTo(AgentDefinition.DEFAULT_PARALLELISM);
        assertThatThrownBy(() -> agent().parallelism(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("并行度");
    }

    @Test
    void anAgentDefinitionShouldRejectToolsOutsideItsAllowList() {
        assertThatThrownBy(() -> agent().mode(OrchestrationMode.CHAINED).chained(chained()).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("白名单之外");
        assertThatThrownBy(() -> agent().mode(OrchestrationMode.DAG).dag(dag()).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("白名单之外");
    }

    @Test
    void aRunSpecShouldKeepOldUsageAndAcceptARequestPlan() {
        ChainedDefinition plan = chained();
        RunSpec old = new RunSpec(KEY, CALLER, INPUT, null);
        RunSpec planned = RunSpec.builder().agent(KEY).caller(CALLER).input(INPUT)
                .scopeRef("tenant-1").plan(plan).build();

        assertThat(old.scopeRef()).isNull();
        assertThat(old.plan()).isNull();
        assertThat(planned.scopeRef()).isEqualTo("tenant-1");
        assertThat(planned.plan()).isSameAs(plan);
        assertThatThrownBy(() -> RunSpec.builder().agent(KEY).caller(CALLER).input(INPUT)
                .scopeRef(" ").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("范围标识");
    }

    private static AgentDefinition.Builder agent() {
        return AgentDefinition.builder().key(KEY).modelChannel(CHANNEL).budget(budget());
    }

    private static Budget budget() {
        return new Budget(MAX_TURNS, MAX_TOOL_CALLS, MAX_TOKENS, WALL_CLOCK);
    }

    private static ChainedDefinition chained() {
        ChainedDefinition.Gate gate = new ChainedDefinition.Gate("判断能否进入收集阶段",
                Set.of("collect"), ChainedDefinition.InvalidGatePolicy.STAY);
        return new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("understand", CHANNEL, "理解需求", Set.of(TOOL), gate, false),
                new ChainedDefinition.Stage("collect", CHANNEL, "收集信息", Set.of(), null, true)));
    }

    private static ChainedDefinition.Stage stage(String name) {
        return new ChainedDefinition.Stage(name, CHANNEL, "指令", Set.of(), null, false);
    }

    private static DagDefinition dag() {
        return new DagDefinition(
                List.of(node("fetch", DagDefinition.NodeType.TOOL, TOOL, Map.of("$goal", "range"), "docs"),
                        node("summarize", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("fetch", "docs"),
                                "summary")),
                List.of(new DagDefinition.Edge("fetch", "summarize")));
    }

    private static DagDefinition.Node node(String id, DagDefinition.NodeType type, String reference,
            Map<String, String> inputs, String outputKey) {
        return new DagDefinition.Node(id, type, reference, inputs, outputKey, false, null, 0, null);
    }
}
