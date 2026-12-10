package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.DagDefinition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 执行计划编译的规则测试：两种公开定义都能编译成内部计划，引用缺失时在编译阶段拒绝。
 *
 * 测试接缝说明：
 * 纯内存对象，不执行阶段或节点。编译器只做引用校验与结构转换，测试断言计划类型、阶段顺序、
 * 节点依赖与引用检查结果。
 *
 * @author liushuo
 * @date 2026/12/08
 */
class ExecutionPlanCompilerTest {

    private static final String CHANNEL = "default";
    private static final String TOOL = "search";
    private static final String PREDICATE = "approved";

    @Test
    void shouldCompileAChainedDefinitionIntoAChainedPlan() {
        ChainedDefinition definition = new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("understand", CHANNEL, "理解需求", Set.of(TOOL),
                        new ChainedDefinition.Gate("判断", Set.of("collect"),
                                ChainedDefinition.InvalidGatePolicy.STAY), false),
                new ChainedDefinition.Stage("collect", CHANNEL, "收集信息", Set.of(), null, true)));

        ExecutionPlan plan = ExecutionPlanCompiler.compile(definition,
                new DefinitionReferences(Set.of(CHANNEL), Set.of(TOOL), Set.of()));

        assertThat(plan.kind()).isEqualTo(ExecutionPlan.Kind.CHAINED);
        assertThat(plan.stages()).extracting(ExecutionPlan.StagePlan::name)
                .containsExactly("understand", "collect");
        assertThat(plan.stages().get(0).gateTargets()).containsExactly("collect");
        assertThat(plan.nodes()).isEmpty();
        assertThat(plan.edges()).isEmpty();
    }

    @Test
    void shouldCompileADagDefinitionIntoADagPlan() {
        DagDefinition definition = dag();

        ExecutionPlan plan = ExecutionPlanCompiler.compile(definition,
                new DefinitionReferences(Set.of(CHANNEL), Set.of(TOOL), Set.of(PREDICATE)));

        assertThat(plan.kind()).isEqualTo(ExecutionPlan.Kind.DAG);
        assertThat(plan.nodes()).extracting(ExecutionPlan.NodePlan::id)
                .containsExactly("fetch", "summarize", "gate");
        assertThat(plan.nodes().get(1).dependsOn()).containsExactly("fetch");
        assertThat(plan.nodes().get(2).dependsOn()).containsExactly("summarize");
        assertThat(plan.edges()).hasSize(2);
        assertThat(plan.stages()).isEmpty();
    }

    @Test
    void shouldRejectUnknownReferences() {
        ChainedDefinition chained = new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("only", CHANNEL, "指令", Set.of(TOOL), null, false)));

        assertThatThrownBy(() -> ExecutionPlanCompiler.compile(chained,
                new DefinitionReferences(Set.of(), Set.of(TOOL), Set.of())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("模型渠道");
        assertThatThrownBy(() -> ExecutionPlanCompiler.compile(chained,
                new DefinitionReferences(Set.of(CHANNEL), Set.of(), Set.of())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("工具");
        assertThatThrownBy(() -> ExecutionPlanCompiler.compile(dag(),
                new DefinitionReferences(Set.of(CHANNEL), Set.of(TOOL), Set.of())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("谓词");
    }

    @Test
    void shouldRejectUnknownPlanTypes() {
        assertThatThrownBy(() -> ExecutionPlanCompiler.compile(null,
                new DefinitionReferences(Set.of(), Set.of(), Set.of())))
                .isInstanceOf(NullPointerException.class);
    }

    private static DagDefinition dag() {
        return new DagDefinition(
                List.of(
                        new DagDefinition.Node("fetch", DagDefinition.NodeType.TOOL, TOOL,
                                Map.of("$goal", "range"), "docs", false, null, 0, null),
                        new DagDefinition.Node("summarize", DagDefinition.NodeType.MODEL, CHANNEL,
                                Map.of("fetch", "docs"), "summary", false, null, 0, null),
                        new DagDefinition.Node("gate", DagDefinition.NodeType.RULE, PREDICATE,
                                Map.of("summarize", "summary"), "decision", false, null, 0, null)),
                List.of(new DagDefinition.Edge("fetch", "summarize"),
                        new DagDefinition.Edge("summarize", "gate")));
    }
}
