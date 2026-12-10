package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.PlanSpec;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * 执行计划编译器：把公开的链式定义与 DAG 定义编译成内部统一计划，并校验引用存在。
 *
 * 职责说明：
 * 结构校验已经在定义类型里完成；这里结合宿主登记的模型渠道、工具与谓词，检查引用是否真的存在，
 * 然后把阶段、节点与依赖边转换成调度器可直接消费的内部模型。编译不执行任何阶段或节点。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。引用缺失或计划类型未知时抛出带可读原因的参数异常，调用方据此在受理前拒绝。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public final class ExecutionPlanCompiler {

    /** 计划规格缺失时报告的原因。 */
    private static final String PLAN_REQUIRED = "执行计划规格不能为空";

    /** 引用清单缺失时报告的原因。 */
    private static final String REFERENCES_REQUIRED = "定义引用清单不能为空";

    /** 计划类型未知时报告的原因。 */
    private static final String PLAN_UNKNOWN = "不支持的执行计划规格：";

    /** 链式阶段引用了没有登记的模型渠道。 */
    private static final String STAGE_MODEL_UNKNOWN = "链式阶段引用了没有登记的模型渠道：";

    /** 链式阶段引用了没有登记的工具。 */
    private static final String STAGE_TOOL_UNKNOWN = "链式阶段引用了没有登记的工具：";

    /** DAG 模型节点引用了没有登记的模型渠道。 */
    private static final String NODE_MODEL_UNKNOWN = "DAG 模型节点引用了没有登记的模型渠道：";

    /** DAG 工具节点引用了没有登记的工具。 */
    private static final String NODE_TOOL_UNKNOWN = "DAG 工具节点引用了没有登记的工具：";

    /** DAG 规则节点引用了没有登记的谓词。 */
    private static final String NODE_PREDICATE_UNKNOWN = "DAG 规则节点引用了没有登记的谓词：";

    /** DAG 工具节点引用了写工具却没有声明写标记。 */
    private static final String NODE_WRITE_UNDECLARED = "DAG 写工具节点必须声明为写节点：";

    /**
     * 工具类，不允许实例化。
     */
    private ExecutionPlanCompiler() {
    }

    /**
     * 把一份公开定义编译成内部执行计划。
     *
     * @param plan       链式定义或 DAG 定义
     * @param references 可用的模型渠道、工具与谓词
     * @return 内部执行计划
     * @throws IllegalArgumentException 计划类型未知或引用不存在
     */
    public static ExecutionPlan compile(PlanSpec plan, DefinitionReferences references) {
        Objects.requireNonNull(plan, PLAN_REQUIRED);
        Objects.requireNonNull(references, REFERENCES_REQUIRED);
        if (plan instanceof ChainedDefinition chained) {
            return compileChained(chained, references);
        }
        if (plan instanceof DagDefinition dag) {
            return compileDag(dag, references);
        }
        throw new IllegalArgumentException(PLAN_UNKNOWN + plan.getClass().getName());
    }

    /**
     * 编译链式定义，并校验阶段引用的模型渠道与工具存在。
     *
     * @param definition  链式定义
     * @param references  引用清单
     * @return 链式计划
     */
    private static ExecutionPlan compileChained(ChainedDefinition definition, DefinitionReferences references) {
        List<ExecutionPlan.StagePlan> stages = new ArrayList<>(definition.stages().size());
        for (ChainedDefinition.Stage stage : definition.stages()) {
            if (!references.modelChannels().contains(stage.modelChannel())) {
                throw new IllegalArgumentException(STAGE_MODEL_UNKNOWN + stage.modelChannel());
            }
            for (String tool : stage.tools()) {
                if (!references.tools().contains(tool)) {
                    throw new IllegalArgumentException(STAGE_TOOL_UNKNOWN + tool);
                }
            }
            ChainedDefinition.Gate gate = stage.gate();
            stages.add(new ExecutionPlan.StagePlan(stage.name(), stage.modelChannel(), stage.systemPrompt(),
                    stage.tools(), gate == null ? null : gate.instruction(),
                    gate == null ? Set.of() : gate.targets(), gate == null ? null : gate.onInvalid(),
                    stage.skippable()));
        }
        return ExecutionPlan.chained(stages);
    }

    /**
     * 编译 DAG 定义，并校验节点引用的模型渠道、工具与谓词存在。
     *
     * @param definition  DAG 定义
     * @param references  引用清单
     * @return DAG 计划
     */
    private static ExecutionPlan compileDag(DagDefinition definition, DefinitionReferences references) {
        List<ExecutionPlan.NodePlan> nodes = new ArrayList<>(definition.nodes().size());
        for (DagDefinition.Node node : definition.nodes()) {
            checkReference(node, references);
            nodes.add(new ExecutionPlan.NodePlan(node.id(), node.type(), node.reference(), node.inputs(),
                    node.outputKey(), node.write(), node.timeout(), node.maxRetries(), node.budget(),
                    predecessors(node.id(), definition.edges())));
        }
        List<ExecutionPlan.EdgePlan> edges = new ArrayList<>(definition.edges().size());
        for (DagDefinition.Edge edge : definition.edges()) {
            edges.add(new ExecutionPlan.EdgePlan(edge.from(), edge.to()));
        }
        return ExecutionPlan.dag(nodes, edges);
    }

    /**
     * 按节点类型校验它引用的工具、模型渠道或谓词存在。
     *
     * @param node       节点
     * @param references 引用清单
     */
    private static void checkReference(DagDefinition.Node node, DefinitionReferences references) {
        if (node.type() == DagDefinition.NodeType.TOOL && !references.tools().contains(node.reference())) {
            throw new IllegalArgumentException(NODE_TOOL_UNKNOWN + node.reference());
        }
        if (node.type() == DagDefinition.NodeType.TOOL && references.writeTools().contains(node.reference())
                && !node.write()) {
            throw new IllegalArgumentException(NODE_WRITE_UNDECLARED + node.reference());
        }
        if (node.type() == DagDefinition.NodeType.MODEL && !references.modelChannels().contains(node.reference())) {
            throw new IllegalArgumentException(NODE_MODEL_UNKNOWN + node.reference());
        }
        if (node.type() == DagDefinition.NodeType.RULE && !references.predicates().contains(node.reference())) {
            throw new IllegalArgumentException(NODE_PREDICATE_UNKNOWN + node.reference());
        }
    }

    /**
     * 取一个节点的全部直接前驱。
     *
     * @param nodeId 节点标识
     * @param edges  依赖边
     * @return 直接前驱标识，按声明顺序
     */
    private static Set<String> predecessors(String nodeId, List<DagDefinition.Edge> edges) {
        Set<String> predecessors = new LinkedHashSet<>();
        for (DagDefinition.Edge edge : edges) {
            if (edge.to().equals(nodeId)) {
                predecessors.add(edge.from());
            }
        }
        return predecessors;
    }
}
