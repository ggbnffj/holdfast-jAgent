package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.DagDefinition;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * DAG 执行计划：按依赖消费内部执行计划，不执行任何节点。
 *
 * 职责说明：
 * 由编译器产出的内部计划包一层，提供按标识定位节点、取前驱与后继、取汇总节点这些只读能力。
 * 节点执行、模型与工具调用都由运行层完成，本类不碰存储、预算或治理。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。计划必须是 DAG 类型且至少有一个节点，依赖边两端的节点必须存在。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class DagPlan {

    /** 计划类型不是 DAG 时报告的原因。 */
    private static final String KIND_REQUIRED = "DAG 执行计划的类型必须是 DAG";

    /** 计划没有节点时报告的原因。 */
    private static final String NODES_REQUIRED = "DAG 执行计划至少需要一个节点";

    /** 依赖边引用了不存在的节点时报告的原因。 */
    private static final String EDGE_UNKNOWN = "DAG 执行计划的依赖边引用了不存在的节点：";

    /** 节点列表，按定义顺序。 */
    private final List<ExecutionPlan.NodePlan> nodes;

    /** 节点标识到节点的映射，按定义顺序。 */
    private final Map<String, ExecutionPlan.NodePlan> byId;

    /** 节点标识到后继节点标识的映射。 */
    private final Map<String, Set<String>> successors;

    /** 节点标识到前驱节点标识的映射。 */
    private final Map<String, Set<String>> predecessors;

    /**
     * 包住一份已经编译的 DAG 执行计划，并建好前后驱索引。
     *
     * @param plan 已经编译的 DAG 执行计划
     */
    private DagPlan(ExecutionPlan plan) {
        if (plan.kind() != ExecutionPlan.Kind.DAG) {
            throw new IllegalArgumentException(KIND_REQUIRED);
        }
        if (plan.nodes().isEmpty()) {
            throw new IllegalArgumentException(NODES_REQUIRED);
        }
        this.nodes = List.copyOf(plan.nodes());
        this.byId = new LinkedHashMap<>(nodes.size());
        this.successors = new LinkedHashMap<>(nodes.size());
        this.predecessors = new LinkedHashMap<>(nodes.size());
        for (ExecutionPlan.NodePlan node : nodes) {
            byId.put(node.id(), node);
            successors.put(node.id(), new LinkedHashSet<>());
            predecessors.put(node.id(), new LinkedHashSet<>());
        }
        for (ExecutionPlan.EdgePlan edge : plan.edges()) {
            if (!byId.containsKey(edge.from()) || !byId.containsKey(edge.to())) {
                throw new IllegalArgumentException(EDGE_UNKNOWN + edge.from() + " -> " + edge.to());
            }
            successors.get(edge.from()).add(edge.to());
            predecessors.get(edge.to()).add(edge.from());
        }
    }

    /**
     * 由一份已经编译的 DAG 执行计划构造。
     *
     * @param plan 执行计划
     * @return DAG 计划
     */
    public static DagPlan from(ExecutionPlan plan) {
        return new DagPlan(Objects.requireNonNull(plan, "执行计划不能为空"));
    }

    /**
     * 编译一份 DAG 定义并包成 DAG 计划。
     *
     * @param definition DAG 定义
     * @param references 可用的模型渠道、工具与谓词
     * @return DAG 计划
     */
    public static DagPlan compile(DagDefinition definition, DefinitionReferences references) {
        return from(ExecutionPlanCompiler.compile(definition, references));
    }

    /**
     * 全部节点，按定义顺序。
     *
     * @return 节点计划
     */
    public List<ExecutionPlan.NodePlan> nodes() {
        return nodes;
    }

    /**
     * 全部节点标识，按定义顺序。
     *
     * @return 节点标识
     */
    public List<String> ids() {
        return new ArrayList<>(byId.keySet());
    }

    /**
     * 按标识取节点。
     *
     * @param id 节点标识
     * @return 节点计划
     * @throws IllegalArgumentException 没有这个节点
     */
    public ExecutionPlan.NodePlan node(String id) {
        ExecutionPlan.NodePlan node = byId.get(id);
        if (node == null) {
            throw new IllegalArgumentException(EDGE_UNKNOWN + id);
        }
        return node;
    }

    /**
     * 是否包含这个节点。
     *
     * @param id 节点标识
     * @return 包含时为 true
     */
    public boolean contains(String id) {
        return byId.containsKey(id);
    }

    /**
     * 一个节点的直接前驱。
     *
     * @param id 节点标识
     * @return 前驱节点标识，按依赖边声明顺序
     */
    public Set<String> predecessors(String id) {
        return Set.copyOf(predecessors.getOrDefault(id, Set.of()));
    }

    /**
     * 一个节点的直接后继。
     *
     * @param id 节点标识
     * @return 后继节点标识，按依赖边声明顺序
     */
    public Set<String> successors(String id) {
        return Set.copyOf(successors.getOrDefault(id, Set.of()));
    }

    /**
     * 汇总节点：没有后继的节点，运行结果由它们决定。
     *
     * @return 汇总节点，按定义顺序
     */
    public List<ExecutionPlan.NodePlan> sinks() {
        List<ExecutionPlan.NodePlan> sinks = new ArrayList<>();
        for (ExecutionPlan.NodePlan node : nodes) {
            if (successors.get(node.id()).isEmpty()) {
                sinks.add(node);
            }
        }
        return sinks;
    }
}
