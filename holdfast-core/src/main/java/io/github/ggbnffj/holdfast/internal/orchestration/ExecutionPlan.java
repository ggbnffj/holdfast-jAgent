package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.DagDefinition;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 内部执行计划：链式定义与 DAG 定义编译后的统一模型。
 *
 * 职责说明：
 * 只描述要执行的阶段或节点、依赖与引用，不执行任何内容，也不进入公开面。调度器从它读取阶段顺序、
 * 节点依赖、输入映射与预算，再复用一期的模型、工具、台账与治理原语。
 *
 * 约束说明：
 * 属于内核内部，宿主不得依赖。计划由编译器产生，构造时只做不可变复制，不再重复定义校验。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public record ExecutionPlan(Kind kind, List<StagePlan> stages, List<NodePlan> nodes, List<EdgePlan> edges) {

    /**
     * 冻结阶段、节点与依赖边，并按计划类型把不适用的部分留空。
     */
    public ExecutionPlan {
        Objects.requireNonNull(kind, "执行计划类型不能为空");
        stages = stages == null ? List.of() : List.copyOf(stages);
        nodes = nodes == null ? List.of() : List.copyOf(nodes);
        edges = edges == null ? List.of() : List.copyOf(edges);
    }

    /**
     * 由链式阶段生成一份链式计划。
     *
     * @param stages 编译后的阶段
     * @return 链式计划
     */
    public static ExecutionPlan chained(List<StagePlan> stages) {
        return new ExecutionPlan(Kind.CHAINED, stages, List.of(), List.of());
    }

    /**
     * 由 DAG 节点与依赖边生成一份 DAG 计划。
     *
     * @param nodes 编译后的节点
     * @param edges 编译后的依赖边
     * @return DAG 计划
     */
    public static ExecutionPlan dag(List<NodePlan> nodes, List<EdgePlan> edges) {
        return new ExecutionPlan(Kind.DAG, List.of(), nodes, edges);
    }

    /**
     * 计划类型。
     *
     * @author liushuo
     * @date 2026/12/08
     */
    public enum Kind {

        /** 链式计划。 */
        CHAINED,

        /** DAG 计划。 */
        DAG
    }

    /**
     * 编译后的一个链式阶段。
     *
     * @param name            阶段名
     * @param modelChannel    模型渠道
     * @param systemPrompt    系统指令
     * @param tools           工具子集
     * @param gateInstruction 门槛指令，没有门槛时为空
     * @param gateTargets     门槛允许的转移目标
     * @param gatePolicy      门槛无效输出策略，没有门槛时为空
     * @param skippable       是否允许被跳过
     */
    public record StagePlan(String name, String modelChannel, String systemPrompt, Set<String> tools,
            String gateInstruction, Set<String> gateTargets, ChainedDefinition.InvalidGatePolicy gatePolicy,
            boolean skippable) {
    }

    /**
     * 编译后的一个 DAG 节点。
     *
     * @param id         节点标识
     * @param type       节点类型
     * @param reference  工具名、模型渠道或谓词名
     * @param inputs     输入映射
     * @param outputKey  输出键
     * @param write      是否写节点
     * @param timeout    节点超时，可以为空
     * @param maxRetries 重试次数
     * @param budget     节点预算，可以为空
     * @param dependsOn  直接前驱节点标识
     */
    public record NodePlan(String id, DagDefinition.NodeType type, String reference, Map<String, String> inputs,
            String outputKey, boolean write, Duration timeout, int maxRetries, Budget budget,
            Set<String> dependsOn) {
    }

    /**
     * 编译后的一条依赖边。
     *
     * @param from 起点节点标识
     * @param to   终点节点标识
     */
    public record EdgePlan(String from, String to) {
    }
}
