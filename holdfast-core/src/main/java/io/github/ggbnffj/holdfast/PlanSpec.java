package io.github.ggbnffj.holdfast;

/**
 * 执行计划规格：宿主显式提供的编排输入。
 *
 * 职责说明：
 * 这是链式定义与 DAG 定义的公共标记。内核受理时把它校验并编译成内部的执行计划，公开面只暴露输入，
 * 不暴露编译后的计划模型。请求级执行计划也使用这个接口。
 *
 * 约束说明：
 * 只允许内核已知的两种定义实现；宿主不得自行扩展，编排模式仍是枚举而不是 SPI。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public sealed interface PlanSpec permits ChainedDefinition, DagDefinition {

    /**
     * 这份规格对应的编排模式。
     *
     * @return 链式或 DAG
     */
    OrchestrationMode mode();
}
