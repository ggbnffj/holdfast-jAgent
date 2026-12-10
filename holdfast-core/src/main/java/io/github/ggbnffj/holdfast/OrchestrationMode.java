package io.github.ggbnffj.holdfast;

/**
 * 编排模式：内核按哪种策略执行一次运行。
 *
 * 职责说明：
 * 模式写在智能体定义里，运行钉住它所属配置快照。三种模式都有执行策略：ReAct 由模型逐回合决定，
 * 链式按阶段推进，DAG 按依赖调度节点。不受支持的模式会在受理时明确拒绝，不会静默当作 ReAct 运行。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public enum OrchestrationMode {

    /** 推理与行动交替：模型每一回合决定回复还是调用工具。 */
    REACT,

    /** 固定阶段：按阶段列表推进，每个阶段内是有界 ReAct。 */
    CHAINED,

    /** 有向无环图：按依赖调度节点，只读分支可以并行。 */
    DAG
}
