package io.github.ggbnffj.holdfast;

/**
 * 编排模式：内核按哪种策略执行一次运行。
 *
 * 职责说明：
 * 模式写在智能体定义里，运行钉住它所属配置快照。一期只实现 ReAct，其余模式在后续阶段加入。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public enum OrchestrationMode {

    /** 推理与行动交替：模型每一回合决定回复还是调用工具。 */
    REACT
}
