package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolSpec;

import java.util.List;

/**
 * 编排策略的内部接缝：按智能体定义的编排模式执行一个回合。
 *
 * 职责说明：
 * 这是内核内部的部件，仅供内核自己的测试替换，不对外承诺，所以不在公开面上。运行内核按定义里的编排模式
 * 选一个策略，把定义、会话标识、会话条目、模型端口与这次运行的装配器交给它。一期只有 ReAct 一种实现。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public interface RunStrategy {

    /**
     * 执行一个回合：装配模型输入，调用模型，带回回复或失败。
     *
     * @param definition 运行钉住的智能体定义
     * @param sessionId  稳定的会话标识
     * @param entries    已落库的条目，按顺序号升序
     * @param model      定义所指渠道的模型端口
     * @param observer   实时增量与空闲时刻的观察者
     * @param tools      模型可见的工具描述
     * @param assembler  这次运行的装配器，带规模估算的校准状态
     * @return 这个回合的结果
     */
    TurnResult run(AgentDefinition definition, SessionId sessionId, List<Entry> entries, ModelPort model,
            ModelStreamObserver observer, List<ToolSpec> tools, ModelInputAssembler assembler);
}
