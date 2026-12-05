package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ToolSpec;

import java.util.List;

/**
 * ReAct 策略：推理与行动交替。
 *
 * 职责说明：
 * 每个回合先装配模型输入，再调用模型。模型给出回复时回合结束；模型发起工具调用时执行工具并进入下一回合。
 * 目前只走通第一个分支：一次模型调用，给出回复即结束。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上，由运行内核按编排模式选用。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class ReActStrategy implements RunStrategy {

    /** 把条目投影成模型输入的装配器。 */
    private final ModelInputAssembler assembler = new ModelInputAssembler();

    /**
     * 创建一个 ReAct 策略，它不带状态，可以复用。
     */
    public ReActStrategy() {
    }

    /**
     * 装配模型输入并调用模型，带回回复或失败。接口说明见 RunStrategy。
     *
     * @param definition 运行钉住的智能体定义
     * @param entries    已落库的条目，按顺序号升序
     * @param model      定义所指渠道的模型端口
     * @param observer   实时增量与空闲时刻的观察者
     * @param tools      模型可见的工具描述
     * @return 这个回合的结果
     */
    @Override
    public TurnResult run(AgentDefinition definition, List<Entry> entries, ModelPort model,
            ModelStreamObserver observer, List<ToolSpec> tools) {
        return BlockingModelCall.call(model, assembler.assemble(definition, entries, tools), observer);
    }
}
