package io.github.ggbnffj.holdfast.model.openai;

/**
 * 模型诊断事件：适配器在流式解析里做了一次宽容，就报告一条计数。
 *
 * 职责说明：
 * 这是适配器与遥测之间的接缝。一期只在这里计数，指标适配在遥测票里接到同一个接口上；
 * 实现必须立即返回，不得阻塞模型流，也不得把事件内容写进日志正文。
 *
 * 约束说明：
 * 事件只带宽容种类这一低基数维度，不带会话标识、运行标识或对话正文。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@FunctionalInterface
public interface ModelDiagnostics {

    /** 什么也不做的实现，用于没有接入遥测的场景。 */
    ModelDiagnostics NONE = leniency -> {
    };

    /**
     * 报告一次宽容。
     *
     * @param leniency 宽容种类
     */
    void lenient(ModelLeniency leniency);
}
