package io.github.ggbnffj.holdfast.port;

import java.util.concurrent.Flow;

/**
 * 模型端口：内核与模型服务之间的扩展点。
 *
 * 职责说明：
 * 内核按需拉取一次流式对话。响应使用 JDK 自带的响应式流接口：内核暂时处理不过来时，模型服务端不会无界堆积。
 * 内置的 OpenAI 兼容适配器在 model-openai 制品里，测试使用脚本化假模型。
 *
 * 约束说明：
 * 实现必须把供应商的错误映射成带类别的 ModelException，不把原始报文透传给内核。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public interface ModelPort {

    /**
     * 发起一次流式对话。
     *
     * @param request 模型输入
     * @return 片段的流：依次给出文本增量，以 Completed 结束；失败时以 ModelException 出错
     */
    Flow.Publisher<ModelChunk> stream(ModelRequest request);
}
