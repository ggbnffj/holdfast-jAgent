package io.github.ggbnffj.holdfast.port;

import java.util.List;
import java.util.Objects;

/**
 * 模型输入：这一次真正发给模型的内容。
 *
 * 职责说明：
 * 由条目装配出来，可以裁剪。系统提示词按分区顺序拼好，对话消息按顺序排列，模型可见的工具描述另列。
 * 会话标识随每次请求携带，重试、压缩、换模型都不变，供模型侧做前缀缓存或按会话归组。
 * 来源清单记录每个注入片段来自哪里，只含元数据，不含额外正文。
 *
 * @param systemPrompt 系统提示词，稳定分区在前、易变分区在后
 * @param messages     对话消息，按顺序
 * @param tools        模型可见的工具描述，没有工具时为空列表
 * @param sessionId    稳定的会话标识，直接构造时可以为空
 * @param sources      每个注入片段的来源，按分区顺序
 * @author liushuo
 * @date 2026/12/05
 */
public record ModelRequest(String systemPrompt, List<ModelMessage> messages, List<ToolSpec> tools,
        SessionId sessionId, List<ContextSource> sources) {

    /** 对话消息缺失时报告的原因。 */
    private static final String MESSAGES_REQUIRED = "对话消息不能为空";

    /**
     * 校验并冻结消息、工具与来源列表，之后不可修改。
     */
    public ModelRequest {
        Objects.requireNonNull(systemPrompt, "系统提示词不能为空");
        Objects.requireNonNull(messages, MESSAGES_REQUIRED);
        messages = List.copyOf(messages);
        tools = tools == null ? List.of() : List.copyOf(tools);
        sources = sources == null ? List.of() : List.copyOf(sources);
    }

    /**
     * 不带工具的模型输入。
     *
     * @param systemPrompt 系统提示词
     * @param messages     对话消息
     */
    public ModelRequest(String systemPrompt, List<ModelMessage> messages) {
        this(systemPrompt, messages, List.of(), null, List.of());
    }

    /**
     * 带工具、不带会话标识与来源的模型输入。
     *
     * @param systemPrompt 系统提示词
     * @param messages     对话消息
     * @param tools        工具描述
     */
    public ModelRequest(String systemPrompt, List<ModelMessage> messages, List<ToolSpec> tools) {
        this(systemPrompt, messages, tools, null, List.of());
    }
}
