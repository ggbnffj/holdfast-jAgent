package io.github.ggbnffj.holdfast.port;

import java.util.List;
import java.util.Objects;

/**
 * 模型输入：这一次真正发给模型的内容。
 *
 * 职责说明：
 * 由条目装配出来，可以裁剪。系统提示词单列，对话消息按顺序排列，模型可见的工具描述另列。
 *
 * @param systemPrompt 系统提示词
 * @param messages     对话消息，按顺序
 * @param tools        模型可见的工具描述，没有工具时为空列表
 * @author liushuo
 * @date 2026/12/05
 */
public record ModelRequest(String systemPrompt, List<ModelMessage> messages, List<ToolSpec> tools) {

    /** 对话消息缺失时报告的原因。 */
    private static final String MESSAGES_REQUIRED = "对话消息不能为空";

    /**
     * 校验并冻结消息与工具列表，之后不可修改。
     */
    public ModelRequest {
        Objects.requireNonNull(systemPrompt, "系统提示词不能为空");
        Objects.requireNonNull(messages, MESSAGES_REQUIRED);
        messages = List.copyOf(messages);
        tools = tools == null ? List.of() : List.copyOf(tools);
    }

    /**
     * 不带工具的模型输入。
     *
     * @param systemPrompt 系统提示词
     * @param messages     对话消息
     */
    public ModelRequest(String systemPrompt, List<ModelMessage> messages) {
        this(systemPrompt, messages, List.of());
    }
}
