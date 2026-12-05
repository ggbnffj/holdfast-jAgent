package io.github.ggbnffj.holdfast.port;

import java.util.List;
import java.util.Objects;

/**
 * 模型输入：这一次真正发给模型的内容。
 *
 * 职责说明：
 * 由条目装配出来，可以裁剪。系统提示词单列，对话消息按顺序排列。
 *
 * @param systemPrompt 系统提示词
 * @param messages     对话消息，按顺序
 * @author liushuo
 * @date 2026/12/05
 */
public record ModelRequest(String systemPrompt, List<ModelMessage> messages) {

    /** 对话消息缺失时报告的原因。 */
    private static final String MESSAGES_REQUIRED = "对话消息不能为空";

    /**
     * 校验并冻结消息列表，之后不可修改。
     */
    public ModelRequest {
        Objects.requireNonNull(systemPrompt, "系统提示词不能为空");
        Objects.requireNonNull(messages, MESSAGES_REQUIRED);
        messages = List.copyOf(messages);
    }
}
