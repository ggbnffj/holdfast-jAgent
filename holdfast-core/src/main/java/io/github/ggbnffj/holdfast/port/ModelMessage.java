package io.github.ggbnffj.holdfast.port;

import java.util.List;
import java.util.Objects;

/**
 * 一条模型输入消息：由某条条目投影而来。
 *
 * 职责说明：
 * 条目是事实，消息是发给模型看的投影，两者分开。条目可以被裁剪或替换，投影随之变化。
 * 用户与助手消息带文本，助手消息还可以带工具调用；工具结果消息用调用标识与调用配对。
 *
 * @param role       角色
 * @param content    文本内容，工具结果时是结果正文
 * @param toolCalls  助手消息里的工具调用，其他角色为空列表
 * @param toolCallId 工具结果消息对应的调用标识，其他角色为空
 * @author liushuo
 * @date 2026/12/05
 */
public record ModelMessage(Role role, String content, List<ToolCall> toolCalls, String toolCallId) {

    /** 消息内容缺失时报告的原因。 */
    private static final String CONTENT_REQUIRED = "消息内容不能为空";

    /** 工具结果消息缺少调用标识时报告的原因。 */
    private static final String CALL_ID_REQUIRED = "工具结果消息必须带调用标识";

    /**
     * 校验角色与内容都存在，工具调用列表冻结；工具结果消息必须带调用标识。
     */
    public ModelMessage {
        Objects.requireNonNull(role, "消息角色不能为空");
        Objects.requireNonNull(content, CONTENT_REQUIRED);
        toolCalls = toolCalls == null ? List.of() : List.copyOf(toolCalls);
        if (role == Role.TOOL && (toolCallId == null || toolCallId.isBlank())) {
            throw new IllegalArgumentException(CALL_ID_REQUIRED);
        }
    }

    /**
     * 造一条用户消息。
     *
     * @param text 文本内容
     * @return 用户消息
     */
    public static ModelMessage user(String text) {
        return new ModelMessage(Role.USER, text, List.of(), null);
    }

    /**
     * 造一条不带工具调用的助手消息。
     *
     * @param text 文本内容
     * @return 助手消息
     */
    public static ModelMessage assistant(String text) {
        return assistant(text, List.of());
    }

    /**
     * 造一条带工具调用的助手消息。
     *
     * @param text  文本内容
     * @param calls 工具调用
     * @return 助手消息
     */
    public static ModelMessage assistant(String text, List<ToolCall> calls) {
        return new ModelMessage(Role.ASSISTANT, text, calls, null);
    }

    /**
     * 造一条工具结果消息。
     *
     * @param callId  调用标识
     * @param content 结果正文
     * @return 工具结果消息
     */
    public static ModelMessage toolResult(String callId, String content) {
        return new ModelMessage(Role.TOOL, content, List.of(), callId);
    }

    /**
     * 消息的角色。
     */
    public enum Role {

        /** 用户输入。 */
        USER,

        /** 助手回复，可以带工具调用。 */
        ASSISTANT,

        /** 工具结果。 */
        TOOL
    }
}
