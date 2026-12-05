package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 模型发起的一次工具调用：调用标识、工具名与参数 JSON。
 *
 * 职责说明：
 * 模型端口把流式到达的工具调用增量拼成这个完整形式；内核用它写工具调用条目、执行工具，
 * 并在下一次模型输入里还原成助手消息的工具调用。
 *
 * 约束说明：
 * 调用标识在两次模型输入之间保持不变，内核据此把调用与结果配对。
 *
 * @param callId   调用标识
 * @param toolName 工具名
 * @param arguments 参数 JSON 文本
 * @author liushuo
 * @date 2026/12/06
 */
public record ToolCall(String callId, String toolName, String arguments) {

    /** 调用标识或工具名为空时报告的原因。 */
    private static final String ID_REQUIRED = "调用标识与工具名不能为空白";

    /**
     * 校验调用标识、工具名非空，参数文本存在。
     */
    public ToolCall {
        Objects.requireNonNull(callId, "调用标识不能为空");
        Objects.requireNonNull(toolName, "工具名不能为空");
        Objects.requireNonNull(arguments, "参数不能为空");
        if (callId.isBlank() || toolName.isBlank()) {
            throw new IllegalArgumentException(ID_REQUIRED);
        }
    }
}
