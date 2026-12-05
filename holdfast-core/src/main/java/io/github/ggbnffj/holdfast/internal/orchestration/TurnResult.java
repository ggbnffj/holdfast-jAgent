package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.List;

/**
 * 一个回合的结果：模型要么给了回复，要么调用失败。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上，只在编排层与运行层之间传递。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public sealed interface TurnResult permits TurnResult.Replied, TurnResult.Failed, TurnResult.Cancelled {

    /**
     * 模型给了回复，可以带工具调用。
     *
     * @param text         回复的完整文本
     * @param usage        这次响应的用量
     * @param toolCalls    模型发起的工具调用，按到达顺序
     * @param finishReason 结束原因，长度截断时带工具调用的整批调用不得执行
     */
    record Replied(String text, Usage usage, List<ToolCall> toolCalls, FinishReason finishReason)
            implements TurnResult {

        /**
         * 冻结工具调用列表。
         */
        public Replied {
            toolCalls = toolCalls == null ? List.of() : List.copyOf(toolCalls);
        }

        /**
         * 不带工具调用、正常结束的回复。
         *
         * @param text  回复文本
         * @param usage 用量
         */
        public Replied(String text, Usage usage) {
            this(text, usage, List.of(), FinishReason.STOP);
        }
    }

    /**
     * 模型调用失败。
     *
     * @param category 错误类别，决定内核怎么处置
     * @param detail   说明，供日志与排查使用
     */
    record Failed(ModelErrorCategory category, String detail) implements TurnResult {
    }

    /**
     * 等待模型输出期间运行被取消，这个回合没有结论。
     *
     * @author liushuo
     * @date 2026/12/06
     */
    record Cancelled() implements TurnResult {
    }
}
