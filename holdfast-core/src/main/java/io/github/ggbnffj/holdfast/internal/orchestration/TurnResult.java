package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.Usage;

/**
 * 一个回合的结果：模型要么给了回复，要么调用失败。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上，只在编排层与运行层之间传递。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public sealed interface TurnResult permits TurnResult.Replied, TurnResult.Failed {

    /**
     * 模型给了回复。
     *
     * @param text  回复的完整文本
     * @param usage 这次响应的用量
     */
    record Replied(String text, Usage usage) implements TurnResult {
    }

    /**
     * 模型调用失败。
     *
     * @param category 错误类别，决定内核怎么处置
     * @param detail   说明，供日志与排查使用
     */
    record Failed(ModelErrorCategory category, String detail) implements TurnResult {
    }
}
