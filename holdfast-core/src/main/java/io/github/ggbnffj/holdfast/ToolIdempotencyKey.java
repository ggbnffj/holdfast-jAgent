package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.RunId;

import java.util.Objects;

/**
 * 工具幂等键：由运行标识与调用标识组成的不可变值对象。
 *
 * 职责说明：
 * 内核为每次工具调用生成这个键，经 ToolContext 交给工具方法。同一运行的同一次调用重复执行时键不变，
 * 工具据此实现幂等与去重。它与受理幂等键（调用者加请求标识，见 port.IdempotencyKey）不是同一个概念。
 *
 * 约束说明：
 * 值对象可以直接作为去重表的键；需要落成文本时用 value()，其形式为「运行标识:调用标识」，对工具不透明。
 *
 * @param runId  运行标识
 * @param callId 调用标识
 * @author liushuo
 * @date 2026/12/06
 */
public record ToolIdempotencyKey(RunId runId, String callId) {

    /** 运行标识或调用标识缺失时报告的原因。 */
    private static final String REQUIRED = "运行标识与调用标识都不能为空";

    /** 调用标识为空白时报告的原因。 */
    private static final String BLANK = "调用标识不能为空白";

    /** 文本形式里连接运行标识与调用标识的分隔符。 */
    private static final String SEPARATOR = ":";

    /**
     * 校验两个组成部分存在，调用标识不为空白。
     */
    public ToolIdempotencyKey {
        Objects.requireNonNull(runId, REQUIRED);
        Objects.requireNonNull(callId, REQUIRED);
        if (callId.isBlank()) {
            throw new IllegalArgumentException(BLANK);
        }
    }

    /**
     * 键的文本形式：运行标识加调用标识。
     *
     * @return 形如「运行标识:调用标识」的文本
     */
    public String value() {
        return runId.value() + SEPARATOR + callId;
    }

    /**
     * 键的文本形式，便于日志与拼接。
     *
     * @return 形如「运行标识:调用标识」的文本
     */
    @Override
    public String toString() {
        return value();
    }
}
