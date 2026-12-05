package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;

import java.util.Objects;

/**
 * 工具上下文：内核在每次工具调用时显式交给工具方法的调用者身份与幂等键。
 *
 * 职责说明：
 * 调用者身份在受理时解析一次、记在运行记录上，之后随每次工具调用原样传递，不从线程上下文取。
 * 幂等键由内核生成，即运行标识加调用标识；同一运行的同一次调用重复执行时得到同一个键，
 * 工具据此实现幂等与去重。工具方法声明一个本类型的参数即可拿到它，这个参数不进入模型可见的参数结构。
 *
 * 约束说明：
 * 一个工具方法至多声明一个上下文参数，且不能同时给它加 ToolParam。本类型是只读值对象，
 * 幂等键对工具是不透明的去重键，工具不应依赖它的文本形式做解析。
 *
 * @param callerRef 调用者标识
 * @param agentKey  智能体键
 * @param runId     运行标识
 * @param callId    调用标识
 * @author liushuo
 * @date 2026/12/06
 */
public record ToolContext(String callerRef, String agentKey, RunId runId, String callId) {

    /** 调用者标识、智能体键、运行标识或调用标识缺失时报告的原因。 */
    private static final String REQUIRED = "调用者标识、智能体键、运行标识与调用标识都不能为空";

    /** 文本项为空白时报告的原因。 */
    private static final String BLANK = "调用者标识、智能体键与调用标识不能为空白";

    /**
     * 校验各组成部分存在且文本项不为空白。
     */
    public ToolContext {
        Objects.requireNonNull(callerRef, REQUIRED);
        Objects.requireNonNull(agentKey, REQUIRED);
        Objects.requireNonNull(runId, REQUIRED);
        Objects.requireNonNull(callId, REQUIRED);
        if (callerRef.isBlank() || agentKey.isBlank() || callId.isBlank()) {
            throw new IllegalArgumentException(BLANK);
        }
    }

    /**
     * 内核为这次调用生成的工具幂等键：运行标识加调用标识。
     *
     * @return 工具幂等键
     */
    public ToolIdempotencyKey idempotencyKey() {
        return new ToolIdempotencyKey(runId, callId);
    }
}
