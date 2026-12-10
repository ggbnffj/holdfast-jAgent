package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.CancellationToken;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;

import java.util.Objects;

/**
 * 工具上下文：内核在每次工具调用时显式交给工具方法的调用者身份与幂等键。
 *
 * 职责说明：
 * 调用者身份在受理时解析一次、记在运行记录上，之后随每次工具调用原样传递，不从线程上下文取。
 * 运行标识是当前这次执行所属的运行：条目与台账都记在这个运行下。幂等键由内核显式给出，默认是
 * 当前运行标识加调用标识；后继运行重试对账裁决时，运行标识仍是后继运行，幂等键则指回原运行的那次调用，
 * 让工具按原键去重，又不把工具结果错记到已失败的原运行上。取消令牌随运行取消变为已取消，
 * 长循环里的工具应当轮询它；工具线程同时会收到线程中断，两路信号都要检查。工具方法声明一个本类型的参数即可拿到这些，
 * 这个参数不进入模型可见的参数结构。
 *
 * 约束说明：
 * 一个工具方法至多声明一个上下文参数，且不能同时给它加 ToolParam。本类型是只读值对象，
 * 幂等键对工具是不透明的去重键，工具不应依赖它的文本形式做解析。
 *
 * @param callerRef    调用者标识
 * @param agentKey     智能体键
 * @param runId        当前执行所属的运行标识，台账与条目都归它
 * @param callId       调用标识
 * @param idempotencyKey 工具幂等键，默认是当前运行加调用标识；对账重试时指回原调用
 * @param cancellation 取消令牌，没有取消时是未取消令牌
 * @author liushuo
 * @date 2026/12/06
 */
public record ToolContext(String callerRef, String agentKey, RunId runId, String callId,
        ToolIdempotencyKey idempotencyKey, CancellationToken cancellation) {

    /** 调用者标识、智能体键、运行标识、调用标识或幂等键缺失时报告的原因。 */
    private static final String REQUIRED = "调用者标识、智能体键、运行标识、调用标识与幂等键都不能为空";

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
        Objects.requireNonNull(idempotencyKey, REQUIRED);
        Objects.requireNonNull(cancellation, "取消令牌不能为空");
        if (callerRef.isBlank() || agentKey.isBlank() || callId.isBlank()) {
            throw new IllegalArgumentException(BLANK);
        }
    }

    /**
     * 幂等键取当前运行标识加调用标识的上下文。
     *
     * @param callerRef    调用者标识
     * @param agentKey     智能体键
     * @param runId        当前执行所属的运行标识
     * @param callId       调用标识
     * @param cancellation 取消令牌
     */
    public ToolContext(String callerRef, String agentKey, RunId runId, String callId,
            CancellationToken cancellation) {
        this(callerRef, agentKey, runId, callId, new ToolIdempotencyKey(runId, callId), cancellation);
    }

    /**
     * 不带取消令牌的上下文，令牌取永远未取消的那个。供不关心取消的调用方与测试使用。
     *
     * @param callerRef 调用者标识
     * @param agentKey  智能体键
     * @param runId     当前执行所属的运行标识
     * @param callId    调用标识
     */
    public ToolContext(String callerRef, String agentKey, RunId runId, String callId) {
        this(callerRef, agentKey, runId, callId, CancellationToken.none());
    }
}
