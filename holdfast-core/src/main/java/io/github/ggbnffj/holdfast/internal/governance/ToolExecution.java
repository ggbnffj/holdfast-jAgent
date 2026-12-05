package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.port.ToolStatus;

import java.util.Objects;
import java.util.concurrent.CompletionStage;

/**
 * 一次工具执行的结果：调用结论，加上工具方法真正退出的信号。
 *
 * 职责说明：
 * 正常结束时退出信号早已完成，运行层不需要等。取消时工具线程收到中断，退出信号在工具方法真正返回
 * 或抛出时完成；运行层据此判断在宽限时间内有没有退出，没退出就是遗留。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。退出信号在工具从未启动时是已经完成的。
 *
 * @param invocation 调用结论
 * @param callId     调用标识，遗留遥测使用
 * @param exit       工具方法退出时完成的信号
 * @author liushuo
 * @date 2026/12/06
 */
public record ToolExecution(ToolInvocation invocation, String callId, CompletionStage<Void> exit) {

    /**
     * 校验各组成部分存在。
     */
    public ToolExecution {
        Objects.requireNonNull(invocation, "调用结论不能为空");
        Objects.requireNonNull(callId, "调用标识不能为空");
        Objects.requireNonNull(exit, "退出信号不能为空");
    }

    /**
     * 运行是否因取消而没有结果。
     *
     * @return 结论是已取消时为 true
     */
    public boolean cancelled() {
        return invocation.status() == ToolStatus.CANCELLED;
    }
}
