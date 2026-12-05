package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.port.ToolStatus;

import java.util.Objects;

/**
 * 一次工具调用的结论：终态、回传模型的正文与是否截断。
 *
 * 职责说明：
 * 参数校验失败、超时、工具抛异常与成功都用同一个形状表达。正文直接进入工具结果条目，并随下一次模型输入回传。
 *
 * 约束说明：
 * 状态不能是运行中；正文不能为空。属于内核内部，不在公开面上。
 *
 * @param status    终态
 * @param content   结果正文或错误说明
 * @param truncated 落库时是否截断过
 * @author liushuo
 * @date 2026/12/06
 */
public record ToolInvocation(ToolStatus status, String content, boolean truncated) {

    /** 状态不能是运行中。 */
    private static final String NOT_TERMINAL = "工具调用的结论不能是运行中";

    /**
     * 校验状态是终态、正文存在。
     */
    public ToolInvocation {
        Objects.requireNonNull(status, "工具状态不能为空");
        Objects.requireNonNull(content, "结果正文不能为空");
        if (status == ToolStatus.RUNNING) {
            throw new IllegalArgumentException(NOT_TERMINAL);
        }
    }

    /**
     * 一次成功调用。
     *
     * @param content   结果正文
     * @param truncated 是否截断过
     * @return 结论
     */
    public static ToolInvocation succeeded(String content, boolean truncated) {
        return new ToolInvocation(ToolStatus.SUCCEEDED, content, truncated);
    }

    /**
     * 一次参数校验失败。
     *
     * @param content 错误说明
     * @return 结论
     */
    public static ToolInvocation invalid(String content) {
        return new ToolInvocation(ToolStatus.INVALID_ARGUMENTS, content, false);
    }

    /**
     * 一次失败调用。
     *
     * @param content 错误说明
     * @return 结论
     */
    public static ToolInvocation failed(String content) {
        return new ToolInvocation(ToolStatus.FAILED, content, false);
    }

    /**
     * 一次超时调用。
     *
     * @param content 错误说明
     * @return 结论
     */
    public static ToolInvocation timedOut(String content) {
        return new ToolInvocation(ToolStatus.TIMEOUT, content, false);
    }

    /**
     * 一次因运行取消而没有结果的调用。
     *
     * @param content 取消说明
     * @return 结论
     */
    public static ToolInvocation cancelled(String content) {
        return new ToolInvocation(ToolStatus.CANCELLED, content, false);
    }
}
