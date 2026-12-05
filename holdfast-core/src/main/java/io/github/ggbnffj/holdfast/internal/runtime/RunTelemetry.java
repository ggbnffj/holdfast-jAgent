package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.port.RunId;

import java.time.Instant;

/**
 * 运行遥测：取消协议的三个时刻与遗留调用。
 *
 * 职责说明：
 * 取消受理、停止输出、后台清理完成分别发一条事件，超过宽限仍未退出的工具单独发一条遗留事件。
 * 一期只有日志实现；指标适配在遥测票里接到同一组事件上。事件只带元数据，不带对话正文。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。实现必须立即返回，不得阻塞运行线程。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public interface RunTelemetry {

    /**
     * 取消受理：取消事实首次登记到运行行上。默认什么也不做。
     *
     * @param runId  运行标识
     * @param at     受理时刻
     * @param reason 调用方给出的原因
     */
    default void cancelAccepted(RunId runId, Instant at, String reason) {
    }

    /**
     * 停止输出：运行在安全点停止后续输出与派发。默认什么也不做。
     *
     * @param runId 运行标识
     * @param at    停止时刻
     */
    default void outputStopped(RunId runId, Instant at) {
    }

    /**
     * 后台清理完成：终态已写，执行权已释放。默认什么也不做。
     *
     * @param runId     运行标识
     * @param at        清理完成时刻
     * @param leftovers 仍未退出的在途工具数
     */
    default void cleanupCompleted(RunId runId, Instant at, int leftovers) {
    }

    /**
     * 遗留调用：工具超过宽限时间仍未退出。默认什么也不做。
     *
     * @param runId         运行标识
     * @param callId        调用标识
     * @param elapsedMillis 取消后已经等待的毫秒数
     */
    default void toolLeftBehind(RunId runId, String callId, long elapsedMillis) {
    }
}
