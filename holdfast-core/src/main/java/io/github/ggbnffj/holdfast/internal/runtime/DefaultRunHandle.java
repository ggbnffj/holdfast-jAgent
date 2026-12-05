package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.port.RunId;

import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

/**
 * 运行句柄的默认实现：绑着一个运行的标识与它的两路信号。
 *
 * 职责说明：
 * 句柄是值对象，不持有内核，也不驱动执行。事件流与最终结果都来自受理时创建的信号，
 * 所以句柄可以先于运行开始就交到调用方手里。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class DefaultRunHandle implements RunHandle {

    /** 运行标识。 */
    private final RunId runId;

    /** 这个运行的事件流与最终结果。 */
    private final RunSignals signals;

    /**
     * 用运行标识与它的信号构造。
     *
     * @param runId   运行标识
     * @param signals 事件流与最终结果
     */
    DefaultRunHandle(RunId runId, RunSignals signals) {
        this.runId = Objects.requireNonNull(runId, "运行标识不能为空");
        this.signals = Objects.requireNonNull(signals, "信号不能为空");
    }

    /**
     * 运行标识。
     *
     * @return 运行标识
     */
    @Override
    public RunId runId() {
        return runId;
    }

    /**
     * 事件流。
     *
     * @return 事件流的发布者
     */
    @Override
    public Flow.Publisher<AgentEvent> events() {
        return signals.events();
    }

    /**
     * 最终结果。
     *
     * @return 以最终结果完成的阶段
     */
    @Override
    public CompletionStage<RunOutcome> outcome() {
        return signals.outcome();
    }
}
