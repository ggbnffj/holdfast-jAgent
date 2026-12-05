package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;

import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.function.Function;

/**
 * 运行句柄的默认实现：绑着一个运行的标识与它的两路信号。
 *
 * 职责说明：
 * 句柄不持有内核，也不驱动执行。事件流与最终结果都来自受理时创建的信号，
 * 取消只经一个回调转给内核，所以句柄可以先于运行开始就交到调用方手里。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class DefaultRunHandle implements RunHandle {

    /** 运行标识。 */
    private final RunId runId;

    /** 这个运行的事件流与最终结果。 */
    private final RunSignals signals;

    /** 取消回调，把原因转给内核。 */
    private final Function<String, RunStatus> cancelAction;

    /** 受理时前面排队的运行数。 */
    private final int queuePosition;

    /** 是否命中幂等键返回了已有的运行。 */
    private final boolean duplicate;

    /**
     * 用运行标识、信号、取消回调与受理结果构造。
     *
     * @param runId         运行标识
     * @param signals       事件流与最终结果
     * @param cancelAction  取消回调
     * @param queuePosition 前面排队的运行数
     * @param duplicate     是否命中幂等键返回了已有的运行
     */
    DefaultRunHandle(RunId runId, RunSignals signals, Function<String, RunStatus> cancelAction, int queuePosition,
            boolean duplicate) {
        this.runId = Objects.requireNonNull(runId, "运行标识不能为空");
        this.signals = Objects.requireNonNull(signals, "信号不能为空");
        this.cancelAction = Objects.requireNonNull(cancelAction, "取消回调不能为空");
        this.queuePosition = queuePosition;
        this.duplicate = duplicate;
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
     * 受理时前面排队的运行数。接口说明见运行句柄。
     *
     * @return 前面排队的运行数
     */
    @Override
    public int queuePosition() {
        return queuePosition;
    }

    /**
     * 这次受理是否命中幂等键返回了已有的运行。接口说明见运行句柄。
     *
     * @return 重复受理时为 true
     */
    @Override
    public boolean duplicate() {
        return duplicate;
    }

    /**
     * 取消这次运行。接口说明见运行句柄。
     *
     * @param reason 取消原因
     * @return 调用返回时的运行状态
     */
    @Override
    public RunStatus cancel(String reason) {
        Objects.requireNonNull(reason, "取消原因不能为空");
        return cancelAction.apply(reason);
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
