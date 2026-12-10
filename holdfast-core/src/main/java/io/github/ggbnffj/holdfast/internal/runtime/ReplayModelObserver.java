package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallLimits;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallReport;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelStreamObserver;
import io.github.ggbnffj.holdfast.internal.port.Clock;

import java.util.Objects;

/**
 * 回放用的模型流观察者：不推送事件、不落进度，只提供超时配置与单调时钟。
 *
 * 职责说明：
 * 回放在调用线程上同步推进，没有需要实时推送的订阅者，也不需要把生成中文本写回存储。
 * 真实模型与全量回放的录制端口共用这一份观察者，超时取自内核配置，便于测试拨动时钟。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。回放不响应取消，取消令牌固定为未取消。
 *
 * @author liushuo
 * @date 2026/12/08
 */
final class ReplayModelObserver implements ModelStreamObserver {

    /** 本次回放使用的模型调用超时。 */
    private final ModelCallLimits limits;

    /** 内核时钟。 */
    private final Clock clock;

    /**
     * 用超时配置与时钟构造。
     *
     * @param limits 模型调用超时
     * @param clock  内核时钟
     */
    ReplayModelObserver(ModelCallLimits limits, Clock clock) {
        this.limits = Objects.requireNonNull(limits, "模型调用超时不能为空");
        this.clock = Objects.requireNonNull(clock, "时钟不能为空");
    }

    /**
     * 收到文本增量，回放不推送。
     *
     * @param text 文本增量
     */
    @Override
    public void onDelta(String text) {
    }

    /**
     * 不需要定时唤醒。
     *
     * @return 零
     */
    @Override
    public long idleMillis() {
        return 0L;
    }

    /**
     * 空闲时刻什么也不做。
     */
    @Override
    public void onIdle() {
    }

    /**
     * 回放不响应取消。
     *
     * @return 总是 false
     */
    @Override
    public boolean cancelled() {
        return false;
    }

    /**
     * 本次回放的模型调用超时。
     *
     * @return 超时配置
     */
    @Override
    public ModelCallLimits limits() {
        return limits;
    }

    /**
     * 内核时钟的单调读数。
     *
     * @return 纳秒读数
     */
    @Override
    public long nanoTime() {
        return clock.nanoTime();
    }

    /**
     * 一次模型尝试结束，回放不再重复记账。
     *
     * @param report 尝试记账
     */
    @Override
    public void attemptFinished(ModelCallReport report) {
    }
}
