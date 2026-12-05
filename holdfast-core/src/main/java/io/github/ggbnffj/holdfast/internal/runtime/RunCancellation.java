package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.port.CancellationToken;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 一次运行的内存取消令牌：首次取消生效，之后都是空操作。
 *
 * 职责说明：
 * 受理时随运行信号一起创建。调用方取消时由内核写入，运行循环、模型流观察者与工具上下文都读同一个令牌。
 * 它只回答「有没有取消」与「原因是什么」，不负责持久化；取消事实同时登记在运行行上，供跨实例的持有者读到。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。原因可以为空，表示取消来自运行行上的标志而不是本实例的调用。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class RunCancellation implements CancellationToken {

    /** 是否已经取消。 */
    private final AtomicBoolean cancelled = new AtomicBoolean();

    /** 取消原因，没有时为空。 */
    private volatile String reason;

    /**
     * 创建一个未取消的令牌。
     */
    RunCancellation() {
    }

    /**
     * 登记取消。首次调用生效，之后都是空操作。
     *
     * @param reason 取消原因，可以为空
     * @param at     受理时刻
     * @return 本次调用是否首次生效
     */
    boolean cancel(String reason, Instant at) {
        Objects.requireNonNull(at, "取消受理时刻不能为空");
        if (cancelled.compareAndSet(false, true)) {
            this.reason = reason;
            return true;
        }
        return false;
    }

    /**
     * 是否已经请求取消。接口说明见取消令牌。
     *
     * @return 已请求取消时为 true
     */
    @Override
    public boolean isCancelled() {
        return cancelled.get();
    }

    /**
     * 取消原因。接口说明见取消令牌。
     *
     * @return 原因，没有时为空
     */
    @Override
    public Optional<String> reason() {
        return Optional.ofNullable(reason);
    }
}
