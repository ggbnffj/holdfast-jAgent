package io.github.ggbnffj.holdfast.model.openai.internal;

import io.github.ggbnffj.holdfast.model.openai.ModelDiagnostics;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 模型调用的在途计数：开始、退出与取消之后的遗留判定。
 *
 * 职责说明：
 * 每次发起流式调用记一次在途，底层调用真正退出时减一。取消之后在给定的时限内没有退出，记为遗留并发一条
 * 遥测事件；这个遗留仍然计入在途数，直到底层调用真正退出。渠道并发上限落地后，在途数就是被占用的许可数，
 * 遗留不让许可空出来，形成自然的背压。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。计时用系统单调时钟，因为这个时限约束的是底层 HTTP 调用的真实退出。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class ModelCallTracker {

    /** 渠道名。 */
    private final String channel;

    /** 宽容与调用事件的接收方。 */
    private final ModelDiagnostics diagnostics;

    /** 取消之后等待底层调用退出的时限。 */
    private final Duration cancelExitDeadline;

    /** 包含遗留在内的在途调用数。 */
    private final AtomicInteger activeCalls = new AtomicInteger();

    /**
     * 用渠道、事件接收方与取消退出时限构造。
     *
     * @param channel            渠道名
     * @param diagnostics        事件接收方
     * @param cancelExitDeadline 取消之后等待底层调用退出的时限
     */
    public ModelCallTracker(String channel, ModelDiagnostics diagnostics, Duration cancelExitDeadline) {
        this.channel = Objects.requireNonNull(channel, "渠道名不能为空");
        this.diagnostics = Objects.requireNonNull(diagnostics, "事件接收方不能为空");
        this.cancelExitDeadline = Objects.requireNonNull(cancelExitDeadline, "取消退出时限不能为空");
        if (cancelExitDeadline.isNegative()) {
            throw new IllegalArgumentException("取消退出时限不能为负数");
        }
    }

    /**
     * 记一次调用开始。
     *
     * @return 这次调用的句柄
     */
    Call start() {
        int current = activeCalls.incrementAndGet();
        diagnostics.callStarted(channel, current);
        return new Call();
    }

    /**
     * 包含遗留在内的在途调用数。
     *
     * @return 在途调用数
     */
    int activeCalls() {
        return activeCalls.get();
    }

    /**
     * 一次调用的句柄：底层退出时减一，取消之后安排遗留判定。
     */
    final class Call {

        /** 发起时刻，系统单调时钟。 */
        private final long startedNanos = System.nanoTime();

        /** 底层调用是否已经退出。 */
        private final AtomicBoolean exited = new AtomicBoolean();

        /** 是否已经报过遗留。 */
        private final AtomicBoolean leftBehind = new AtomicBoolean();

        /**
         * 由在途计数创建。
         */
        private Call() {
        }

        /**
         * 底层调用已经退出：减一并发一条完成事件。重复调用只生效一次。
         */
        void finished() {
            if (exited.compareAndSet(false, true)) {
                int current = activeCalls.decrementAndGet();
                diagnostics.callFinished(channel, current);
            }
        }

        /**
         * 下游取消了这次调用：在时限之后检查底层是否已经退出，没有退出就报一条遗留事件。
         */
        void cancelled() {
            long millis = cancelExitDeadline.toMillis();
            if (millis <= 0L) {
                reportLeftBehind();
                return;
            }
            CompletableFuture.delayedExecutor(millis, TimeUnit.MILLISECONDS).execute(this::reportLeftBehind);
        }

        /**
         * 报一条遗留事件，只报一次；已经退出时什么也不做。
         */
        private void reportLeftBehind() {
            if (exited.get() || !leftBehind.compareAndSet(false, true)) {
                return;
            }
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
            diagnostics.callLeftBehind(channel, Math.max(0L, elapsed), activeCalls.get());
        }
    }
}
