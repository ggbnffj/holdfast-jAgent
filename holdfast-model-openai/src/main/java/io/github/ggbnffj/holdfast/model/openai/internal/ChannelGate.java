package io.github.ggbnffj.holdfast.model.openai.internal;

import io.github.ggbnffj.holdfast.model.openai.ModelDiagnostics;
import io.github.ggbnffj.holdfast.model.openai.OpenAiChannelPolicy;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.function.LongConsumer;

/**
 * 渠道并发闸门：限制同时进行的模型调用数，超出的进入有界等待队列，等待超时按渠道限流失败。
 *
 * 职责说明：
 * 每个渠道一个闸门。取到许可的回调在调用方线程或释放许可的线程上执行；排队与超时经延迟调度器安排，
 * 不阻塞运行线程。队列满时立即失败；排队超时发一条遥测事件后失败。许可由调用方在底层调用真正退出时归还，
 * 遗留调用继续占用许可。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。并发上限取整数上限时闸门直接放行，不做排队。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class ChannelGate {

    /** 渠道名。 */
    private final String channel;

    /** 事件接收方。 */
    private final ModelDiagnostics diagnostics;

    /** 并发上限。 */
    private final int maxConcurrent;

    /** 等待队列位置数。 */
    private final int maxQueued;

    /** 等待许可的毫秒数。 */
    private final long waitMillis;

    /** 延迟调度器。 */
    private final DelayScheduler delays;

    /** 保护全部可变状态。 */
    private final Object lock = new Object();

    /** 等待许可的队列。 */
    private final Deque<Waiter> queue = new ArrayDeque<>();

    /** 已经持有许可的调用数。 */
    private int active;

    /**
     * 用渠道、策略、事件接收方与延迟调度器构造。
     *
     * @param channel     渠道名
     * @param policy      渠道治理参数
     * @param diagnostics 事件接收方
     * @param delays      延迟调度器
     */
    public ChannelGate(String channel, OpenAiChannelPolicy policy, ModelDiagnostics diagnostics,
            DelayScheduler delays) {
        this.channel = Objects.requireNonNull(channel, "渠道名不能为空");
        this.diagnostics = Objects.requireNonNull(diagnostics, "事件接收方不能为空");
        this.delays = Objects.requireNonNull(delays, "延迟调度器不能为空");
        this.maxConcurrent = policy.maxConcurrentCalls();
        this.maxQueued = policy.maxQueuedCalls();
        this.waitMillis = policy.queueWaitTimeout().toMillis();
    }

    /**
     * 申请一个许可：立即可得时回调取到许可，否则进入有界等待。
     *
     * @param onAcquired 取到许可时执行
     * @param onTimedOut 队列满或等待超时时执行，参数是已经等待的毫秒数
     * @return 可取消的申请句柄
     */
    public Request acquire(Runnable onAcquired, LongConsumer onTimedOut) {
        Objects.requireNonNull(onAcquired, "取到许可的回调不能为空");
        Objects.requireNonNull(onTimedOut, "等待超时的回调不能为空");
        if (maxConcurrent == OpenAiChannelPolicy.UNLIMITED) {
            onAcquired.run();
            return Request.NONE;
        }
        Waiter waiter = null;
        boolean acquired = false;
        boolean rejected = false;
        int activeNow;
        int queuedNow;
        synchronized (lock) {
            if (active < maxConcurrent) {
                active++;
                acquired = true;
            } else if (queue.size() < maxQueued) {
                waiter = new Waiter(onAcquired, onTimedOut, System.nanoTime());
                queue.addLast(waiter);
            } else {
                rejected = true;
            }
            activeNow = active;
            queuedNow = queue.size();
        }
        if (acquired) {
            onAcquired.run();
            return Request.NONE;
        }
        if (rejected) {
            diagnostics.channelWaitTimedOut(channel, 0L);
            onTimedOut.accept(0L);
            return Request.NONE;
        }
        diagnostics.channelQueued(channel, activeNow, queuedNow);
        Waiter queuedWaiter = waiter;
        delays.schedule(waitMillis, () -> timeout(queuedWaiter));
        return new Request(this, queuedWaiter);
    }

    /**
     * 归还一个许可；队列里有等待者时把许可交给最早的一个。
     */
    public void release() {
        if (maxConcurrent == OpenAiChannelPolicy.UNLIMITED) {
            return;
        }
        Waiter next = null;
        synchronized (lock) {
            if (active > 0) {
                active--;
            }
            while (!queue.isEmpty()) {
                Waiter candidate = queue.pollFirst();
                if (candidate.cancelled || candidate.acquired) {
                    continue;
                }
                candidate.acquired = true;
                active++;
                next = candidate;
                break;
            }
        }
        if (next != null) {
            long waitedMillis = Math.max(0L, (System.nanoTime() - next.enqueuedNanos) / 1_000_000L);
            diagnostics.channelWaitCompleted(channel, waitedMillis);
            next.onAcquired.run();
        }
    }

    /**
     * 排队超时：仍排在队列里时移除并通知失败。
     *
     * @param waiter 等待者
     */
    private void timeout(Waiter waiter) {
        long waitedMillis;
        synchronized (lock) {
            if (waiter.acquired || waiter.cancelled || !queue.remove(waiter)) {
                return;
            }
            waiter.cancelled = true;
            waitedMillis = Math.max(0L, (System.nanoTime() - waiter.enqueuedNanos) / 1_000_000L);
        }
        diagnostics.channelWaitTimedOut(channel, waitedMillis);
        waiter.onTimedOut.accept(waitedMillis);
    }

    /**
     * 取消一个还在排队中的申请；已经取到许可时什么也不做，由调用方归还。
     *
     * @param waiter 等待者
     */
    private void cancelWaiter(Waiter waiter) {
        synchronized (lock) {
            if (waiter.acquired || waiter.cancelled) {
                return;
            }
            waiter.cancelled = true;
            queue.remove(waiter);
        }
    }

    /**
     * 一次许可申请的句柄。
     */
    public static final class Request {

        /** 什么也不做的申请句柄。 */
        static final Request NONE = new Request(null, null);

        /** 所属闸门。 */
        private final ChannelGate gate;

        /** 排队的等待者；立即取到许可或队列满时为空。 */
        private final Waiter waiter;

        /**
         * 创建一个申请句柄。
         *
         * @param gate   所属闸门
         * @param waiter 等待者
         */
        private Request(ChannelGate gate, Waiter waiter) {
            this.gate = gate;
            this.waiter = waiter;
        }

        /**
         * 取消还在排队中的申请。已经取到许可时什么也不做。
         */
        public void cancel() {
            if (gate != null && waiter != null) {
                gate.cancelWaiter(waiter);
            }
        }
    }

    /**
     * 一个排队中的申请。
     */
    private static final class Waiter {

        /** 取到许可时执行。 */
        private final Runnable onAcquired;

        /** 等待超时时执行。 */
        private final LongConsumer onTimedOut;

        /** 入队时刻，系统单调时钟。 */
        private final long enqueuedNanos;

        /** 是否已经取到许可。 */
        private boolean acquired;

        /** 是否已经取消或超时。 */
        private boolean cancelled;

        /**
         * 用回调与入队时刻构造。
         *
         * @param onAcquired    取到许可的回调
         * @param onTimedOut    等待超时的回调
         * @param enqueuedNanos 入队时刻
         */
        private Waiter(Runnable onAcquired, LongConsumer onTimedOut, long enqueuedNanos) {
            this.onAcquired = onAcquired;
            this.onTimedOut = onTimedOut;
            this.enqueuedNanos = enqueuedNanos;
        }
    }
}
