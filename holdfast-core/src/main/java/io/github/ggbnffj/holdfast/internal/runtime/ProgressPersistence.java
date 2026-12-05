package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.governance.Holder;
import io.github.ggbnffj.holdfast.port.ExecutionStore;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * 生成中文本的延迟落库：把文本增量攒起来，至多每个间隔提交一次，且只提交进度。
 *
 * 职责说明：
 * 模型流式输出期间，文本增量先记在内存缓冲里。调用方在模型流空闲或收到新片段时问一次是否到点，
 * 到点才把目前的全文写进运行行上的暂存列。这样写库量不随输出速率线性增长，崩溃最多丢约一个间隔。
 * 间隔为零时整个机制关闭，只推不存。真正的提交不经过这里，因此只有仅改动进度的提交可能被延迟。
 *
 * 约束说明：
 * 只由运行尝试的线程调用，不自行建线程。写入失败意味着已经失去执行权，停止后续进度写入。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class ProgressPersistence {

    /** 写入进度的唯一通道：只接收全文，不接收其他写入。 */
    @FunctionalInterface
    interface Sink {

        /**
         * 把目前的全文写成运行上暂存的生成中文本。
         *
         * @param text 目前的全文
         * @return 过闸通过并写入时为 true；失去执行权时为 false
         */
        boolean write(String text);
    }

    /** 一毫秒的纳秒数。 */
    private static final long NANOS_PER_MILLI = 1_000_000L;

    /** 落库间隔。 */
    private final Duration interval;

    /** 间隔对应的纳秒数。 */
    private final long intervalNanos;

    /** 写入进度的通道。 */
    private final Sink sink;

    /** 单调时钟，测量间隔用。 */
    private final LongSupplier nanoTime;

    /** 已经收到的全文。 */
    private final StringBuilder buffered = new StringBuilder();

    /** 上次成功写入的长度。 */
    private int persistedLength;

    /** 上次成功写入的时刻，构造时算作刚刚写过。 */
    private long lastFlushAt;

    /** 是否已经停止，停止之后不再写进度。 */
    private boolean stopped;

    /**
     * 用间隔、写入通道与单调时钟构造。间隔为零表示只推不存。
     *
     * @param interval 落库间隔
     * @param sink     写入进度的通道
     * @param nanoTime 单调时钟
     */
    ProgressPersistence(Duration interval, Sink sink, LongSupplier nanoTime) {
        this.interval = Objects.requireNonNull(interval, "落库间隔不能为空");
        this.intervalNanos = interval.toNanos();
        this.sink = Objects.requireNonNull(sink, "写入通道不能为空");
        this.nanoTime = Objects.requireNonNull(nanoTime, "单调时钟不能为空");
        this.lastFlushAt = nanoTime.getAsLong();
    }

    /**
     * 创建一个只写进度的通道：提交里只有一条 UpdateProgress，不可能夹带条目、状态或放行。
     *
     * @param holder 当前持有者
     * @return 写入通道
     */
    static Sink progressOnly(Holder holder) {
        return text -> holder.commit(List.of(new ExecutionStore.UpdateProgress(text)));
    }

    /**
     * 收下一段文本增量。
     *
     * @param delta 文本增量
     */
    synchronized void append(String delta) {
        Objects.requireNonNull(delta, "文本增量不能为空");
        if (!stopped) {
            buffered.append(delta);
        }
    }

    /**
     * 距离下一次可以落库还有多少毫秒，供模型流决定最多等多久再醒来检查。
     *
     * @return 毫秒数；零表示没有待写内容或已经停止，不需要定时唤醒
     */
    synchronized long millisUntilDue() {
        if (stopped || interval.isZero() || buffered.length() == persistedLength) {
            return 0L;
        }
        long remaining = intervalNanos - (nanoTime.getAsLong() - lastFlushAt);
        if (remaining <= 0L) {
            return 1L;
        }
        return Math.max(1L, (remaining + NANOS_PER_MILLI - 1L) / NANOS_PER_MILLI);
    }

    /**
     * 到了间隔就把目前的全文写一次；没有新内容、间隔为零或已经停止时什么也不做。
     */
    void flushIfDue() {
        if (interval.isZero() || stopped) {
            return;
        }
        String text;
        long now;
        synchronized (this) {
            if (stopped || buffered.length() == persistedLength) {
                return;
            }
            now = nanoTime.getAsLong();
            if (now - lastFlushAt < intervalNanos) {
                return;
            }
            text = buffered.toString();
        }
        if (sink.write(text)) {
            synchronized (this) {
                persistedLength = text.length();
                lastFlushAt = now;
            }
        } else {
            synchronized (this) {
                stopped = true;
            }
        }
    }

    /**
     * 停止落库：模型流已经结束或运行已经收尾，之后不再写进度。已经写下的进度由下一次真正的提交清除。
     */
    synchronized void stop() {
        stopped = true;
    }
}
