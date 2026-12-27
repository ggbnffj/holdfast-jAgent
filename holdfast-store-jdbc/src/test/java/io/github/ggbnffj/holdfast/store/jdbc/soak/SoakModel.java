package io.github.ggbnffj.holdfast.store.jdbc.soak;

import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Flow;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 长稳场景的确定性模型替身：按合成输入类别给出文本回复、只读调用、写调用、慢响应或注入失败。
 *
 * 职责说明：
 * 第一回合按输入类别决定动作；输入里已经带工具结果时给出收尾回复。用量固定且很小，便于按运行事实核对账目。
 * 慢响应通过延迟调度发出片段，取消时不再输出，用于制造在途运行与取消窗口。
 *
 * 约束说明：
 * 线程安全，可被两个实例的多个运行并发调用。只读合成输入标记，不读取或记录正文。
 *
 * @author liushuo
 * @date 2026/12/27
 */
final class SoakModel implements ModelPort {

    /** 模型计数。 */
    private final SoakMetrics metrics;

    /** 慢响应延迟毫秒数。 */
    private final long slowMillis;

    /** 延迟调度器，守护线程，实例退出时自动结束。 */
    private final ScheduledThreadPoolExecutor scheduler;

    /**
     * 用计数与慢响应延迟构造。
     *
     * @param metrics    模型计数
     * @param slowMillis 慢响应延迟毫秒数
     */
    SoakModel(SoakMetrics metrics, long slowMillis) {
        this.metrics = metrics;
        this.slowMillis = slowMillis;
        AtomicInteger counter = new AtomicInteger();
        this.scheduler = new ScheduledThreadPoolExecutor(4, runnable -> {
            Thread thread = new Thread(runnable, "soak-model-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * 发起一次流式调用。接口说明见模型端口。
     *
     * @param request 模型输入
     * @return 片段流
     */
    @Override
    public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
        metrics.modelCalled();
        String input = SoakScenario.syntheticInput(request);
        SoakScenario.Kind kind = SoakScenario.kindOf(input);
        long seq = SoakScenario.seqOf(input);
        boolean toolResult = SoakScenario.hasToolResult(request);
        if (kind == SoakScenario.Kind.FAIL) {
            metrics.modelFailed();
            throw new ModelException(ModelErrorCategory.INVALID_REQUEST, "soak 注入模型失败");
        }
        List<ModelChunk> chunks = chunks(kind, seq, toolResult);
        long delay = SoakScenario.slow(kind) ? slowMillis : 0L;
        return subscriber -> subscriber.onSubscribe(new SoakSubscription(subscriber, chunks, delay, scheduler));
    }

    /**
     * 停止延迟调度器。
     */
    void shutdown() {
        scheduler.shutdownNow();
    }

    /**
     * 按类别与是否已有工具结果构造片段序列。
     *
     * @param kind       输入类别
     * @param seq        提交序号
     * @param toolResult 是否已经有工具结果
     * @return 片段序列
     */
    private static List<ModelChunk> chunks(SoakScenario.Kind kind, long seq, boolean toolResult) {
        List<ModelChunk> chunks = new ArrayList<>(3);
        if (kind == SoakScenario.Kind.READ) {
            if (!toolResult) {
                chunks.add(new ModelChunk.ToolCallRequest(new ToolCall(SoakScenario.CALL_ID_LOOKUP,
                        SoakScenario.TOOL_LOOKUP, "{\"id\":\"seq-" + seq + "\"}")));
                chunks.add(new ModelChunk.Completed(new Usage(4, 2), FinishReason.TOOL_CALLS));
            } else {
                chunks.add(new ModelChunk.TextDelta("读取完成 seq-" + seq));
                chunks.add(new ModelChunk.Completed(new Usage(6, 4), FinishReason.STOP));
            }
            return chunks;
        }
        if (SoakScenario.write(kind)) {
            if (!toolResult) {
                chunks.add(new ModelChunk.ToolCallRequest(new ToolCall(SoakScenario.CALL_ID_WRITE,
                        SoakScenario.TOOL_WRITE, "{\"content\":\"note seq-" + seq + "\"}")));
                chunks.add(new ModelChunk.Completed(new Usage(5, 2), FinishReason.TOOL_CALLS));
            } else {
                chunks.add(new ModelChunk.TextDelta("写入结束 seq-" + seq));
                chunks.add(new ModelChunk.Completed(new Usage(7, 3), FinishReason.STOP));
            }
            return chunks;
        }
        if (SoakScenario.slow(kind)) {
            chunks.add(new ModelChunk.TextDelta("慢响应 seq-" + seq));
            chunks.add(new ModelChunk.Completed(new Usage(5, 3), FinishReason.STOP));
            return chunks;
        }
        chunks.add(new ModelChunk.TextDelta("完成 seq-" + seq));
        chunks.add(new ModelChunk.Completed(new Usage(5, 3), FinishReason.STOP));
        return chunks;
    }

    /**
     * 一次模型调用的订阅凭证：可按延迟发出片段，取消后不再发出。
     *
     * @author liushuo
     * @date 2026/12/27
     */
    private static final class SoakSubscription implements Flow.Subscription {

        /** 下游订阅者。 */
        private final Flow.Subscriber<? super ModelChunk> subscriber;

        /** 要发出的片段。 */
        private final List<ModelChunk> chunks;

        /** 延迟毫秒数。 */
        private final long delayMillis;

        /** 延迟调度器。 */
        private final ScheduledThreadPoolExecutor scheduler;

        /** 是否已取消。 */
        private final AtomicBoolean cancelled = new AtomicBoolean();

        /** 是否已经开始发出。 */
        private final AtomicBoolean started = new AtomicBoolean();

        /** 延迟任务句柄。 */
        private volatile ScheduledFuture<?> future;

        /**
         * 构造订阅凭证。
         *
         * @param subscriber  下游订阅者
         * @param chunks      片段
         * @param delayMillis 延迟毫秒数
         * @param scheduler   调度器
         */
        SoakSubscription(Flow.Subscriber<? super ModelChunk> subscriber, List<ModelChunk> chunks, long delayMillis,
                ScheduledThreadPoolExecutor scheduler) {
            this.subscriber = subscriber;
            this.chunks = chunks;
            this.delayMillis = delayMillis;
            this.scheduler = scheduler;
        }

        /**
         * 收到申请后开始发出片段；延迟大于零时先调度等待。接口说明见订阅凭证。
         *
         * @param count 申请数
         */
        @Override
        public void request(long count) {
            if (count <= 0L || cancelled.get() || !started.compareAndSet(false, true)) {
                return;
            }
            if (delayMillis <= 0L) {
                emit();
                return;
            }
            future = scheduler.schedule(this::emit, delayMillis, TimeUnit.MILLISECONDS);
        }

        /**
         * 取消后不再发出任何片段。接口说明见订阅凭证。
         */
        @Override
        public void cancel() {
            cancelled.set(true);
            ScheduledFuture<?> current = future;
            if (current != null) {
                current.cancel(false);
            }
        }

        /**
         * 按顺序把片段交给下游并正常结束；取消后直接返回。
         */
        private void emit() {
            if (cancelled.get()) {
                return;
            }
            try {
                for (ModelChunk chunk : chunks) {
                    if (cancelled.get()) {
                        return;
                    }
                    subscriber.onNext(chunk);
                }
                if (!cancelled.get()) {
                    subscriber.onComplete();
                }
            } catch (RuntimeException ignored) {
                // 下游已经关闭时忽略写出失败。
            }
        }
    }
}
