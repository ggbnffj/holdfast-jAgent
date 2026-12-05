package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.ToolCall;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * 阻塞式模型调用：在运行的线程上把一次流式对话收完，汇总成回复或失败。
 *
 * 职责说明：
 * 模型端口给的是响应式流的发布者，运行循环是同步推进的。这里订阅它、申请全部片段、在运行线程上逐个等待，
 * 把文本增量拼成完整回复、把拼好的工具调用收集起来；流以完成片段结束时带回回复与结束原因，
 * 以错误终止时按错误类别带回失败。每收到一段增量都把文本交给观察者推送，模型暂时没有输出时按观察者给的周期
 * 醒来看一次进度是否需要落库。
 *
 * 约束说明：
 * 适配器必须把错误归到九类之一。没有归类的异常按响应无法解析处理，并记一条带堆栈的错误日志。
 * 线程被中断不属于模型错误，直接抛出，由运行内核按实例故障处理。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class BlockingModelCall {

    /** 模型调用的日志记录器，记录没有归到错误类别的异常。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(BlockingModelCall.class);

    /** 模型端口抛出了没有归到错误类别的异常。 */
    private static final String UNCLASSIFIED = "模型端口抛出了没有归到错误类别的异常";

    /** 模型流在没有完成片段的情况下结束。 */
    private static final String STREAM_ENDED = "模型流在没有完成片段的情况下结束";

    /** 等待模型输出时线程被中断。 */
    private static final String INTERRUPTED = "等待模型输出时线程被中断";

    /** 一次响应通常不带很多工具调用，列表按这个容量起步。 */
    private static final int TOOL_CALL_CAPACITY = 2;

    /** 订阅者放在队列末尾的记号，表示模型流已经正常结束。 */
    private static final Object END_OF_STREAM = new Object();

    /** 等待模型输出时发现取消的记号。 */
    private static final Object CANCELLED = new Object();

    /** 检查取消令牌的间隔，毫秒。模型没有输出时也至少这么久醒一次。 */
    private static final long CANCEL_POLL_MILLIS = 100L;

    /**
     * 工具类，不允许实例化。
     */
    private BlockingModelCall() {
    }

    /**
     * 发起一次流式对话并等到它结束。
     *
     * @param model    模型端口
     * @param request  模型输入
     * @param observer 实时增量与空闲时刻的观察者
     * @return 回复，或带错误类别的失败
     * @throws IllegalStateException 等待期间线程被中断
     */
    static TurnResult call(ModelPort model, ModelRequest request, ModelStreamObserver observer) {
        if (observer.cancelled()) {
            return new TurnResult.Cancelled();
        }
        BlockingQueue<Object> signals = new LinkedBlockingQueue<>();
        ChunkSubscriber subscriber = new ChunkSubscriber(signals);
        try {
            model.stream(request).subscribe(subscriber);
        } catch (RuntimeException exception) {
            return unclassified(exception);
        }
        StringBuilder text = new StringBuilder();
        List<ToolCall> toolCalls = new ArrayList<>(TOOL_CALL_CAPACITY);
        while (true) {
            Object signal = await(signals, observer);
            if (signal == CANCELLED) {
                subscriber.cancel();
                return new TurnResult.Cancelled();
            }
            if (signal == null) {
                observer.onIdle();
                continue;
            }
            if (signal == END_OF_STREAM) {
                return new TurnResult.Failed(ModelErrorCategory.UNPARSEABLE_RESPONSE, STREAM_ENDED);
            }
            if (signal instanceof ModelChunk.TextDelta delta) {
                text.append(delta.text());
                observer.onDelta(delta.text());
                observer.onIdle();
            } else if (signal instanceof ModelChunk.ToolCallRequest toolCall) {
                toolCalls.add(toolCall.call());
            } else if (signal instanceof ModelChunk.Completed completed) {
                return new TurnResult.Replied(text.toString(), completed.usage(), toolCalls, completed.reason());
            } else if (signal instanceof ModelException failure) {
                return new TurnResult.Failed(failure.category(), String.valueOf(failure.getMessage()));
            } else {
                return unclassified((Throwable) signal);
            }
        }
    }

    /**
     * 取走下一个信号；观察者给了空闲周期时最多等这么久，超时返回空。等待期间至少每 100 毫秒检查一次取消令牌。
     *
     * @param signals  订阅者转交片段与终止信号的队列
     * @param observer 实时增量与空闲时刻的观察者
     * @return 片段、错误、流结束或取消的记号；空闲超时时为空
     * @throws IllegalStateException 等待期间线程被中断
     */
    private static Object await(BlockingQueue<Object> signals, ModelStreamObserver observer) {
        try {
            long idle = observer.idleMillis();
            long idleDeadline = idle <= 0 ? 0L : System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(idle);
            while (true) {
                long wait = CANCEL_POLL_MILLIS;
                if (idle > 0) {
                    long remaining = TimeUnit.NANOSECONDS.toMillis(idleDeadline - System.nanoTime());
                    wait = Math.max(1L, Math.min(CANCEL_POLL_MILLIS, remaining));
                }
                Object signal = signals.poll(wait, TimeUnit.MILLISECONDS);
                if (signal != null) {
                    return signal;
                }
                if (observer.cancelled()) {
                    return CANCELLED;
                }
                if (idle > 0 && System.nanoTime() >= idleDeadline) {
                    return null;
                }
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(INTERRUPTED, exception);
        }
    }

    /**
     * 把没有归类的异常记下来，按响应无法解析处理。
     *
     * @param failure 模型端口抛出的异常
     * @return 响应无法解析的失败
     */
    private static TurnResult unclassified(Throwable failure) {
        LOGGER.error(UNCLASSIFIED, failure);
        return new TurnResult.Failed(ModelErrorCategory.UNPARSEABLE_RESPONSE, String.valueOf(failure));
    }

    /**
     * 把模型流的片段与终止信号转交到队列里的订阅者。
     */
    private static final class ChunkSubscriber implements Flow.Subscriber<ModelChunk> {

        /** 接收片段与终止信号的队列。 */
        private final BlockingQueue<Object> signals;

        /** 订阅凭证，取消时用它告诉适配器不再需要输出。 */
        private volatile Flow.Subscription subscription;

        /**
         * 用接收信号的队列构造。
         *
         * @param signals 接收信号的队列
         */
        ChunkSubscriber(BlockingQueue<Object> signals) {
            this.signals = signals;
        }

        /**
         * 申请全部片段：内核随后在自己的线程上逐个取走，不会无界堆积。
         *
         * @param subscription 订阅凭证
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(Long.MAX_VALUE);
        }

        /**
         * 告诉适配器不再需要输出。订阅还没建立时什么也不做。
         */
        void cancel() {
            Flow.Subscription current = subscription;
            if (current != null) {
                current.cancel();
            }
        }

        /**
         * 把一个片段转交到队列。
         *
         * @param chunk 片段
         */
        @Override
        public void onNext(ModelChunk chunk) {
            signals.add(chunk);
        }

        /**
         * 把错误转交到队列。
         *
         * @param throwable 错误
         */
        @Override
        public void onError(Throwable throwable) {
            signals.add(throwable);
        }

        /**
         * 记下流已结束。
         */
        @Override
        public void onComplete() {
            signals.add(END_OF_STREAM);
        }
    }
}
