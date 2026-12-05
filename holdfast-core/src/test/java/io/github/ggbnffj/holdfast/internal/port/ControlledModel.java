package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.Usage;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

/**
 * 可手动控制的假模型：测试决定什么时候吐增量、什么时候完成或失败。
 *
 * 职责说明：
 * 实现模型端口，把订阅者保存下来。测试先等内核订阅，再在测试线程上调用 delta、complete 或 fail，
 * 于是流式期间的时间点完全由测试掌握，可以验证延迟落库、慢订阅者与实时事件。
 *
 * 约束说明：
 * 不建线程，片段在调用 delta 的线程上直接交给订阅者。订阅之后才能吐片段。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class ControlledModel implements ModelPort {

    private static final String NOT_SUBSCRIBED = "内核还没有订阅模型流";
    private static final String ALREADY_FINISHED = "模型流已经结束";

    private final CountDownLatch subscribed = new CountDownLatch(1);
    private final List<ModelRequest> requests = new CopyOnWriteArrayList<>();
    private volatile Flow.Subscriber<? super ModelChunk> subscriber;
    private volatile boolean finished;

    /**
     * 记下请求，返回一个把订阅者保存下来的发布者。接口说明见模型端口。
     *
     * @param request 模型输入
     * @return 片段流
     */
    @Override
    public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
        requests.add(request);
        return actual -> {
            subscriber = actual;
            actual.onSubscribe(new Flow.Subscription() {

                /**
                 * 申请数不被使用，片段由测试主动送来。
                 *
                 * @param count 申请数
                 */
                @Override
                public void request(long count) {
                }

                /**
                 * 取消之后不再送片段。
                 */
                @Override
                public void cancel() {
                    finished = true;
                }
            });
            subscribed.countDown();
        };
    }

    /**
     * 等内核订阅这个模型流。
     *
     * @param timeout 最长等待时间
     * @return 在时限内订阅时为 true
     */
    public boolean awaitSubscribed(Duration timeout) {
        try {
            return subscribed.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 送出一段文本增量。
     *
     * @param text 文本
     */
    public void delta(String text) {
        requireOpen();
        subscriber.onNext(new ModelChunk.TextDelta(text));
    }

    /**
     * 送出完成片段并结束流。
     *
     * @param usage 用量
     */
    public void complete(Usage usage) {
        requireOpen();
        finished = true;
        subscriber.onNext(new ModelChunk.Completed(usage));
        subscriber.onComplete();
    }

    /**
     * 以指定类别结束流。
     *
     * @param category 错误类别
     */
    public void fail(ModelErrorCategory category) {
        requireOpen();
        finished = true;
        subscriber.onError(new ModelException(category, "测试约定的失败"));
    }

    /**
     * 内核到目前为止收到的请求。
     *
     * @return 请求列表
     */
    public List<ModelRequest> requests() {
        return List.copyOf(requests);
    }

    private void requireOpen() {
        if (subscriber == null) {
            throw new IllegalStateException(NOT_SUBSCRIBED);
        }
        if (finished) {
            throw new IllegalStateException(ALREADY_FINISHED);
        }
    }
}
