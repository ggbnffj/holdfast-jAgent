package io.github.ggbnffj.holdfast.web.gateway.backend;

import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.Usage;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 端到端假模型：把一次回复拆成两段，分别由测试放行，用来观察网关是否逐段转发。
 *
 * 测试接缝说明：第一段之前等 releaseStart，第一段之后等 releaseFinish；两段之间运行停在模型上，
 * 如果网关缓冲了整个响应，第一段就不会在收尾之前到达。等待都在独立的输出线程上进行，订阅本身立即返回，
 * 这样内核才能在第一段到达后立即推送实时增量。等待都有上限，失败时以超时错误结束运行。
 *
 * @author liushuo
 * @date 2026/12/07
 */
public final class E2eFakeModel implements ModelPort {

    /** 第一段文本。 */
    public static final String FIRST_SEGMENT = "第一段";

    /** 第二段文本。 */
    public static final String SECOND_SEGMENT = "第二段";

    /** 等测试放行或中断的上限。 */
    private static final Duration WAIT = Duration.ofSeconds(30L);

    /** 第一段之前的闩。 */
    private final CountDownLatch started = new CountDownLatch(1);

    /** 第二段之前的闩。 */
    private final CountDownLatch finished = new CountDownLatch(1);

    /** 模型被调用的次数。 */
    private final AtomicInteger calls = new AtomicInteger();

    /**
     * 发起一次流式对话。接口说明见模型端口。
     */
    @Override
    public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
        calls.incrementAndGet();
        return subscriber -> subscriber.onSubscribe(new Flow.Subscription() {

            /** 输出线程是否已经启动。 */
            private boolean startedEmitter;

            /** 是否已经取消。 */
            private volatile boolean cancelled;

            /**
             * 启动输出线程；订阅本身立即返回，增量按测试放行的节奏异步到达。
             */
            @Override
            public void request(long count) {
                if (startedEmitter || cancelled) {
                    return;
                }
                startedEmitter = true;
                Thread emitter = new Thread(this::emit, "e2e-fake-model");
                emitter.setDaemon(true);
                emitter.start();
            }

            /**
             * 等测试放行，依次输出两段文本与完成片段。
             */
            private void emit() {
                try {
                    if (!started.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                        fail(subscriber, "等待第一段放行超时");
                        return;
                    }
                    if (cancelled) {
                        return;
                    }
                    subscriber.onNext(new ModelChunk.TextDelta(FIRST_SEGMENT));
                    if (!finished.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                        fail(subscriber, "等待第二段放行超时");
                        return;
                    }
                    if (cancelled) {
                        return;
                    }
                    subscriber.onNext(new ModelChunk.TextDelta(SECOND_SEGMENT));
                    subscriber.onNext(new ModelChunk.Completed(new Usage(3, 2)));
                    subscriber.onComplete();
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    fail(subscriber, "端到端模型被中断");
                }
            }

            /**
             * 以超时类别结束这次流。
             *
             * @param subscriber 订阅者
             * @param message    说明
             */
            private void fail(Flow.Subscriber<? super ModelChunk> subscriber, String message) {
                if (!cancelled) {
                    subscriber.onError(new ModelException(ModelErrorCategory.TIMEOUT, message));
                }
            }

            /**
             * 取消之后不再输出。
             */
            @Override
            public void cancel() {
                cancelled = true;
            }
        });
    }

    /**
     * 放行第一段。
     */
    public void releaseStart() {
        started.countDown();
    }

    /**
     * 放行第二段与完成片段。
     */
    public void releaseFinish() {
        finished.countDown();
    }

    /**
     * 模型被调用的次数。
     *
     * @return 调用次数
     */
    public int calls() {
        return calls.get();
    }
}
