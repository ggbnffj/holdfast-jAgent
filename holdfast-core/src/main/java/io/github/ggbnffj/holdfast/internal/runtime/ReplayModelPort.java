package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Flow;

/**
 * 全量回放用的模型端口：按录制顺序吐出每一步模型输出，不访问真实模型。
 *
 * 职责说明：
 * 内核每调用一次，就取走下一步录制步骤。完成的步骤在订阅者申请之后同步吐出片段；失败的步骤以原错误类别终止流；
 * 取消的步骤由回放器在调用模型之前直接处理。录制步数少于回放回合数时，端口明确报错，由回放器转成回放失败，
 * 不猜、不重复使用最后一步。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。只在运行的线程上使用，不建线程。
 *
 * @author liushuo
 * @date 2026/12/08
 */
final class ReplayModelPort implements ModelPort {

    /** 录制步数已经用完时报告的原因。 */
    private static final String EXHAUSTED = "录制模型输出已经用完，回放回合数超过了录制步数";

    /** 还没回放的录制步骤。 */
    private final Deque<ReplayScript.Step> steps;

    /** 已经回放的步数。 */
    private int consumed;

    /** 是否发生过步数不足。 */
    private boolean overrun;

    /**
     * 用录制步骤构造。
     *
     * @param steps 每一步的输出来源，按回放顺序
     */
    ReplayModelPort(List<ReplayScript.Step> steps) {
        Objects.requireNonNull(steps, "录制片段不能为空");
        this.steps = new ArrayDeque<>(steps);
    }

    /**
     * 取走下一步录制步骤。
     *
     * @param request 模型输入，全量回放不再使用
     * @return 片段的发布者
     * @throws IllegalStateException 录制步数已经用完
     */
    @Override
    public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
        ReplayScript.Step step = steps.pollFirst();
        if (step == null) {
            overrun = true;
            throw new IllegalStateException(EXHAUSTED);
        }
        consumed++;
        if (step.failure() != null) {
            return subscriber -> subscriber.onSubscribe(new FailingSubscription(subscriber, step));
        }
        if (step.cancellation()) {
            throw new IllegalStateException("取消步骤必须在调用模型之前处理");
        }
        return subscriber -> subscriber.onSubscribe(new ReplaySubscription(subscriber, step.chunks()));
    }

    /**
     * 下一步是否录制为模型调用处取消。
     *
     * @return 下一步是取消时为 true
     */
    boolean nextIsCancellation() {
        ReplayScript.Step next = steps.peekFirst();
        return next != null && next.cancellation();
    }

    /**
     * 取走下一步取消步骤。
     */
    void consumeCancellation() {
        if (steps.pollFirst() == null) {
            throw new IllegalStateException("没有待回放的取消步骤");
        }
        consumed++;
    }

    /**
     * 已经回放的步数。
     *
     * @return 步数
     */
    int consumed() {
        return consumed;
    }

    /**
     * 回放请求的模型输出是否超过了录制步数。
     *
     * @return 发生过步数不足时为 true
     */
    boolean overrun() {
        return overrun;
    }

    /**
     * 按申请数吐出片段，吐完以完成收尾。
     */
    private static final class ReplaySubscription implements Flow.Subscription {

        /** 接收片段的订阅者。 */
        private final Flow.Subscriber<? super ModelChunk> subscriber;

        /** 这一步的片段。 */
        private final List<ModelChunk> chunks;

        /** 已经吐出的片段数。 */
        private int cursor;

        /** 是否已经结束。 */
        private boolean finished;

        /**
         * 用订阅者与片段构造。
         *
         * @param subscriber 订阅者
         * @param chunks     这一步的片段
         */
        private ReplaySubscription(Flow.Subscriber<? super ModelChunk> subscriber, List<ModelChunk> chunks) {
            this.subscriber = subscriber;
            this.chunks = chunks;
        }

        /**
         * 按申请数吐出片段。
         *
         * @param count 申请的片段数
         */
        @Override
        public void request(long count) {
            if (finished) {
                return;
            }
            long remaining = count;
            while (remaining > 0L && cursor < chunks.size()) {
                subscriber.onNext(chunks.get(cursor));
                cursor++;
                remaining--;
            }
            if (cursor >= chunks.size()) {
                finished = true;
                subscriber.onComplete();
            }
        }

        /**
         * 取消之后不再吐出片段。
         */
        @Override
        public void cancel() {
            finished = true;
        }
    }

    /**
     * 以录制下来的错误类别终止一次模型调用。
     */
    private static final class FailingSubscription implements Flow.Subscription {

        /** 接收错误的订阅者。 */
        private final Flow.Subscriber<? super ModelChunk> subscriber;

        /** 录制下来的失败步骤。 */
        private final ReplayScript.Step failure;

        /** 是否已经结束。 */
        private boolean finished;

        /**
         * 用订阅者与失败步骤构造。
         *
         * @param subscriber 订阅者
         * @param failure    录制下来的失败步骤
         */
        private FailingSubscription(Flow.Subscriber<? super ModelChunk> subscriber, ReplayScript.Step failure) {
            this.subscriber = subscriber;
            this.failure = failure;
        }

        /**
         * 一收到申请就以错误终止，不再吐出片段。
         *
         * @param count 申请的片段数
         */
        @Override
        public void request(long count) {
            if (finished) {
                return;
            }
            finished = true;
            subscriber.onError(new ModelException(failure.failure(), failure.detail()));
        }

        /**
         * 取消之后不再报告错误。
         */
        @Override
        public void cancel() {
            finished = true;
        }
    }
}
