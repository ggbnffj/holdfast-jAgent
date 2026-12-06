package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentEvent;

import java.util.Objects;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 已经结束或不属于本实例的运行的事件流：一个立即正常结束的空流。
 *
 * 职责说明：
 * 本实例只为自己持有的运行保留事件信号。外部入口按运行标识订阅时，如果这个运行不在本实例的信号表里，
 * 就没有实时事件可给；持久事件由调用方从条目存储轮询补发。返回空流而不是异常，让订阅方统一处理结束。
 *
 * 约束说明：
 * 每个订阅各自完成一次；订阅者申请事件时才发出完成信号，符合响应式流的约定。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class CompletedAgentEvents implements Flow.Publisher<AgentEvent> {

    /** 无状态，全部订阅共用这一个实例。 */
    static final CompletedAgentEvents INSTANCE = new CompletedAgentEvents();

    /**
     * 工具类，不允许实例化。
     */
    private CompletedAgentEvents() {
    }

    /**
     * 订阅空流：给订阅者一个凭证，等它申请时正常结束。
     *
     * @param subscriber 订阅者
     */
    @Override
    public void subscribe(Flow.Subscriber<? super AgentEvent> subscriber) {
        Objects.requireNonNull(subscriber, "订阅者不能为空");
        subscriber.onSubscribe(new CompletedSubscription(subscriber));
    }

    /**
     * 空流的订阅凭证：第一次申请时发出完成信号。
     */
    private static final class CompletedSubscription implements Flow.Subscription {

        /** 接收完成信号的订阅者。 */
        private final Flow.Subscriber<? super AgentEvent> subscriber;

        /** 是否已经完成，保证完成信号只发一次。 */
        private final AtomicBoolean completed = new AtomicBoolean();

        /**
         * 用订阅者构造。
         *
         * @param subscriber 接收完成信号的订阅者
         */
        CompletedSubscription(Flow.Subscriber<? super AgentEvent> subscriber) {
            this.subscriber = subscriber;
        }

        /**
         * 第一次申请时发出完成信号，之后都是空操作。
         *
         * @param count 申请的事件数
         */
        @Override
        public void request(long count) {
            if (completed.compareAndSet(false, true)) {
                subscriber.onComplete();
            }
        }

        /**
         * 取消订阅：之后不再发出完成信号。
         */
        @Override
        public void cancel() {
            completed.set(true);
        }
    }
}
