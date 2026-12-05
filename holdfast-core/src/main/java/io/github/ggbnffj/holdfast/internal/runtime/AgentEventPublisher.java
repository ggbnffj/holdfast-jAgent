package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Flow;

/**
 * 一个运行的事件流发布者：按顺序保存事件，向每个订阅者至少投递一次。
 *
 * 职责说明：
 * 持久事件至少一次投递。这里把发出的事件全部记在运行自己的日志里，订阅者什么时候来都从第一条开始收，
 * 收完已发生的再接实时的；运行进入终态后流正常结束，异常终止则以错误结束。投递尊重订阅者的申请数，
 * 没申请的事件先留着。
 *
 * 约束说明：
 * 回调在发事件的线程上执行，也就是运行的线程，所以订阅者的回调不要阻塞。
 * 订阅者的回调抛出异常时，这个订阅者被视为已取消，运行不受影响。全部状态都在发布者的锁内读写。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class AgentEventPublisher implements Flow.Publisher<AgentEvent> {

    /** 事件流的日志记录器，记录订阅者回调抛出的异常。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(AgentEventPublisher.class);

    /** 一问一答恰好发出三个事件，日志按这个容量起步。 */
    private static final int LOG_CAPACITY = 4;

    /** 运行结束前通常只有一个订阅者。 */
    private static final int SUBSCRIBERS_CAPACITY = 2;

    /** 流结束后再发事件时报告的原因。 */
    private static final String ALREADY_TERMINATED = "事件流已经结束，不能再发事件";

    /** 申请数不合法时报告的原因。 */
    private static final String BAD_REQUEST = "申请的事件数必须为正数，实际是 ";

    /** 订阅者的回调抛出异常时记录的说明。 */
    private static final String SUBSCRIBER_FAILED = "事件订阅者处理事件时出错，已取消这个订阅者";

    /** 这个运行已经发出的全部事件，按顺序。 */
    private final List<AgentEvent> log = new ArrayList<>(LOG_CAPACITY);

    /** 还在接收事件的订阅。 */
    private final List<EventSubscription> subscriptions = new ArrayList<>(SUBSCRIBERS_CAPACITY);

    /** 流是否已经结束。 */
    private boolean terminated;

    /** 以错误结束时的原因，正常结束时为空。 */
    private Throwable failure;

    /**
     * 发出一个事件：记入日志，并投递给订阅者。
     *
     * @param event 事件
     * @throws IllegalStateException 流已经结束
     */
    synchronized void publish(AgentEvent event) {
        if (terminated) {
            throw new IllegalStateException(ALREADY_TERMINATED);
        }
        log.add(Objects.requireNonNull(event, "事件不能为空"));
        for (EventSubscription subscription : List.copyOf(subscriptions)) {
            subscription.drain();
        }
    }

    /**
     * 以正常完成结束流。之后来的订阅者会收到全部已发出的事件，然后收到完成信号。重复调用没有效果。
     */
    synchronized void terminate() {
        terminate(null);
    }

    /**
     * 以错误结束流。已投递完毕的订阅者立即收到错误；还有事件没投递的订阅者收完再收到。重复调用没有效果。
     *
     * @param cause 结束流的原因，正常完成时为空
     */
    synchronized void terminate(Throwable cause) {
        if (terminated) {
            return;
        }
        terminated = true;
        failure = cause;
        for (EventSubscription subscription : List.copyOf(subscriptions)) {
            subscription.drain();
        }
        subscriptions.clear();
    }

    /**
     * 订阅事件流：从第一条已发出的事件开始投递，再接实时的事件；流已结束的话投递完就收到终止信号。
     *
     * @param subscriber 订阅者
     */
    @Override
    public synchronized void subscribe(Flow.Subscriber<? super AgentEvent> subscriber) {
        EventSubscription subscription = new EventSubscription(
                Objects.requireNonNull(subscriber, "订阅者不能为空"));
        if (!terminated) {
            subscriptions.add(subscription);
        }
        subscriber.onSubscribe(subscription);
        subscription.drain();
    }

    /**
     * 一个订阅者的凭证：记着投递到哪里，以及它申请了多少。
     */
    private final class EventSubscription implements Flow.Subscription {

        /** 接收事件的订阅者。 */
        private final Flow.Subscriber<? super AgentEvent> subscriber;

        /** 下一条要投递的事件在日志里的位置。 */
        private int cursor;

        /** 订阅者申请了但还没投递的事件数。 */
        private long demand;

        /** 是否已经结束，无论是完成、出错还是被取消。 */
        private boolean done;

        /**
         * 用订阅者构造。
         *
         * @param subscriber 接收事件的订阅者
         */
        EventSubscription(Flow.Subscriber<? super AgentEvent> subscriber) {
            this.subscriber = subscriber;
        }

        /**
         * 订阅者申请接下来的事件数。
         *
         * @param count 申请的事件数
         */
        @Override
        public void request(long count) {
            synchronized (AgentEventPublisher.this) {
                if (done) {
                    return;
                }
                if (count <= 0) {
                    done = true;
                    subscriber.onError(new IllegalArgumentException(BAD_REQUEST + count));
                    return;
                }
                demand = demand > Long.MAX_VALUE - count ? Long.MAX_VALUE : demand + count;
                drain();
            }
        }

        /**
         * 取消订阅。
         */
        @Override
        public void cancel() {
            synchronized (AgentEventPublisher.this) {
                done = true;
            }
        }

        /**
         * 在申请数的范围内尽量投递；流已结束且事件都投递完了，就发出完成或错误。调用方必须持有发布者的锁。
         */
        private void drain() {
            while (!done && demand > 0 && cursor < log.size()) {
                demand--;
                AgentEvent event = log.get(cursor);
                cursor++;
                deliver(event);
            }
            if (terminated) {
                finish();
            }
        }

        /**
         * 投递一个事件。订阅者的回调抛出异常时，这个订阅者视为已取消。
         *
         * @param event 事件
         */
        private void deliver(AgentEvent event) {
            try {
                subscriber.onNext(event);
            } catch (RuntimeException exception) {
                LOGGER.warn(SUBSCRIBER_FAILED, exception);
                done = true;
            }
        }

        /**
         * 以完成或错误结束这个订阅，事件都投递完了才发。调用方必须持有发布者的锁。
         */
        private void finish() {
            if (done || cursor < log.size()) {
                return;
            }
            done = true;
            if (failure == null) {
                subscriber.onComplete();
            } else {
                subscriber.onError(failure);
            }
        }
    }
}
