package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * 一个运行的事件流发布者：按顺序保存持久事件，向每个订阅者至少投递一次。
 *
 * 职责说明：
 * 持久事件记在运行自己的日志里，订阅者什么时候来都从第一条开始补，收完已发生的再接实时的；
 * 文本增量只投给订阅时已经在场的订阅者，晚到的订阅者不补收。发布只把事件放进每个订阅者的有界队列，
 * 投递在共享的分发线程上做，所以运行的线程不会被最慢的订阅者拖住。文本增量在队列满时丢弃，
 * 持久事件不丢：队列满时先挤掉最旧的文本增量，再放入持久事件。
 *
 * 约束说明：
 * 订阅者的回调在分发线程上执行，不在运行的线程上。回调抛出异常时，这个订阅者被视为已取消，运行不受影响。
 * 运行进入终态后流正常结束，异常终止则以错误结束。全部状态都在发布者的锁内读写，回调一律在锁外执行。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class AgentEventPublisher implements Flow.Publisher<AgentEvent> {

    /** 事件流的日志记录器，记录订阅者回调抛出的异常与分发任务被拒绝。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(AgentEventPublisher.class);

    /** 一问一答恰好发出三个持久事件，日志按这个容量起步。 */
    private static final int LOG_CAPACITY = 4;

    /** 运行结束前通常只有一个订阅者。 */
    private static final int SUBSCRIBERS_CAPACITY = 2;

    /** 每个订阅者最多排队多少个事件，文本增量超过就丢。 */
    private static final int PENDING_CAPACITY = 64;

    /** 空闲的分发线程保留的时长。 */
    private static final long KEEP_ALIVE_SECONDS = 60L;

    /** 分发线程名的前缀，出错时据此回溯到事件流。 */
    private static final String THREAD_NAME_PREFIX = "holdfast-events-";

    /** 分发线程名的序号。 */
    private static final AtomicInteger THREAD_SEQUENCE = new AtomicInteger();

    /** 构造分发线程的方法引用，线程命名统一交给下面的工厂。 */
    private static final Function<Runnable, Thread> THREAD_CREATOR = Thread::new;

    /** 分发线程工厂：守护线程，不阻止宿主进程退出。 */
    private static final ThreadFactory THREAD_FACTORY = runnable -> {
        Thread thread = THREAD_CREATOR.apply(runnable);
        thread.setName(THREAD_NAME_PREFIX + THREAD_SEQUENCE.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    };

    /** 共享的分发执行者：每个订阅同时最多一个投递任务，慢订阅者不会占住别的订阅者。 */
    private static final Executor DISPATCHER = new ThreadPoolExecutor(0, Integer.MAX_VALUE, KEEP_ALIVE_SECONDS,
            TimeUnit.SECONDS, new SynchronousQueue<>(), THREAD_FACTORY);

    /** 流结束后再发事件时报告的原因。 */
    private static final String ALREADY_TERMINATED = "事件流已经结束，不能再发事件";

    /** 申请数不合法时报告的原因。 */
    private static final String BAD_REQUEST = "申请的事件数必须为正数，实际是 ";

    /** 订阅者的回调抛出异常时记录的说明。 */
    private static final String SUBSCRIBER_FAILED = "事件订阅者处理事件时出错，已取消这个订阅者";

    /** 订阅者在订阅时抛出异常时记录的说明。 */
    private static final String SUBSCRIBE_FAILED = "事件订阅者订阅时出错，已忽略这个订阅者";

    /** 分发任务被拒绝时报告的原因。 */
    private static final String DISPATCH_REJECTED = "事件分发任务被拒绝，这个订阅者以错误结束";

    /** 这个运行已经发出的全部持久事件，按顺序。 */
    private final List<AgentEvent.Persistent> log = new ArrayList<>(LOG_CAPACITY);

    /** 还在接收事件的订阅。 */
    private final List<EventSubscription> subscriptions = new ArrayList<>(SUBSCRIBERS_CAPACITY);

    /** 流是否已经结束。 */
    private boolean terminated;

    /** 以错误结束时的原因，正常结束时为空。 */
    private Throwable failure;

    /**
     * 发出一个事件：持久事件记入日志，两类事件都放进每个订阅者的队列。调用方是运行的线程，不会被投递阻塞。
     *
     * @param event 事件
     * @throws IllegalStateException 流已经结束
     */
    synchronized void publish(AgentEvent event) {
        Objects.requireNonNull(event, "事件不能为空");
        if (terminated) {
            throw new IllegalStateException(ALREADY_TERMINATED);
        }
        if (event instanceof AgentEvent.Persistent persistent) {
            log.add(persistent);
        }
        for (EventSubscription subscription : subscriptions) {
            subscription.enqueue(event);
        }
    }

    /**
     * 以正常完成结束流。每个订阅者收完已入队的事件后收到完成信号。重复调用没有效果。
     */
    synchronized void terminate() {
        terminate(null);
    }

    /**
     * 以错误结束流。每个订阅者收完已入队的事件后收到错误。重复调用没有效果。
     *
     * @param cause 结束流的原因，正常完成时为空
     */
    synchronized void terminate(Throwable cause) {
        if (terminated) {
            return;
        }
        terminated = true;
        failure = cause;
        for (EventSubscription subscription : subscriptions) {
            subscription.finish(cause);
        }
        subscriptions.clear();
    }

    /**
     * 订阅事件流：先补发已经落库的持久事件，再接实时事件；文本增量只从订阅之后开始收。
     *
     * @param subscriber 订阅者
     */
    @Override
    public void subscribe(Flow.Subscriber<? super AgentEvent> subscriber) {
        Objects.requireNonNull(subscriber, "订阅者不能为空");
        EventSubscription subscription = new EventSubscription(subscriber);
        synchronized (this) {
            if (!terminated) {
                subscriptions.add(subscription);
            }
            for (AgentEvent.Persistent event : log) {
                subscription.seed(event);
            }
            if (terminated) {
                subscription.finish(failure);
            }
        }
        try {
            subscriber.onSubscribe(subscription);
        } catch (RuntimeException exception) {
            LOGGER.warn(SUBSCRIBE_FAILED, exception);
            synchronized (this) {
                subscriptions.remove(subscription);
                subscription.cancel();
            }
            return;
        }
        synchronized (this) {
            subscription.start();
        }
    }

    /**
     * 一个订阅者的凭证：队列、已申请的投递数，以及是否已经终止。
     */
    private final class EventSubscription implements Flow.Subscription {

        /** 接收事件的订阅者。 */
        private final Flow.Subscriber<? super AgentEvent> subscriber;

        /** 已经放进队列、还没投递的事件。 */
        private final Deque<AgentEvent> pending = new ArrayDeque<>(PENDING_CAPACITY);

        /** 订阅者申请了但还没投递的事件数。 */
        private long demand;

        /** 订阅者是否已经拿到自己的凭证。拿到之前不投递。 */
        private boolean started;

        /** 是否不会再收到新事件。 */
        private boolean finished;

        /** 结束这个订阅的原因：正常结束为空，出错时是错误。 */
        private Throwable failure;

        /** 是否已经结束，无论是完成、出错还是被取消。 */
        private boolean done;

        /** 是否已经有一个投递任务在分发线程上。 */
        private boolean draining;

        /**
         * 用订阅者构造。
         *
         * @param subscriber 接收事件的订阅者
         */
        EventSubscription(Flow.Subscriber<? super AgentEvent> subscriber) {
            this.subscriber = subscriber;
        }

        /**
         * 补一条订阅之前已经发生的持久事件，不占文本增量的容量。调用方必须持有发布者的锁。
         *
         * @param event 持久事件
         */
        private void seed(AgentEvent.Persistent event) {
            pending.addLast(event);
        }

        /**
         * 放入一个实时事件。文本增量在队列满时丢弃；持久事件在队列满时先挤掉最旧的文本增量。调用方必须持有发布者的锁。
         *
         * @param event 事件
         */
        private void enqueue(AgentEvent event) {
            if (done) {
                return;
            }
            if (event instanceof AgentEvent.Persistent) {
                while (pending.size() >= PENDING_CAPACITY && dropOldestDelta()) {
                    continue;
                }
                pending.addLast(event);
            } else if (pending.size() < PENDING_CAPACITY) {
                pending.addLast(event);
            } else {
                return;
            }
            schedule();
        }

        /**
         * 丢掉队列里最旧的一条文本增量。调用方必须持有发布者的锁。
         *
         * @return 丢掉了一条时为 true；队列里全是持久事件时为 false
         */
        private boolean dropOldestDelta() {
            Iterator<AgentEvent> events = pending.iterator();
            while (events.hasNext()) {
                if (!(events.next() instanceof AgentEvent.Persistent)) {
                    events.remove();
                    return true;
                }
            }
            return false;
        }

        /**
         * 标记不会再收到新事件，收完队列后结束。调用方必须持有发布者的锁。
         *
         * @param cause 结束的原因，正常结束时为空
         */
        private void finish(Throwable cause) {
            if (done || finished) {
                return;
            }
            finished = true;
            failure = cause;
            schedule();
        }

        /**
         * 订阅者已经拿到凭证，开始投递。调用方必须持有发布者的锁。
         */
        private void start() {
            started = true;
            schedule();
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
                    finished = true;
                    failure = new IllegalArgumentException(BAD_REQUEST + count);
                    pending.clear();
                    demand = 0;
                } else {
                    demand = demand > Long.MAX_VALUE - count ? Long.MAX_VALUE : demand + count;
                }
                schedule();
            }
        }

        /**
         * 取消订阅：丢掉还没投递的事件，不再收到回调。
         */
        @Override
        public void cancel() {
            synchronized (AgentEventPublisher.this) {
                done = true;
                pending.clear();
            }
        }

        /**
         * 如果条件允许，交给分发线程投递。调用方必须持有发布者的锁。
         */
        private void schedule() {
            if (!started || done || draining) {
                return;
            }
            if (pending.isEmpty() && !finished) {
                return;
            }
            draining = true;
            try {
                DISPATCHER.execute(this::drain);
            } catch (RuntimeException exception) {
                LOGGER.warn(DISPATCH_REJECTED, exception);
                done = true;
                draining = false;
                pending.clear();
                try {
                    subscriber.onError(new IllegalStateException(DISPATCH_REJECTED, exception));
                } catch (RuntimeException failure) {
                    LOGGER.warn(SUBSCRIBER_FAILED, failure);
                }
            }
        }

        /**
         * 在分发线程上按申请数尽量投递；队列空了且不再有新事件时，发出完成或错误。
         */
        private void drain() {
            while (true) {
                AgentEvent event;
                Throwable terminal = null;
                synchronized (AgentEventPublisher.this) {
                    if (done) {
                        draining = false;
                        return;
                    }
                    if (demand > 0 && !pending.isEmpty()) {
                        event = pending.pollFirst();
                        demand--;
                    } else if (finished && pending.isEmpty()) {
                        done = true;
                        draining = false;
                        event = null;
                        terminal = failure == null ? null : failure;
                    } else {
                        draining = false;
                        return;
                    }
                }
                if (event != null) {
                    deliver(event);
                } else {
                    finishSubscription(terminal);
                    return;
                }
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
                synchronized (AgentEventPublisher.this) {
                    done = true;
                    pending.clear();
                }
            }
        }

        /**
         * 以完成或错误结束这个订阅。
         *
         * @param cause 结束的原因，正常完成时为空
         */
        private void finishSubscription(Throwable cause) {
            if (cause == null) {
                subscriber.onComplete();
            } else {
                subscriber.onError(cause);
            }
        }
    }
}
