package io.github.ggbnffj.holdfast.testing;

import io.github.ggbnffj.holdfast.AgentEvent;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * 事件收集器：订阅一个运行的事件流，把收到的事件按顺序记下来，供测试断言。
 *
 * 职责说明：
 * 实现了响应式流的订阅者，一订阅就申请全部事件，不做背压。事件在分发线程上异步到达，
 * 所以测试在运行结束后要用等待方法确认流已经收尾，再读列表。列表本身线程安全。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class EventCollector implements Flow.Subscriber<AgentEvent> {

    private final List<AgentEvent> events = new CopyOnWriteArrayList<>();
    private final List<Throwable> failures = new CopyOnWriteArrayList<>();
    private final CountDownLatch terminated = new CountDownLatch(1);
    private final Object eventLock = new Object();
    private volatile boolean completed;

    /**
     * 订阅一个事件流。
     *
     * @param publisher 事件流
     * @return 收集器本身，便于链式断言
     */
    public static EventCollector subscribe(Flow.Publisher<AgentEvent> publisher) {
        EventCollector collector = new EventCollector();
        publisher.subscribe(collector);
        return collector;
    }

    /**
     * 一订阅就申请全部事件。
     *
     * @param newSubscription 订阅凭证
     */
    @Override
    public void onSubscribe(Flow.Subscription newSubscription) {
        newSubscription.request(Long.MAX_VALUE);
    }

    /**
     * 把事件记到列表里。
     *
     * @param event 事件
     */
    @Override
    public void onNext(AgentEvent event) {
        synchronized (eventLock) {
            events.add(event);
            eventLock.notifyAll();
        }
    }

    /**
     * 把异常记下来并结束等待。
     *
     * @param throwable 异常
     */
    @Override
    public void onError(Throwable throwable) {
        failures.add(throwable);
        terminated.countDown();
    }

    /**
     * 记下流已正常结束。
     */
    @Override
    public void onComplete() {
        completed = true;
        terminated.countDown();
    }

    /**
     * 收到的事件，按顺序。
     *
     * @return 事件列表
     */
    public List<AgentEvent> events() {
        return List.copyOf(events);
    }

    /**
     * 收到的事件类型名，按顺序。
     *
     * @return 类型名的列表，例如 RunStarted
     */
    public List<String> typeNames() {
        return events.stream().map(event -> event.getClass().getSimpleName()).collect(Collectors.toUnmodifiableList());
    }

    /**
     * 事件流是否已正常结束。
     *
     * @return 收到完成信号时为 true
     */
    public boolean completed() {
        return completed;
    }

    /**
     * 事件流是否以异常结束，以及异常是什么。
     *
     * @return 异常列表，正常结束时为空
     */
    public List<Throwable> failures() {
        return List.copyOf(failures);
    }

    /**
     * 等至少收到指定数量的事件。
     *
     * @param count   事件数量
     * @param timeout 最长等待时间
     * @return 在时限内收够时为 true
     */
    public boolean awaitEventCount(int count, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        synchronized (eventLock) {
            while (events.size() < count) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0L) {
                    return false;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(eventLock, remaining);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return true;
        }
    }

    /**
     * 等事件流收尾，无论正常完成还是出错。
     *
     * @param timeout 最长等待时间
     * @return 在时限内收尾时为 true
     */
    public boolean awaitTerminated(Duration timeout) {
        try {
            return terminated.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
