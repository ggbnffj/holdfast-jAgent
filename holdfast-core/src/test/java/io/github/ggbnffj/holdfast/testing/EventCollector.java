package io.github.ggbnffj.holdfast.testing;

import io.github.ggbnffj.holdfast.AgentEvent;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Flow;
import java.util.stream.Collectors;

/**
 * 事件收集器：订阅一个运行的事件流，把收到的事件按顺序记下来，供测试断言。
 *
 * 职责说明：
 * 实现了响应式流的订阅者，一订阅就申请全部事件，不做背压。测试在运行结束后直接读列表。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class EventCollector implements Flow.Subscriber<AgentEvent> {

    private static final int LIST_CAPACITY = 16;

    private final List<AgentEvent> events = new ArrayList<>(LIST_CAPACITY);
    private final List<Throwable> failures = new ArrayList<>(1);
    private Flow.Subscription subscription;
    private boolean completed;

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
     */
    @Override
    public void onSubscribe(Flow.Subscription newSubscription) {
        subscription = newSubscription;
        subscription.request(Long.MAX_VALUE);
    }

    /**
     * 把事件记到列表里。
     */
    @Override
    public void onNext(AgentEvent event) {
        events.add(event);
    }

    /**
     * 把异常记下来。
     */
    @Override
    public void onError(Throwable throwable) {
        failures.add(throwable);
    }

    /**
     * 记下流已正常结束。
     */
    @Override
    public void onComplete() {
        completed = true;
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
}
