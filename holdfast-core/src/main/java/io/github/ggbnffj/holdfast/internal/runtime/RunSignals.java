package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.routing.RouteDecision;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 一个运行对外的两路信号：事件流与最终结果。
 *
 * 职责说明：
 * 受理时创建，运行句柄拿着它；运行尝试在执行的线程上往里发事件、在结束时给出最终结果。
 * 事件投递在分发线程上异步进行，所以结果可见时，订阅者可能还在收最后几个事件；需要等事件收完的调用方
 * 应当订阅事件流并等待它的完成信号。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class RunSignals {

    /** 这个运行的事件流。 */
    private final AgentEventPublisher events = new AgentEventPublisher();

    /** 这个运行的内存取消令牌，受理时创建，与运行行上的取消事实两路传递。 */
    private final RunCancellation cancellation = new RunCancellation();

    /** 最终结果，只由运行尝试完成一次。 */
    private final CompletableFuture<RunOutcome> outcome = new CompletableFuture<>();

    /** 实例是否已经请求停机，运行尝试在安全点据此写回排队。 */
    private final AtomicBoolean shutdownRequested = new AtomicBoolean();

    /** 受理时的路由决策，没有场景信号时为空。 */
    private volatile RouteDecision routeDecision;

    /**
     * 创建一对空的信号。
     */
    RunSignals() {
    }

    /**
     * 事件流，运行结束后订阅也能收到全部已发出的事件。
     *
     * @return 事件流的发布者
     */
    Flow.Publisher<AgentEvent> events() {
        return events;
    }

    /**
     * 这个运行的内存取消令牌。
     *
     * @return 取消令牌
     */
    RunCancellation cancellation() {
        return cancellation;
    }

    /**
     * 最终结果。返回的是只能读的阶段，调用方不能替运行完成它。
     *
     * @return 以最终结果完成的阶段，运行异常终止时以异常完成
     */
    CompletionStage<RunOutcome> outcome() {
        return outcome.minimalCompletionStage();
    }

    /**
     * 发出一个事件。
     *
     * @param event 事件
     * @throws IllegalStateException 事件流已经结束
     */
    void publish(AgentEvent event) {
        events.publish(event);
    }

    /**
     * 请求停机：运行尝试在下一个安全点把运行写回排队并交出执行权。重复调用无副作用。
     */
    void requestShutdown() {
        shutdownRequested.set(true);
    }

    /**
     * 实例是否已经请求停机。
     *
     * @return 已经请求停机时为 true
     */
    boolean shutdownRequested() {
        return shutdownRequested.get();
    }

    /**
     * 记下受理时的路由决策，供开场提交写成条目。
     *
     * @param decision 路由决策
     */
    void routeDecision(RouteDecision decision) {
        this.routeDecision = decision;
    }

    /**
     * 受理时的路由决策。
     *
     * @return 路由决策，没有场景信号时为空
     */
    RouteDecision routeDecision() {
        return routeDecision;
    }

    /**
     * 以最终结果结束：先让事件流正常结束，再让结果可见。
     *
     * @param result 最终结果
     */
    void complete(RunOutcome result) {
        events.terminate();
        outcome.complete(Objects.requireNonNull(result, "最终结果不能为空"));
    }

    /**
     * 以异常结束：事件流以同一个异常结束，结果以异常完成。运行已经结束后再调用没有效果。
     *
     * @param cause 运行异常终止的原因
     */
    void fail(Throwable cause) {
        events.terminate(cause);
        outcome.completeExceptionally(Objects.requireNonNull(cause, "异常不能为空"));
    }

    /**
     * 结果是否已经给出，无论成功还是异常。
     *
     * @return 已给出时为 true
     */
    boolean terminal() {
        return outcome.isDone();
    }
}
