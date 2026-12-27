package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.TelemetryListener;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.RunId;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 遥测调度器的契约：异步批量投递、监听器异常隔离、队列满不阻塞并汇报丢弃。
 *
 * 测试接缝说明：直接用内存监听器与短容量队列驱动，不依赖日志或指标适配器；等待用闩而不是睡眠。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class TelemetryDispatcherTest {

    private static final RunId RUN = new RunId("r1");
    private static final ConfigSnapshotHash HASH = new ConfigSnapshotHash("hash-1");
    private static final Duration WAIT = Duration.ofSeconds(5);

    @Test
    void shouldDeliverEventsAndKeepGoingAfterAListenerFails() throws Exception {
        CountDownLatch seen = new CountDownLatch(2);
        TelemetryListener failing = event -> {
            throw new IllegalStateException("监听器故障");
        };
        TelemetryListener counting = event -> seen.countDown();
        TelemetryDispatcher dispatcher = new TelemetryDispatcher(List.of(failing, counting), 16);
        try {
            dispatcher.emit(new TelemetryEvent.RunQueued(RUN, HASH));
            dispatcher.emit(new TelemetryEvent.RunStarted(RUN, 1L));

            assertThat(seen.await(WAIT.toMillis(), TimeUnit.MILLISECONDS))
                    .as("一个监听器抛异常不应影响另一个").isTrue();
        } finally {
            dispatcher.close();
        }
    }

    @Test
    void shouldNotBlockWhenTheQueueIsFullAndReportDroppedEvents() throws Exception {
        CountDownLatch blocking = new CountDownLatch(1);
        CountDownLatch entered = new CountDownLatch(1);
        List<TelemetryEvent> received = new CopyOnWriteArrayList<>();
        CountDownLatch droppedSeen = new CountDownLatch(1);
        TelemetryListener listener = event -> {
            if (event instanceof TelemetryEvent.EventsDropped) {
                droppedSeen.countDown();
            }
            received.add(event);
            entered.countDown();
            try {
                blocking.await(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        };
        TelemetryDispatcher dispatcher = new TelemetryDispatcher(List.of(listener), 1);
        try {
            dispatcher.emit(new TelemetryEvent.RunQueued(RUN, HASH));
            assertThat(entered.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
            dispatcher.emit(new TelemetryEvent.RunStarted(RUN, 1L));
            dispatcher.emit(new TelemetryEvent.RunFinishing(RUN));
            assertThat(dispatcher.droppedCount()).as("队列满时立即丢弃，不阻塞").isEqualTo(1L);

            blocking.countDown();
            dispatcher.emit(new TelemetryEvent.RunFinished(RUN,
                    io.github.ggbnffj.holdfast.port.RunStatus.COMPLETED,
                    io.github.ggbnffj.holdfast.port.FinishCause.GOAL_REACHED,
                    io.github.ggbnffj.holdfast.port.Usage.NONE, 2L));

            assertThat(droppedSeen.await(WAIT.toMillis(), TimeUnit.MILLISECONDS))
                    .as("下一次成功入队时补发丢弃汇总").isTrue();
            assertThat(received).anyMatch(event -> event instanceof TelemetryEvent.EventsDropped);
        } finally {
            dispatcher.close();
        }
    }

    @Test
    void shouldStopAcceptingAfterClose() throws Exception {
        List<TelemetryEvent> received = new CopyOnWriteArrayList<>();
        TelemetryDispatcher dispatcher = new TelemetryDispatcher(List.of(received::add), 4);
        dispatcher.emit(new TelemetryEvent.RunQueued(RUN, HASH));
        dispatcher.close();
        dispatcher.emit(new TelemetryEvent.RunStarted(RUN, 1L));

        assertThat(received).hasSize(1);
    }

    @Test
    void shouldEmitNodeBudgetExhaustionUnderTheNodeGatePrefixWithoutNodeId() throws Exception {
        List<TelemetryEvent> received = new CopyOnWriteArrayList<>();
        CountDownLatch seen = new CountDownLatch(2);
        TelemetryListener listener = event -> {
            received.add(event);
            seen.countDown();
        };
        TelemetryDispatcher dispatcher = new TelemetryDispatcher(List.of(listener), 8);
        try {
            dispatcher.budgetExhausted(RUN, BudgetGate.TOKENS, 12L, 10L);
            dispatcher.nodeBudgetExhausted(RUN, "node-a", BudgetGate.TOKENS, 8L, 5L);

            assertThat(seen.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
            assertThat(received).filteredOn(TelemetryEvent.BudgetExhausted.class::isInstance)
                    .map(TelemetryEvent.BudgetExhausted.class::cast)
                    .containsExactly(
                            new TelemetryEvent.BudgetExhausted(RUN, "tokens", 12L, 10L),
                            new TelemetryEvent.BudgetExhausted(RUN, "node.tokens", 8L, 5L));
            assertThat(received.toString()).doesNotContain("node-a");
        } finally {
            dispatcher.close();
        }
    }
}
