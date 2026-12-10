package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.TelemetryListener;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallStatus;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.TraceContext;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 追踪上下文在遥测事件里的贯穿：运行、模型尝试与工具调用共享同一对标识与尝试序号。
 *
 * 测试接缝说明：
 * 直接把追踪上下文登记到遥测调度器，再发运行、模型与工具事件；关闭调度器时排空队列，
 * 不需要 sleep，也不依赖真实追踪实现。
 *
 * @author liushuo
 * @date 2026/12/09
 */
class TraceTelemetryTest {

    /** 运行标识。 */
    private static final RunId RUN = new RunId("r1");

    /** 追踪上下文。 */
    private static final TraceContext TRACE = new TraceContext("0123456789abcdef", "01234567");

    @Test
    void shouldAttachTheSameTraceAndAttemptNumberToRunModelAndToolEvents() {
        List<TelemetryEvent> events = new CopyOnWriteArrayList<>();
        TelemetryListener collector = events::add;
        TelemetryDispatcher dispatcher = new TelemetryDispatcher(List.of(collector), 128);
        dispatcher.runTrace(RUN, TRACE, 2);

        dispatcher.runStarted(RUN, 5L);
        dispatcher.modelAttempt(RUN, "default", new Usage(1, 2), 0L, 10L, 3L,
                ModelCallStatus.COMPLETED, null);
        dispatcher.toolCall(RUN, "search", ToolStatus.SUCCEEDED, 4L);
        dispatcher.runFinished(RUN, RunStatus.COMPLETED, FinishCause.GOAL_REACHED, new Usage(1, 2), 20L);
        dispatcher.close();

        assertThat(events).filteredOn(TelemetryEvent.RunStarted.class::isInstance)
                .singleElement()
                .satisfies(event -> assertThat(((TelemetryEvent.RunStarted) event).trace()).isEqualTo(TRACE));
        assertThat(events).filteredOn(TelemetryEvent.ModelAttempt.class::isInstance)
                .singleElement()
                .satisfies(event -> {
                    TelemetryEvent.ModelAttempt attempt = (TelemetryEvent.ModelAttempt) event;
                    assertThat(attempt.trace()).isEqualTo(TRACE);
                    assertThat(attempt.attemptNo()).isEqualTo(2);
                });
        assertThat(events).filteredOn(TelemetryEvent.ToolCall.class::isInstance)
                .singleElement()
                .satisfies(event -> assertThat(((TelemetryEvent.ToolCall) event).trace()).isEqualTo(TRACE));
        assertThat(events).filteredOn(TelemetryEvent.RunFinished.class::isInstance)
                .singleElement()
                .satisfies(event -> assertThat(((TelemetryEvent.RunFinished) event).trace()).isEqualTo(TRACE));
    }

    @Test
    void shouldKeepOldConstructorsWorkingWithoutTrace() {
        TelemetryEvent.RunStarted started = new TelemetryEvent.RunStarted(RUN, 1L);

        assertThat(started.trace().present()).isFalse();
    }
}
