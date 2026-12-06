package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * OpenAI 诊断到遥测的适配：宽容、凭据、调用、重试与渠道等待事件逐项转发。
 *
 * 测试接缝说明：用内存收集器接收事件，不启动模型服务。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class OpenAiTelemetryDiagnosticsTest {

    private static final String CHANNEL = "default";

    @Test
    void shouldTranslateEveryDiagnosticEvent() {
        List<TelemetryEvent> events = new ArrayList<>();
        OpenAiTelemetryDiagnostics diagnostics = new OpenAiTelemetryDiagnostics(CHANNEL, events::add);

        diagnostics.lenient(ModelLeniency.MISSING_USAGE);
        diagnostics.credentialResolved(CHANNEL, "1234");
        diagnostics.callStarted(CHANNEL, 2);
        diagnostics.callFinished(CHANNEL, 1);
        diagnostics.callLeftBehind(CHANNEL, 30L, 2);
        diagnostics.retryScheduled(CHANNEL, 1, 250L, ModelErrorCategory.RATE_LIMITED);
        diagnostics.circuitOpened(CHANNEL, 0, 1000L);
        diagnostics.channelQueued(CHANNEL, 1, 2);
        diagnostics.channelWaitTimedOut(CHANNEL, 0L);
        diagnostics.channelWaitTimedOut(CHANNEL, 25L);
        diagnostics.channelWaitCompleted(CHANNEL, 10L);

        assertThat(events).hasSize(11);
        assertThat(events.get(0)).isEqualTo(new TelemetryEvent.ModelLeniency(CHANNEL, "MISSING_USAGE"));
        assertThat(events.get(1)).isEqualTo(new TelemetryEvent.CredentialResolved(CHANNEL, "1234"));
        assertThat(events.get(2)).isEqualTo(new TelemetryEvent.ModelCallStarted(CHANNEL, 2));
        assertThat(events.get(3)).isEqualTo(new TelemetryEvent.ModelCallFinished(CHANNEL, 1));
        assertThat(events.get(4)).isEqualTo(new TelemetryEvent.ModelCallLeftBehind(CHANNEL, 30L, 2));
        assertThat(events.get(5)).isEqualTo(new TelemetryEvent.RetryScheduled(CHANNEL, 1, 250L, "RATE_LIMITED"));
        assertThat(events.get(6)).isEqualTo(new TelemetryEvent.CircuitOpened(CHANNEL, 0, 1000L));
        assertThat(events.get(7)).isEqualTo(new TelemetryEvent.ChannelQueued(CHANNEL, 1, 2));
        assertThat(events.get(8)).isEqualTo(new TelemetryEvent.ChannelWait(CHANNEL, 0L, "queue_full"));
        assertThat(events.get(9)).isEqualTo(new TelemetryEvent.ChannelWait(CHANNEL, 25L, "timed_out"));
        assertThat(events.get(10)).isEqualTo(new TelemetryEvent.ChannelWait(CHANNEL, 10L, "acquired"));
    }
}
