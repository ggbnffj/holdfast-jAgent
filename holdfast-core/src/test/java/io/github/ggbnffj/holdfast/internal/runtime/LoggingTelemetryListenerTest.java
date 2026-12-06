package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 日志监听器的契约：每条遥测事件都能描述成一行，且描述里只有元数据。
 *
 * 测试接缝说明：直接检查描述函数，不依赖 SLF4J 实现。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class LoggingTelemetryListenerTest {

    @Test
    void shouldDescribeEventsWithMetadataOnly() {
        String attempt = LoggingTelemetryListener.describe(new TelemetryEvent.ModelAttempt(new RunId("r1"),
                "default", new Usage(1, 2), 3L, 4L, 5L, "COMPLETED", ""));

        assertThat(attempt).contains("ModelAttempt", "runId=r1", "channel=default", "COMPLETED");
        assertThat(attempt).doesNotContain("你好");
    }

    @Test
    void shouldDescribeDroppedAndCredentialEvents() {
        String dropped = LoggingTelemetryListener.describe(new TelemetryEvent.EventsDropped("telemetry", 2L));
        String credential = LoggingTelemetryListener.describe(new TelemetryEvent.CredentialResolved("default",
                "1234"));

        assertThat(dropped).contains("EventsDropped", "telemetry", "count=2");
        assertThat(credential).contains("CredentialResolved", "fingerprint=1234");
    }
}
