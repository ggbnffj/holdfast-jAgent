package io.github.ggbnffj.holdfast.web.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * SSE 事件编码的契约：持久事件带会话标识与顺序号的 id，增量与取消不带 id。
 *
 * 测试接缝说明：纯字符串与 JSON 断言，不启动容器。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class SseEventEncoderTest {

    private static final SessionId SESSION = new SessionId("s1");
    private static final RunId RUN = new RunId("r1");
    private static final Usage USAGE = new Usage(5, 8);

    private final SseEventEncoder encoder = new SseEventEncoder(new ObjectMapper());

    @Test
    void shouldEncodeAPersistentEventWithItsCursor() {
        String frame = encoder.encode(new AgentEvent.RunStarted(SESSION, 3L, RUN));

        assertThat(frame).contains("id: s1:3", "event: RunStarted", "\"type\":\"RunStarted\"",
                "\"sessionId\":\"s1\"", "\"runId\":\"r1\"", "\"seq\":3");
        assertThat(frame).endsWith("\n\n");
    }

    @Test
    void shouldEncodeADeltaWithoutACursor() {
        String frame = encoder.encode(new AgentEvent.MessageDelta(SESSION, RUN, "你好"));

        assertThat(frame).doesNotContain("id:");
        assertThat(frame).contains("event: MessageDelta", "\"text\":\"你好\"");
    }

    @Test
    void shouldEncodeAToolEvent() {
        String frame = encoder.encode(new AgentEvent.ToolCompleted(SESSION, 4L, RUN, "c1", "search",
                ToolStatus.SUCCEEDED));

        assertThat(frame).contains("id: s1:4", "\"callId\":\"c1\"", "\"toolName\":\"search\"",
                "\"status\":\"SUCCEEDED\"");
    }

    @Test
    void shouldEncodeACompletedOutcome() {
        RunOutcome outcome = new RunOutcome(RUN, SESSION, RunStatus.COMPLETED, FinishCause.GOAL_REACHED, "答",
                USAGE);

        String frame = encoder.encode(new AgentEvent.RunCompleted(SESSION, 5L, RUN, outcome));

        assertThat(frame).contains("id: s1:5", "event: RunCompleted", "\"status\":\"COMPLETED\"",
                "\"cause\":\"GOAL_REACHED\"", "\"text\":\"答\"", "\"inputTokens\":5", "\"outputTokens\":8");
    }

    @Test
    void shouldEncodeACancellationWithoutACursor() {
        RunOutcome outcome = new RunOutcome(RUN, SESSION, RunStatus.CANCELLED, FinishCause.CANCELLED, "",
                USAGE);

        String frame = encoder.encode(new AgentEvent.RunCancelled(SESSION, RUN, outcome));

        assertThat(frame).doesNotContain("id:");
        assertThat(frame).contains("event: RunCancelled", "\"status\":\"CANCELLED\"");
    }

    @Test
    void shouldEncodeApprovalEventsWithTheirCursor() {
        String frame = encoder.encode(new AgentEvent.ApprovalDecided(SESSION, 7L, RUN, "c1",
                io.github.ggbnffj.holdfast.port.ApprovalStatus.APPROVED, "bob", "同意", null));

        assertThat(frame).contains("id: s1:7", "event: ApprovalDecided", "\"callId\":\"c1\"",
                "\"status\":\"APPROVED\"", "\"approverRef\":\"bob\"");
    }
}
