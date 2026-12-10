package io.github.ggbnffj.holdfast.web.internal;

import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 条目到事件翻译的契约：工具调用与结果用调用标识配对，取消事件不带顺序号，没有对应事件的条目跳过。
 *
 * 测试接缝说明：纯内存对象，不涉及连接与网络。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class SseEntryEventsTest {

    private static final SessionId SESSION = new SessionId("s1");
    private static final RunId RUN = new RunId("r1");
    private static final ConfigSnapshotHash HASH = new ConfigSnapshotHash("hash-1");
    private static final Usage USAGE = new Usage(2, 3);

    @Test
    void shouldPairToolResultWithTheCallName() {
        Map<String, String> toolNames = new HashMap<>();
        Entry call = new Entry(SESSION, RUN, 2L, 1,
                new EntryPayload.ToolCallRequest("c1", "search", "{}", RiskLevel.READ_ONLY));
        Entry result = new Entry(SESSION, RUN, 3L, 1,
                new EntryPayload.ToolResult("c1", ToolStatus.SUCCEEDED, "ok", false));

        AgentEvent started = SseEntryEvents.toEvent(call, toolNames, "");
        assertThat(started).isInstanceOfSatisfying(AgentEvent.ToolStarted.class,
                event -> assertThat(event.toolName()).isEqualTo("search"));
        toolNames.put("c1", "search");
        AgentEvent completed = SseEntryEvents.toEvent(result, toolNames, "");

        assertThat(completed).isInstanceOfSatisfying(AgentEvent.ToolCompleted.class, event -> {
            assertThat(event.toolName()).isEqualTo("search");
            assertThat(event.status()).isEqualTo(ToolStatus.SUCCEEDED);
        });
    }

    @Test
    void shouldTranslateCancelledRunWithoutACursor() {
        Entry finished = new Entry(SESSION, RUN, 4L, 1,
                new EntryPayload.RunFinished(RunStatus.CANCELLED, FinishCause.CANCELLED, USAGE));

        AgentEvent event = SseEntryEvents.toEvent(finished, Map.of(), "半截回答");

        assertThat(event).isInstanceOfSatisfying(AgentEvent.RunCancelled.class,
                cancelled -> assertThat(cancelled.outcome().text()).isEqualTo("半截回答"));
        assertThat(event).isNotInstanceOf(AgentEvent.Persistent.class);
    }

    @Test
    void shouldSkipEntriesWithoutAnEvent() {
        Entry created = new Entry(SESSION, RUN, 1L, 0, new EntryPayload.SessionCreated("assistant"));
        Entry input = new Entry(SESSION, RUN, 2L, 1, new EntryPayload.UserMessage("你好"));

        assertThat(SseEntryEvents.toEvent(created, Map.of(), "")).isNull();
        assertThat(SseEntryEvents.toEvent(input, Map.of(), "")).isNull();
    }

    @Test
    void shouldTranslateApprovalEntriesToPersistentEvents() {
        Entry requested = new Entry(SESSION, RUN, 5L, 1, new EntryPayload.ApprovalRequested("c1", "write", "{}",
                RiskLevel.WRITE, "建议", "tenant-a", null));
        Entry decided = new Entry(SESSION, RUN, 6L, 1, new EntryPayload.ApprovalDecided("c1",
                io.github.ggbnffj.holdfast.port.ApprovalStatus.APPROVED, "bob", "同意", java.time.Instant.EPOCH));

        assertThat(SseEntryEvents.toEvent(requested, Map.of(), ""))
                .isInstanceOfSatisfying(AgentEvent.ApprovalRequested.class,
                        event -> assertThat(event.toolName()).isEqualTo("write"));
        assertThat(SseEntryEvents.toEvent(decided, Map.of(), ""))
                .isInstanceOfSatisfying(AgentEvent.ApprovalDecided.class,
                        event -> assertThat(event.approverRef()).isEqualTo("bob"));
    }
}
