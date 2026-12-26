package io.github.ggbnffj.holdfast.architecture;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 兼容比较器的反例测试：把被篡改的冻结文本与当前文本喂给比较逻辑，确认每一类破坏都能被抓到。
 *
 * 测试接缝说明：
 * 直接调用 ContractFiles.compare，不读仓库文件。覆盖删除公开类型、修改公开签名、修改配置默认值、
 * 修改端点、删除错误原因、修改条目类型对照、改写 SSE 帧、未登记新增与已登记新增。
 *
 * @author liushuo
 * @date 2026/12/26
 */
class CompatibilityCounterexampleTest {

    @Test
    void shouldCatchARemovedPublicType() {
        List<String> baseline = List.of("class io.github.ggbnffj.holdfast.AgentClient",
                "class io.github.ggbnffj.holdfast.AgentSession");
        List<String> current = List.of("class io.github.ggbnffj.holdfast.AgentClient");

        ContractFiles.Comparison comparison = ContractFiles.compare(baseline, current, List.of());

        assertFalse(comparison.compatible());
        assertTrue(comparison.removed().contains("class io.github.ggbnffj.holdfast.AgentSession"));
    }

    @Test
    void shouldCatchAChangedPublicSignature() {
        List<String> baseline = List.of("method io.github.ggbnffj.holdfast.AgentClient.start(io.github.ggbnffj.holdfast.RunSpec):io.github.ggbnffj.holdfast.RunHandle public");
        List<String> current = List.of("method io.github.ggbnffj.holdfast.AgentClient.start(io.github.ggbnffj.holdfast.RunSpec):io.github.ggbnffj.holdfast.AgentSession public");

        ContractFiles.Comparison comparison = ContractFiles.compare(baseline, current, List.of());

        assertFalse(comparison.compatible());
        assertTrue(comparison.removed().contains(baseline.get(0)));
        assertTrue(comparison.unregistered().contains(current.get(0)));
    }

    @Test
    void shouldCatchAChangedConfigDefault() {
        List<String> baseline = List.of("holdfast.lease.ttl=PT30S", "holdfast.session.queue-limit=8");
        List<String> current = List.of("holdfast.lease.ttl=PT60S", "holdfast.session.queue-limit=8");

        ContractFiles.Comparison comparison = ContractFiles.compare(baseline, current, List.of());

        assertFalse(comparison.compatible());
        assertTrue(comparison.removed().contains("holdfast.lease.ttl=PT30S"));
        assertTrue(comparison.unregistered().contains("holdfast.lease.ttl=PT60S"));
    }

    @Test
    void shouldCatchAChangedEndpoint() {
        List<String> baseline = List.of("GET /agent/runs/{runId}", "POST /agent/runs/{runId}/cancel");
        List<String> current = List.of("GET /agent/runs/{id}", "POST /agent/runs/{runId}/cancel");

        ContractFiles.Comparison comparison = ContractFiles.compare(baseline, current, List.of());

        assertFalse(comparison.compatible());
        assertTrue(comparison.removed().contains("GET /agent/runs/{runId}"));
    }

    @Test
    void shouldCatchARemovedErrorReason() {
        List<String> baseline = List.of("admission-reason SESSION_BUSY", "finish-cause GOAL_REACHED");
        List<String> current = List.of("finish-cause GOAL_REACHED");

        ContractFiles.Comparison comparison = ContractFiles.compare(baseline, current, List.of());

        assertFalse(comparison.compatible());
        assertTrue(comparison.removed().contains("admission-reason SESSION_BUSY"));
    }

    @Test
    void shouldCatchAChangedEntryTypeMapping() {
        List<String> baseline = List.of("MESSAGE_USER=message.user", "APPROVAL_REQUESTED=approval.requested");
        List<String> current = List.of("MESSAGE_USER=user.message", "APPROVAL_REQUESTED=approval.requested");

        ContractFiles.Comparison comparison = ContractFiles.compare(baseline, current, List.of());

        assertFalse(comparison.compatible());
        assertTrue(comparison.removed().contains("MESSAGE_USER=message.user"));
        assertTrue(comparison.unregistered().contains("MESSAGE_USER=user.message"));
    }

    @Test
    void shouldCatchAChangedSseFrame() {
        List<String> baseline = ContractFiles.frameBlocks(List.of("frame RunStarted", "id: s1:3", "event: RunStarted",
                "data: {\"type\":\"RunStarted\",\"sessionId\":\"s1\",\"runId\":\"r1\",\"seq\":3}", "end"));
        List<String> current = ContractFiles.frameBlocks(List.of("frame RunStarted", "event: RunStarted", "id: s1:3",
                "data: {\"type\":\"RunStarted\",\"sessionId\":\"s1\",\"runId\":\"r1\",\"seq\":3}", "end"));

        ContractFiles.Comparison comparison = ContractFiles.compare(baseline, current, List.of());

        assertFalse(comparison.compatible());
        assertTrue(comparison.removed().stream().anyMatch(block -> block.contains("id: s1:3")));
        assertTrue(comparison.unregistered().stream().anyMatch(block -> block.contains("event: RunStarted")));
    }

    @Test
    void shouldCatchAnUnregisteredAddition() {
        List<String> baseline = List.of("class io.github.ggbnffj.holdfast.AgentClient");
        List<String> current = List.of("class io.github.ggbnffj.holdfast.AgentClient",
                "class io.github.ggbnffj.holdfast.NewFacade");

        ContractFiles.Comparison comparison = ContractFiles.compare(baseline, current, List.of());

        assertFalse(comparison.compatible());
        assertTrue(comparison.unregistered().contains("class io.github.ggbnffj.holdfast.NewFacade"));
    }

    @Test
    void shouldAcceptARegisteredAddition() {
        List<String> baseline = List.of("class io.github.ggbnffj.holdfast.AgentClient");
        List<String> current = List.of("class io.github.ggbnffj.holdfast.AgentClient",
                "class io.github.ggbnffj.holdfast.NewFacade");
        List<String> increments = List.of("class io.github.ggbnffj.holdfast.NewFacade");

        ContractFiles.Comparison comparison = ContractFiles.compare(baseline, current, increments);

        assertTrue(comparison.compatible(), comparison::describe);
    }
}
