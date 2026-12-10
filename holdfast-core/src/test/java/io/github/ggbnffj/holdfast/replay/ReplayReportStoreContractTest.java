package io.github.ggbnffj.holdfast.replay;

import io.github.ggbnffj.holdfast.internal.port.InMemoryReplayReportStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 回放报告存储端口的契约：按运行与按键存取、重复键返回赢家、无键覆盖与空结果。
 *
 * 测试接缝说明：
 * 用内存适配器验证端口语义，不依赖数据库。JDBC 适配器另有自己的契约测试验证 JSON 往返与唯一键行为。
 *
 * @author liushuo
 * @date 2026/12/10
 */
class ReplayReportStoreContractTest {

    /** 内存实现。 */
    private final ReplayReportStore store = new InMemoryReplayReportStore();

    @Test
    void shouldSaveAndFindByReplayRunId() {
        ReplayReport report = report("101", "201", "301", "完成", 12L);

        assertThat(store.save(report, null)).isSameAs(report);

        assertThat(store.findByReplayRunId(new RunId("201"))).containsSame(report);
        assertThat(store.findByReplayRunId(new RunId("999"))).isEmpty();
    }

    @Test
    void shouldSaveAndFindByIdempotencyKey() {
        ReplayReport report = report("101", "201", "301", "完成", 12L);

        assertThat(store.save(report, "key-1")).isSameAs(report);

        assertThat(store.findByIdempotencyKey("key-1")).containsSame(report);
        assertThat(store.findByReplayRunId(new RunId("201"))).containsSame(report);
        assertThat(store.findByIdempotencyKey("key-2")).isEmpty();
        assertThat(store.findByIdempotencyKey(" ")).isEmpty();
    }

    @Test
    void shouldReturnTheFirstReportWhenTheSameKeyIsSavedTwice() {
        ReplayReport first = report("101", "201", "301", "第一次", 12L);
        ReplayReport second = report("101", "202", "302", "第二次", 34L);

        assertThat(store.save(first, "same-key")).isSameAs(first);
        assertThat(store.save(second, "same-key")).isSameAs(first);

        assertThat(store.findByIdempotencyKey("same-key")).containsSame(first);
        assertThat(store.findByReplayRunId(new RunId("202"))).isEmpty();
    }

    @Test
    void shouldOverwriteByRunAndKeepTheKeyPointingAtTheSameReplay() {
        ReplayReport first = report("101", "201", "301", "第一次", 12L);
        ReplayReport second = report("101", "201", "301", "第二次", 34L);

        store.save(first, "key-1");
        assertThat(store.save(second, null)).isSameAs(second);

        assertThat(store.findByReplayRunId(new RunId("201"))).containsSame(second);
        assertThat(store.findByIdempotencyKey("key-1")).containsSame(second);
    }

    /**
     * 构造一份报告，带一条条目差异与一次工具调用，覆盖 JSON 往返需要的字段。
     *
     * @param originalRunId 原运行标识
     * @param replayRunId   回放运行标识
     * @param sessionId     回放会话标识
     * @param failureReason 失败说明，成功时为 null
     * @param elapsedMillis 耗时毫秒数
     * @return 回放报告
     */
    private static ReplayReport report(String originalRunId, String replayRunId, String sessionId,
            String failureReason, long elapsedMillis) {
        return new ReplayReport(new RunId(originalRunId), new RunId(replayRunId), new SessionId(sessionId),
                ReplayMode.FULL, RunStatus.COMPLETED, FinishCause.GOAL_REACHED, new Usage(3, 4), true, true,
                false, List.of(new ReplayReport.EntryDifference(0, "left", "right")),
                List.of(new ReplayReport.ToolReplay("c1", "lookup", "{\"id\":1}",
                        ReplayReport.ToolResultSource.RECORDED, ToolStatus.SUCCEEDED, ToolStatus.SUCCEEDED, true)),
                elapsedMillis, failureReason);
    }
}
