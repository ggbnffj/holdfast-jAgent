package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayChannelConfig;
import io.github.ggbnffj.holdfast.replay.ReplayConfigSource;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcReplayReportStore;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 回放报告 JDBC 适配的契约：按运行与按键存取、重复键赢家、无键覆盖与 JSON 往返。
 *
 * 测试接缝说明：
 * 用 MySQL 验证建表脚本、唯一键与报告文本的往返；地址未配置时整类用例跳过。
 *
 * @author liushuo
 * @date 2026/12/10
 */
class JdbcReplayReportStoreTest {

    /** 系统属性前缀。 */
    private static final String PROPERTY_PREFIX = "holdfast.test.mysql";

    /** 默认用户名。 */
    private static final String DEFAULT_USER = "root";

    /** 测试表前缀。 */
    private static final String PREFIX = "hfr";

    /** 数据库测试环境。 */
    private JdbcTestDatabase database;

    /** 被测适配器。 */
    private JdbcReplayReportStore store;

    @BeforeEach
    void openDatabase() {
        database = JdbcTestDatabase.open(PROPERTY_PREFIX, PREFIX, DEFAULT_USER);
        database.reset();
        store = new JdbcReplayReportStore(database.dataSource(), database.prefix(), new SimpleJsonCodec());
    }

    @AfterEach
    void dropTables() {
        if (database != null) {
            database.drop(PREFIX);
        }
    }

    @Test
    void shouldSaveAndLoadByRunIdAndIdempotencyKey() {
        ReplayReport report = report("100", "200", "300", null, 15L);

        assertThat(store.save(report, "key-1")).isEqualTo(report);

        assertThat(store.findByReplayRunId(new RunId("200"))).contains(report);
        assertThat(store.findByIdempotencyKey("key-1")).contains(report);
    }

    @Test
    void shouldReturnTheWinnerWhenTheSameKeyIsSavedTwice() {
        ReplayReport first = report("100", "200", "300", "第一次", 15L);
        ReplayReport second = report("100", "201", "301", "第二次", 25L);

        assertThat(store.save(first, "same-key")).isEqualTo(first);
        assertThat(store.save(second, "same-key")).isEqualTo(first);

        assertThat(store.findByIdempotencyKey("same-key")).contains(first);
        assertThat(store.findByReplayRunId(new RunId("201"))).isEmpty();
    }

    @Test
    void shouldUpsertByRunIdWithoutKeyAndKeepTheKeyPointingAtTheSameReplay() {
        ReplayReport first = report("100", "200", "300", "第一次", 15L);
        ReplayReport second = report("100", "200", "300", "第二次", 25L);

        store.save(first, "key-1");
        assertThat(store.save(second, null)).isEqualTo(second);

        assertThat(store.findByReplayRunId(new RunId("200"))).contains(second);
        assertThat(store.findByIdempotencyKey("key-1")).contains(second);
    }

    @Test
    void shouldReturnEmptyForUnknownRunIdAndKey() {
        assertThat(store.findByReplayRunId(new RunId("999"))).isEmpty();
        assertThat(store.findByIdempotencyKey("missing")).isEmpty();
        assertThat(store.findByIdempotencyKey(" ")).isEmpty();
    }

    @Test
    void shouldShareConfigSourceReportsAcrossStoreInstances() {
        JdbcReplayReportStore other = new JdbcReplayReportStore(database.dataSource(), database.prefix(),
                new SimpleJsonCodec());
        ReplayReport report = new ReplayReport(new RunId("100"), new RunId("200"), new SessionId("300"),
                ReplayMode.HALF, RunStatus.COMPLETED, FinishCause.GOAL_REACHED, new Usage(7, 8), true, true,
                false, List.of(), List.of(), 15L, null,
                List.of(new ReplayChannelConfig("default", ReplayConfigSource.CANDIDATE,
                        new ModelChannelConfig("default", "model-c", "low", 0.7, 2000, 40_000, 80_000, "1")),
                        new ReplayChannelConfig("backup", ReplayConfigSource.UNKNOWN,
                                ModelChannelConfig.unknown("backup"))),
                List.of("渠道有效配置未知"));

        store.save(report, "key-source");

        assertThat(other.findByIdempotencyKey("key-source")).contains(report);
        assertThat(other.findByReplayRunId(new RunId("200"))).contains(report);
    }

    /**
     * 构造一份带条目差异与工具调用的报告，覆盖文本往返的字段。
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
                ReplayMode.FULL, RunStatus.COMPLETED, FinishCause.GOAL_REACHED, new Usage(7, 8), true, false,
                false, List.of(new ReplayReport.EntryDifference(2, "left", "right")),
                List.of(new ReplayReport.ToolReplay("c1", "lookup", "{\"id\":1}",
                        ReplayReport.ToolResultSource.RECORDED, null, ToolStatus.SUCCEEDED, true)),
                elapsedMillis, failureReason);
    }
}
