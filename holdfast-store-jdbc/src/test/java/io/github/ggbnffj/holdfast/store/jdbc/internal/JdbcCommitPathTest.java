package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStores;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 提交路径的规则测试：过闸是事务里的第一句，之后才是写入，最后只有一次提交。
 *
 * 测试接缝说明：
 * 用记录型数据源包住真实数据库，记录提交期间的 SQL 顺序与事务事件。地址未配置时跳过。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class JdbcCommitPathTest {

    private static final String PROPERTY_PREFIX = "holdfast.test.mysql";
    private static final String DEFAULT_USER = "root";
    private static final String PREFIX = "hfm";
    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String INPUT = "你好";
    private static final ConfigSnapshotHash CONFIG = new ConfigSnapshotHash("abc123");
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final long FIRST_SEQ = 1L;
    private static final int NO_TURN = 0;

    private JdbcTestDatabase database;

    @BeforeEach
    void openDatabase() {
        database = JdbcTestDatabase.open(PROPERTY_PREFIX, PREFIX, DEFAULT_USER);
        database.reset();
    }

    @Test
    void shouldFenceBeforeWritingInTheSameTransaction() {
        ExecutionStore store = database.store();
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, Instant.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, CONFIG, INPUT, Instant.now());
        RunRecord run = store.admitRun(session.sessionId(), draft, 8).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), run.runId(), token, LEASE)).isTrue();

        RecordingDataSource recording = new RecordingDataSource(database.dataSource());
        ExecutionStore recordingStore = JdbcStores.create(recording.dataSource(), new SimpleJsonCodec(),
                new JdbcStoreConfig(PREFIX, false));
        recording.clear();
        Entry entry = new Entry(session.sessionId(), run.runId(), FIRST_SEQ, NO_TURN,
                new EntryPayload.SessionCreated(AGENT_KEY));

        boolean committed = recordingStore.commit(session.sessionId(), run.runId(), token, LEASE,
                List.of(new ExecutionStore.AppendEntry(entry)));

        assertThat(committed).isTrue();
        assertThat(recording.statements()).isNotEmpty();
        assertThat(recording.statements().get(0)).contains("_session SET lease_until").contains("owner_token");
        assertThat(recording.autoCommits()).as("先关闭自动提交，结束后恢复").containsExactly(false, true);
        assertThat(recording.commits()).isEqualTo(1);
        assertThat(recording.rollbacks()).isZero();
    }
}
