package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 条目结构版本检查的 JDBC 测试：版本高于适配器支持的条目应当被判定为不可迁移。
 *
 * 测试接缝说明：
 * 用 MySQL 建一张独立前缀的表，写入正常条目后直接用 SQL 把结构版本改高，验证检查会拒绝。
 * 地址未配置时整类跳过。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class EntrySchemaCompatibilityTest {

    private static final String PROPERTY_PREFIX = "holdfast.test.mysql";
    private static final String DEFAULT_USER = "root";
    private static final String TABLE_PREFIX = "hfc";
    private static final Duration LEASE = Duration.ofSeconds(30L);
    private static final int QUEUE_LIMIT = 8;
    private static final long FIRST_SEQ = 1L;
    private static final int OUTSIDE_TURNS = 0;
    private static final int NEWER_SCHEMA = 99;

    private JdbcTestDatabase database;

    @BeforeEach
    void openDatabase() {
        database = JdbcTestDatabase.open(PROPERTY_PREFIX, TABLE_PREFIX, DEFAULT_USER);
        database.drop(TABLE_PREFIX);
    }

    @AfterEach
    void cleanUp() {
        if (database != null) {
            database.drop(TABLE_PREFIX);
        }
    }

    @Test
    void shouldRejectEntriesWrittenWithANewerSchemaVersion() {
        ExecutionStore store = database.store(TABLE_PREFIX, true);
        SessionRecord session = store.createSession("assistant", "alice", Instant.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft("alice", null,
                new ConfigSnapshotHash("abc123"), "你好", Instant.now());
        RunRecord run = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), run.runId(), token, LEASE)).isTrue();
        Entry entry = new Entry(session.sessionId(), run.runId(), FIRST_SEQ, OUTSIDE_TURNS,
                new EntryPayload.SessionCreated("assistant"));
        assertThat(store.commit(session.sessionId(), run.runId(), token, LEASE,
                List.of(new ExecutionStore.AppendEntry(entry)))).isTrue();
        assertThat(store.entriesCompatible(session.sessionId())).isTrue();

        database.execute("UPDATE " + TABLE_PREFIX + "_entry SET schema_version = " + NEWER_SCHEMA);

        assertThat(store.entriesCompatible(session.sessionId())).isFalse();
    }
}
