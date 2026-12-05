package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 事务独立性的规则测试：调用方线程上有未提交事务时，存储自己的写入照样提交。
 *
 * 测试接缝说明：
 * 在调用方连接上开一个未提交的插入，再让存储创建会话；用第三条连接观察，会话可见而调用方的插入不可见。
 * 调用方回滚之后，它的插入仍然不可见。用 MySQL 验证，地址未配置时跳过。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class TransactionIndependenceTest {

    private static final String PROPERTY_PREFIX = "holdfast.test.mysql";
    private static final String DEFAULT_USER = "root";
    private static final String PREFIX = "hft";
    private static final String PROBE_TABLE = PREFIX + "_tx_probe";
    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String INPUT = "你好";
    private static final ConfigSnapshotHash CONFIG = new ConfigSnapshotHash("abc123");
    private static final int PROBE_ID = 1;

    private JdbcTestDatabase database;

    @BeforeEach
    void openDatabase() {
        database = JdbcTestDatabase.open(PROPERTY_PREFIX, PREFIX, DEFAULT_USER);
        database.reset();
        database.execute("DROP TABLE IF EXISTS " + PROBE_TABLE);
        database.execute("CREATE TABLE " + PROBE_TABLE + " (id INT PRIMARY KEY)");
    }

    @AfterEach
    void dropProbe() {
        if (database != null) {
            database.execute("DROP TABLE IF EXISTS " + PROBE_TABLE);
        }
    }

    @Test
    void shouldCommitItsOwnWritesWhileTheCallerTransactionIsOpen() throws SQLException {
        ExecutionStore store = database.store();
        try (Connection caller = database.dataSource().getConnection()) {
            caller.setAutoCommit(false);
            try (Statement statement = caller.createStatement()) {
                statement.executeUpdate("INSERT INTO " + PROBE_TABLE + " (id) VALUES (" + PROBE_ID + ")");
            }

            SessionRecord session = store.createSession(AGENT_KEY, CALLER, Instant.now());

            assertThat(rowCount("SELECT COUNT(*) FROM " + PREFIX + "_session WHERE id = "
                    + session.sessionId().value())).as("内核的写入已经独立提交").isEqualTo(1);
            assertThat(rowCount("SELECT COUNT(*) FROM " + PROBE_TABLE)).as("调用方未提交的插入不可见").isZero();

            caller.rollback();
        }

        assertThat(rowCount("SELECT COUNT(*) FROM " + PROBE_TABLE)).as("回滚之后调用方的插入仍不可见").isZero();
    }

    @Test
    void shouldCommitAnAdmissionBeforeReturningWhileTheCallerTransactionIsOpen() throws SQLException {
        ExecutionStore store = database.store();
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, Instant.now());
        try (Connection caller = database.dataSource().getConnection()) {
            caller.setAutoCommit(false);
            try (Statement statement = caller.createStatement()) {
                statement.executeUpdate("INSERT INTO " + PROBE_TABLE + " (id) VALUES (" + PROBE_ID + ")");
            }

            RunRecord run = store.admitRun(session.sessionId(),
                    new ExecutionStore.RunDraft(CALLER, null, CONFIG, INPUT, Instant.now()), 8).run();

            assertThat(rowCount("SELECT COUNT(*) FROM " + PREFIX + "_run WHERE id = " + run.runId().value()))
                    .as("受理在返回之前已经提交").isEqualTo(1);
            assertThat(rowCount("SELECT COUNT(*) FROM " + PROBE_TABLE)).as("调用方未提交的插入不可见").isZero();

            caller.rollback();
        }
    }

    /**
     * 用一条新连接数行数。
     *
     * @param sql 计数查询
     * @return 行数
     * @throws SQLException 查询失败
     */
    private int rowCount(String sql) throws SQLException {
        try (Connection connection = database.dataSource().getConnection();
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery(sql)) {
            assertThat(result.next()).isTrue();
            return result.getInt(1);
        }
    }
}
