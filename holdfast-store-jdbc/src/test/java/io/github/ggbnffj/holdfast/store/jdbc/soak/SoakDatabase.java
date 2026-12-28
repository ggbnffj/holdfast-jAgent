package io.github.ggbnffj.holdfast.store.jdbc.soak;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 长稳夹具的数据库辅助：清理隔离前缀、创建业务表，以及供对账使用的只读查询。
 *
 * 职责说明：
 * 只操作传入前缀下的表，前缀由本次运行独占。清理与建表用直连数据源，不经过实例的故障代理。
 *
 * 约束说明：
 * 不触碰其他前缀或其他库；查询结果只含计数与元数据，不导出条目正文。
 *
 * @author liushuo
 * @date 2026/12/27
 */
final class SoakDatabase {

    /** 直连查询遇到瞬时连接故障时的最大尝试次数。 */
    private static final int MAX_ATTEMPTS = 4;

    /** 直连查询重试间隔毫秒数。 */
    private static final long RETRY_PAUSE_MILLIS = 300L;

    /** holdfast 表后缀，按无外键依赖的顺序排列。 */
    private static final List<String> TABLE_SUFFIXES = List.of(
            SoakScenario.WRITE_ATTEMPT_SUFFIX, SoakScenario.NOTE_SUFFIX,
            "_run_input", "_tool_call", "_run_wait", "_run_signal", "_approval", "_reconciliation",
            "_run_attempt", "_task", "_quota_usage", "_quota_lease", "_telemetry", "_replay_report", "_blob",
            "_entry", "_run", "_config_version", "_session", "_schema_version");

    /**
     * 工具类，不允许实例化。
     */
    private SoakDatabase() {
    }

    /**
     * 删除指定前缀下的全部 holdfast 表与业务表。
     *
     * @param dataSource 直连数据源
     * @param prefix     表前缀
     */
    static void dropPrefix(DataSource dataSource, String prefix) {
        for (String suffix : TABLE_SUFFIXES) {
            execute(dataSource, "DROP TABLE IF EXISTS " + prefix + suffix);
        }
    }

    /**
     * 创建业务备注表与写调用尝试表。
     *
     * @param dataSource 直连数据源
     * @param prefix     表前缀
     */
    static void createBusinessTables(DataSource dataSource, String prefix) {
        execute(dataSource, "CREATE TABLE IF NOT EXISTS " + prefix + SoakScenario.NOTE_SUFFIX + " ("
                + "note_key VARCHAR(200) NOT NULL, run_id BIGINT NOT NULL, call_id VARCHAR(128) NOT NULL,"
                + " content VARCHAR(255) NOT NULL, created_at DATETIME(6) NOT NULL,"
                + " PRIMARY KEY (note_key), KEY " + prefix + "_note_run_idx (run_id)"
                + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
        execute(dataSource, "CREATE TABLE IF NOT EXISTS " + prefix + SoakScenario.WRITE_ATTEMPT_SUFFIX + " ("
                + "id BIGINT NOT NULL AUTO_INCREMENT, run_id BIGINT NOT NULL, call_id VARCHAR(128) NOT NULL,"
                + " note_key VARCHAR(200) NOT NULL, duplicated BOOLEAN NOT NULL DEFAULT FALSE,"
                + " created_at DATETIME(6) NOT NULL, PRIMARY KEY (id),"
                + " KEY " + prefix + "_write_attempt_run_idx (run_id),"
                + " KEY " + prefix + "_write_attempt_key_idx (note_key)"
                + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
    }

    /**
     * 执行一条不返回结果的 SQL。
     *
     * @param dataSource 数据源
     * @param sql        SQL 文本
     */
    static void execute(DataSource dataSource, String sql) {
        SQLException last = null;
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            try (Connection connection = dataSource.getConnection();
                    Statement statement = connection.createStatement()) {
                statement.execute(sql);
                return;
            } catch (SQLException exception) {
                last = exception;
                retryPause(attempt);
            }
        }
        throw new IllegalStateException("执行 SQL 失败：" + sql, last);
    }

    /**
     * 查询单个长整数结果。
     *
     * @param dataSource 数据源
     * @param sql        SQL 文本
     * @param params     参数
     * @return 第一行第一列的长整数，没有结果时为零
     */
    static long queryLong(DataSource dataSource, String sql, Object... params) {
        SQLException last = null;
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            try (Connection connection = dataSource.getConnection();
                    PreparedStatement statement = connection.prepareStatement(sql)) {
                bind(statement, params);
                try (ResultSet result = statement.executeQuery()) {
                    if (!result.next()) {
                        return 0L;
                    }
                    long value = result.getLong(1);
                    return result.wasNull() ? 0L : value;
                }
            } catch (SQLException exception) {
                last = exception;
                retryPause(attempt);
            }
        }
        throw new IllegalStateException("查询失败：" + sql, last);
    }

    /**
     * 查询多行结果，列名按结果集标签原样放入映射。
     *
     * @param dataSource 数据源
     * @param sql        SQL 文本
     * @param params     参数
     * @return 行列表
     */
    static List<Map<String, Object>> queryRows(DataSource dataSource, String sql, Object... params) {
        SQLException last = null;
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            try (Connection connection = dataSource.getConnection();
                    PreparedStatement statement = connection.prepareStatement(sql)) {
                bind(statement, params);
                try (ResultSet result = statement.executeQuery()) {
                    ResultSetMetaData meta = result.getMetaData();
                    int columns = meta.getColumnCount();
                    List<Map<String, Object>> rows = new ArrayList<>();
                    while (result.next()) {
                        Map<String, Object> row = new LinkedHashMap<>();
                        for (int index = 1; index <= columns; index++) {
                            row.put(meta.getColumnLabel(index), result.getObject(index));
                        }
                        rows.add(row);
                    }
                    return rows;
                }
            } catch (SQLException exception) {
                last = exception;
                retryPause(attempt);
            }
        }
        throw new IllegalStateException("查询失败：" + sql, last);
    }

    /**
     * 重试前的短暂停顿。
     *
     * @param attempt 已尝试次数，从零开始
     */
    private static void retryPause(int attempt) {
        if (attempt + 1 >= MAX_ATTEMPTS) {
            return;
        }
        try {
            Thread.sleep(RETRY_PAUSE_MILLIS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 把参数绑定到语句上。
     *
     * @param statement 语句
     * @param params    参数
     * @throws SQLException 绑定失败
     */
    private static void bind(PreparedStatement statement, Object... params) throws SQLException {
        for (int index = 0; index < params.length; index++) {
            Object value = params[index];
            if (value instanceof Instant instant) {
                value = LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
            }
            statement.setObject(index + 1, value);
        }
    }
}
