package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStores;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Assumptions;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;

/**
 * 数据库测试环境：从系统属性读连接信息，提供重置、拨租约、探针与建表脚本执行。
 *
 * 测试接缝说明：
 * 连接地址由 -Dholdfast.test.mysql.url 与 -Dholdfast.test.postgresql.url 提供，未配置时用例跳过。
 * 每个用例开始前清空条目、运行与会话三张表；模式由 JDBC 存储的自动升级创建。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class JdbcTestDatabase {

    /** 每次拨动的微秒换算。 */
    private static final long NANOS_PER_MICRO = 1_000L;

    /** 数据源。 */
    private final DataSource dataSource;

    /** 默认表前缀。 */
    private final String prefix;

    /** SQL 方言。 */
    private final SqlDialect dialect;

    /**
     * 用数据源、默认表前缀与方言构造。
     *
     * @param dataSource 数据源
     * @param prefix     默认表前缀
     * @param dialect    SQL 方言
     */
    private JdbcTestDatabase(DataSource dataSource, String prefix, SqlDialect dialect) {
        this.dataSource = dataSource;
        this.prefix = prefix;
        this.dialect = dialect;
    }

    /**
     * 从系统属性打开测试环境；没有配置地址时跳过当前用例。
     *
     * @param propertyPrefix 属性前缀，例如 holdfast.test.mysql
     * @param tablePrefix    默认表前缀
     * @param defaultUser    默认用户名
     * @return 测试环境
     */
    static JdbcTestDatabase open(String propertyPrefix, String tablePrefix, String defaultUser) {
        String url = System.getProperty(propertyPrefix + ".url", "");
        Assumptions.assumeTrue(!url.isBlank(), "未配置 " + propertyPrefix + ".url，跳过数据库用例");
        String user = System.getProperty(propertyPrefix + ".user", defaultUser);
        String password = System.getProperty(propertyPrefix + ".password", "");
        DataSource dataSource = new DriverManagerDataSource(url, user, password);
        return new JdbcTestDatabase(dataSource, tablePrefix, detectDialect(dataSource));
    }

    /**
     * 数据源。
     *
     * @return 数据源
     */
    DataSource dataSource() {
        return dataSource;
    }

    /**
     * 默认表前缀。
     *
     * @return 表前缀
     */
    String prefix() {
        return prefix;
    }

    /**
     * SQL 方言。
     *
     * @return 方言
     */
    SqlDialect dialect() {
        return dialect;
    }

    /**
     * 用默认前缀构造一个自动升级的存储。
     *
     * @return 执行存储
     */
    ExecutionStore store() {
        return store(prefix, true);
    }

    /**
     * 用指定前缀与升级开关构造一个存储。
     *
     * @param tablePrefix 表前缀
     * @param autoUpgrade 是否自动升级
     * @return 执行存储
     */
    ExecutionStore store(String tablePrefix, boolean autoUpgrade) {
        return JdbcStores.create(dataSource, new SimpleJsonCodec(), new JdbcStoreConfig(tablePrefix, autoUpgrade));
    }

    /**
     * 清空默认前缀下的条目、运行与会话，保留模式。
     */
    void reset() {
        store();
        execute("DELETE FROM " + prefix + "_entry");
        execute("DELETE FROM " + prefix + "_run_wait");
        execute("DELETE FROM " + prefix + "_run_signal");
        execute("DELETE FROM " + prefix + "_approval");
        execute("DELETE FROM " + prefix + "_reconciliation");
        execute("DELETE FROM " + prefix + "_run_attempt");
        execute("DELETE FROM " + prefix + "_run");
        execute("DELETE FROM " + prefix + "_task");
        execute("DELETE FROM " + prefix + "_quota_usage");
        execute("DELETE FROM " + prefix + "_quota_lease");
        execute("DELETE FROM " + prefix + "_telemetry");
        execute("DELETE FROM " + prefix + "_replay_report");
        execute("DELETE FROM " + prefix + "_blob");
        execute("DELETE FROM " + prefix + "_session");
        execute("DELETE FROM " + prefix + "_config_version");
    }

    /**
     * 删除指定前缀下的全部表。
     *
     * @param tablePrefix 表前缀
     */
    void drop(String tablePrefix) {
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_run_input");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_tool_call");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_run_wait");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_run_signal");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_approval");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_reconciliation");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_run_attempt");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_task");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_quota_usage");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_quota_lease");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_telemetry");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_replay_report");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_blob");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_entry");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_run");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_config_version");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_session");
        execute("DROP TABLE IF EXISTS " + tablePrefix + "_schema_version");
    }

    /**
     * 执行一条 SQL。
     *
     * @param sql SQL 文本
     */
    void execute(String sql) {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException exception) {
            throw new IllegalStateException("执行测试 SQL 失败：" + sql, exception);
        }
    }

    /**
     * 读指定前缀下的模式版本。
     *
     * @param tablePrefix 表前缀
     * @return 最高版本，没有记录时为 0
     */
    int schemaVersion(String tablePrefix) {
        String sql = "SELECT MAX(version) FROM " + tablePrefix + "_schema_version";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet result = statement.executeQuery()) {
            if (result.next()) {
                int version = result.getInt(1);
                return result.wasNull() ? 0 : version;
            }
            return 0;
        } catch (SQLException exception) {
            throw new IllegalStateException("读取模式版本失败", exception);
        }
    }

    /**
     * 探针：默认前缀下这个会话是否握着未过期的执行权。
     *
     * @param sessionId 会话标识
     * @return 有未过期的租约时为 true
     */
    boolean leaseHeld(SessionId sessionId) {
        String sql = "SELECT lease_until FROM " + prefix + "_session WHERE id = ?";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, Long.parseLong(sessionId.value()));
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return false;
                }
                LocalDateTime lease = result.getObject(1, LocalDateTime.class);
                return lease != null && lease.atZone(ZoneId.systemDefault()).toInstant().isAfter(Instant.now());
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("读取执行权探针失败", exception);
        }
    }

    /**
     * 把默认前缀下所有未过期的租约往前拨，模拟时间流逝。
     *
     * @param duration 要拨动的长度
     */
    void elapse(Duration duration) {
        String sql = "UPDATE " + prefix + "_session SET lease_until = "
                + dialect.subtractMicros("lease_until") + " WHERE lease_until IS NOT NULL";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, duration.toNanos() / NANOS_PER_MICRO);
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new IllegalStateException("拨动租约失败", exception);
        }
    }

    /**
     * 识别数据源的方言。
     *
     * @param dataSource 数据源
     * @return 方言
     */
    private static SqlDialect detectDialect(DataSource dataSource) {
        try (Connection connection = dataSource.getConnection()) {
            return SqlDialect.detect(connection.getMetaData().getDatabaseProductName());
        } catch (SQLException exception) {
            throw new IllegalStateException("连接测试数据库失败", exception);
        }
    }
}
