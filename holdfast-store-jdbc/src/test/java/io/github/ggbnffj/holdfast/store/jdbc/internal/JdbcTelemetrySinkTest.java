package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.TelemetryListener;
import io.github.ggbnffj.holdfast.internal.runtime.TelemetryDispatcher;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.TraceContext;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcTelemetrySink;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 遥测 sink 的验收测试：只落元数据、不落正文与密钥、失败隔离、按保留期清理且不碰条目。
 *
 * 测试接缝说明：
 * 使用真实的 MySQL 测试库（由 -Dholdfast.test.mysql.url 提供，未配置时跳过）。写入的敏感值只放在事件里，
 * 断言表结构与全部字符串列都不含它们。失败隔离用坏数据源加真实的遥测调度器验证：sink 抛错被调度器吞下，
 * 同一批的下一个监听器照常收到事件。
 *
 * @author liushuo
 * @date 2026/12/10
 */
@Timeout(120)
class JdbcTelemetrySinkTest {

    /** 连接属性前缀。 */
    private static final String PROPERTY_PREFIX = "holdfast.test.mysql";

    /** 表前缀。 */
    private static final String TABLE_PREFIX = "hfm";

    /** 默认用户名。 */
    private static final String DEFAULT_USER = "root";

    /** 事件里的密钥样式文本，必须不出现在表里。 */
    private static final String SECRET = "sk-live-9f8e7d6c5b4a";

    /** 事件里的凭据指纹，必须不出现在表里。 */
    private static final String FINGERPRINT = "e7d6c5b4";

    /** 事件里的正文样式文本，必须不出现在表里。 */
    private static final String BODY = "模型输出正文与工具参数全文";

    /** 清理触发所需的写入次数，与 sink 的清理周期一致。 */
    private static final int PURGE_EVERY = 1024;

    /** 秒级时间格式，写入历史行时使用。 */
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS",
            Locale.ROOT);

    private JdbcTestDatabase database;

    @BeforeEach
    void openDatabase() {
        database = JdbcTestDatabase.open(PROPERTY_PREFIX, TABLE_PREFIX, DEFAULT_USER);
        database.reset();
    }

    /**
     * 一条运行结束与一条模型尝试：只落元数据，表结构里没有正文、参数或密钥列。
     */
    @Test
    void shouldStoreOnlyMetadata() {
        JdbcTelemetrySink sink = new JdbcTelemetrySink(database.dataSource(), TABLE_PREFIX);
        TraceContext trace = new TraceContext("trace-1", "span-1");

        sink.onEvent(new TelemetryEvent.RunFinished(new RunId("9001"), RunStatus.COMPLETED,
                FinishCause.GOAL_REACHED, new Usage(11, 7), 250L, trace));
        sink.onEvent(new TelemetryEvent.ModelAttempt(new RunId("9001"), "openai", new Usage(3, 4), 120L, 300L, 40L,
                "SUCCESS", "", trace, 2));
        sink.onEvent(new TelemetryEvent.ToolCall(new RunId("9001"), "read_file", ToolStatus.SUCCEEDED, 12L, trace));
        sink.onEvent(new TelemetryEvent.CancelAccepted(new RunId("9001"), Instant.now(), SECRET));
        sink.onEvent(new TelemetryEvent.CredentialResolved("openai", FINGERPRINT));

        assertThat(sink.failedCount()).isZero();
        List<Row> rows = query("SELECT run_id, kind, trace_id, span_id, attempt_no, status, cause, channel,"
                + " tool_name, duration_ms, input_tokens, output_tokens FROM " + table() + " ORDER BY id");
        assertThat(rows).hasSize(5);

        Row finished = rows.get(0);
        assertThat(finished.string("run_id")).isEqualTo("9001");
        assertThat(finished.string("kind")).isEqualTo("RunFinished");
        assertThat(finished.string("trace_id")).isEqualTo("trace-1");
        assertThat(finished.string("span_id")).isEqualTo("span-1");
        assertThat(finished.number("attempt_no")).isZero();
        assertThat(finished.string("status")).isEqualTo("COMPLETED");
        assertThat(finished.string("cause")).isEqualTo("GOAL_REACHED");
        assertThat(finished.number("duration_ms")).isEqualTo(250L);
        assertThat(finished.number("input_tokens")).isEqualTo(11L);
        assertThat(finished.number("output_tokens")).isEqualTo(7L);

        Row attempt = rows.get(1);
        assertThat(attempt.string("kind")).isEqualTo("ModelAttempt");
        assertThat(attempt.number("attempt_no")).isEqualTo(2L);
        assertThat(attempt.string("channel")).isEqualTo("openai");
        assertThat(attempt.string("status")).isEqualTo("SUCCESS");
        assertThat(attempt.number("duration_ms")).isEqualTo(300L);

        Row tool = rows.get(2);
        assertThat(tool.string("kind")).isEqualTo("ToolCall");
        assertThat(tool.string("tool_name")).isEqualTo("read_file");
        assertThat(rows.get(3).string("kind")).isEqualTo("CancelAccepted");
        assertThat(rows.get(4).string("kind")).isEqualTo("CredentialResolved");

        for (Row row : rows) {
            for (String value : row.values()) {
                assertThat(value).as("sink 不得落正文、参数或密钥").doesNotContain(SECRET, FINGERPRINT, BODY);
            }
        }
    }

    /**
     * 表结构只包含元数据列，没有任何正文、参数或密钥字段。
     */
    @Test
    void shouldNotExposeBodyColumns() {
        new JdbcTelemetrySink(database.dataSource(), TABLE_PREFIX)
                .onEvent(new TelemetryEvent.RunStarted(new RunId("9001"), 1L));

        List<String> columns = columns();
        assertThat(columns).containsExactly("id", "run_id", "kind", "trace_id", "span_id", "attempt_no", "status",
                "cause", "channel", "tool_name", "duration_ms", "input_tokens", "output_tokens", "occurred_at");
    }

    /**
     * sink 写库失败只累加失败计数并抛给调度器；调度器隔离后，同一批的其他监听器照常收到事件。
     *
     * @throws Exception 等待投递时出错
     */
    @Test
    void shouldIsolateWriteFailuresFromTheMainFlow() throws Exception {
        JdbcTelemetrySink sink = new JdbcTelemetrySink(brokenDataSource(), TABLE_PREFIX);
        List<TelemetryEvent> seen = new CopyOnWriteArrayList<>();
        CountDownLatch delivered = new CountDownLatch(1);
        TelemetryListener recording = event -> {
            seen.add(event);
            delivered.countDown();
        };

        try (TelemetryDispatcher dispatcher = new TelemetryDispatcher(List.of(sink, recording), 16)) {
            dispatcher.emit(new TelemetryEvent.RunQueued(new RunId("9001"), new ConfigSnapshotHash("hash-1")));

            assertThat(delivered.await(5L, TimeUnit.SECONDS)).as("主流程不受 sink 失败影响").isTrue();
        }
        assertThat(sink.failedCount()).isEqualTo(1L);
        assertThat(seen).containsExactly(new TelemetryEvent.RunQueued(new RunId("9001"),
                new ConfigSnapshotHash("hash-1")));
    }

    /**
     * 保留清理只删除超过保留期的遥测行，条目行不受影响。
     */
    @Test
    void shouldPurgeOnlyExpiredTelemetryRows() {
        JdbcTelemetrySink sink = new JdbcTelemetrySink(database.dataSource(), TABLE_PREFIX, Duration.ofDays(1));
        String old = LocalDateTime.now().minusDays(2).format(TIMESTAMP);
        database.execute("INSERT INTO " + table() + " (kind, occurred_at) VALUES ('Legacy', '" + old + "')");
        database.execute("INSERT INTO " + TABLE_PREFIX + "_entry (session_id, run_id, seq, turn_no, schema_version,"
                + " type, payload, created_at) VALUES (9001, 9001, 1, 1, 1, 'run_started', '{}', '"
                + LocalDateTime.now().format(TIMESTAMP) + "')");

        for (int index = 0; index < PURGE_EVERY; index++) {
            sink.onEvent(new TelemetryEvent.RunStarted(new RunId("run-" + index), 1L));
        }

        assertThat(sink.failedCount()).isZero();
        assertThat(count("SELECT COUNT(*) FROM " + table() + " WHERE kind = 'Legacy'")).isZero();
        assertThat(count("SELECT COUNT(*) FROM " + table())).isEqualTo(PURGE_EVERY);
        assertThat(count("SELECT COUNT(*) FROM " + TABLE_PREFIX + "_entry")).isEqualTo(1L);
    }

    /**
     * 坏数据源：取连接总是失败，用来验证 sink 的失败路径。
     *
     * @return 数据源
     */
    private static DataSource brokenDataSource() {
        return (DataSource) Proxy.newProxyInstance(JdbcTelemetrySinkTest.class.getClassLoader(),
                new Class<?>[] {DataSource.class}, (proxy, method, arguments) -> {
                    if ("getConnection".equals(method.getName())) {
                        throw new SQLException("数据源不可用");
                    }
                    return null;
                });
    }

    /**
     * 表名。
     *
     * @return 表名
     */
    private static String table() {
        return TABLE_PREFIX + "_telemetry";
    }

    /**
     * 查询一组行。
     *
     * @param sql SQL 文本
     * @return 行
     */
    private List<Row> query(String sql) {
        try (Connection connection = database.dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet result = statement.executeQuery()) {
            List<Row> rows = new ArrayList<>();
            ResultSetMetaData metadata = result.getMetaData();
            while (result.next()) {
                Row row = new Row();
                for (int column = 1; column <= metadata.getColumnCount(); column++) {
                    row.put(metadata.getColumnLabel(column), result.getObject(column));
                }
                rows.add(row);
            }
            return rows;
        } catch (SQLException exception) {
            throw new IllegalStateException("查询遥测行失败：" + sql, exception);
        }
    }

    /**
     * 读表结构的列名。
     *
     * @return 列名
     */
    private List<String> columns() {
        try (Connection connection = database.dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement("SELECT * FROM " + table() + " WHERE 1=0");
                ResultSet result = statement.executeQuery()) {
            ResultSetMetaData metadata = result.getMetaData();
            List<String> columns = new ArrayList<>();
            for (int column = 1; column <= metadata.getColumnCount(); column++) {
                columns.add(metadata.getColumnLabel(column).toLowerCase(Locale.ROOT));
            }
            return columns;
        } catch (SQLException exception) {
            throw new IllegalStateException("读取遥测表结构失败", exception);
        }
    }

    /**
     * 计数查询。
     *
     * @param sql SQL 文本
     * @return 计数
     */
    private long count(String sql) {
        try (Connection connection = database.dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet result = statement.executeQuery()) {
            result.next();
            return result.getLong(1);
        } catch (SQLException exception) {
            throw new IllegalStateException("计数失败：" + sql, exception);
        }
    }

    /**
     * 一行查询结果。
     */
    private static final class Row {

        /** 列名到值。 */
        private final List<Object> values = new ArrayList<>();

        /** 列名到值，按列名读取。 */
        private final java.util.Map<String, Object> byName = new java.util.LinkedHashMap<>();

        /**
         * 放一列。
         *
         * @param name  列名
         * @param value 值
         */
        void put(String name, Object value) {
            byName.put(name, value);
            values.add(value);
        }

        /**
         * 读字符串列。
         *
         * @param name 列名
         * @return 字符串
         */
        String string(String name) {
            Object value = byName.get(name);
            return value == null ? null : value.toString();
        }

        /**
         * 读数字列。
         *
         * @param name 列名
         * @return 数字
         */
        long number(String name) {
            Object value = byName.get(name);
            return value == null ? 0L : ((Number) value).longValue();
        }

        /**
         * 全部列值。
         *
         * @return 字符串形式的值
         */
        List<String> values() {
            List<String> text = new ArrayList<>(values.size());
            for (Object value : values) {
                if (value != null) {
                    text.add(value.toString());
                }
            }
            return text;
        }
    }
}
