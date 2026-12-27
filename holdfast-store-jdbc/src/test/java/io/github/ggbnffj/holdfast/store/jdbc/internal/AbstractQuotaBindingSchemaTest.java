package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.QuotaBindingState;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcQuotaStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * V10 到 V12 配额恢复升级脚本的证据：空库建列与索引、脚本重跑幂等、中断后续迁，以及升级后绑定态的读写。
 *
 * 测试接缝说明：
 * 子类只提供连接属性前缀、默认用户与脚本目录，MySQL 与 PostgreSQL 跑同一套断言。中断靠在同一连接上只执行
 * 脚本的一部分来模拟：跳过所有改配额租约表与写版本表的语句，所以运行行已经带上新列而版本仍停在 9，
 * 再由存储的自动升级补完。升级前的存量用二期形态的租约行代表：它没有到期时刻，不按时间猜测归属。
 *
 * @author liushuo
 * @date 2026/12/27
 */
abstract class AbstractQuotaBindingSchemaTest {

    /** 当前脚本目录。 */
    private static final String RESOURCE_ROOT = "holdfast/store/";

    /** 测试用表前缀。 */
    private static final String PREFIX = "hfqb";

    /** 升级到二期末尾的脚本，按顺序执行后库停在版本 9。 */
    private static final List<String> SCRIPTS_BEFORE_V10 = List.of("V1__init.sql", "V2__progress.sql",
            "V3__phase2_schema.sql", "V4__run_signal.sql", "V5__approval_policy.sql", "V6__reconciliation.sql",
            "V7__run_attempt_output.sql", "V8__quota_lease_and_telemetry.sql", "V9__replay_report.sql");

    /** 本票的升级脚本。 */
    private static final String V10 = "V10__quota_binding.sql";

    /** 待补绑扫描索引的升级脚本。 */
    private static final String V11 = "V11__quota_binding_recovery.sql";

    /** 终态补结扫描索引的升级脚本。 */
    private static final String V12 = "V12__quota_settlement_recovery.sql";

    /** 中断模拟里必须跳过的两张表：改租约表的语句与写版本表的语句。 */
    private static final List<String> SKIPPED_WHEN_INTERRUPTED = List.of("_quota_lease", "_schema_version");

    /** 模拟 V11 在写版本记录之前中断时跳过的语句特征。 */
    private static final List<String> SKIPPED_BEFORE_VERSION = List.of("_schema_version");

    /** 运行表。 */
    private static final String RUN_TABLE = PREFIX + "_run";

    /** 配额租约表。 */
    private static final String LEASE_TABLE = PREFIX + "_quota_lease";

    /** 运行行上临时预占凭据的唯一索引。 */
    private static final String RUN_RESERVATION_INDEX = PREFIX + "_run_quota_res_idx";

    /** 运行行上按等待绑定态扫描的索引。 */
    private static final String RUN_BIND_INDEX = PREFIX + "_run_quota_bind_idx";

    /** 配额租约表上的过期扫描索引。 */
    private static final String LEASE_EXPIRY_INDEX = PREFIX + "_quota_lease_expiry_idx";

    /** 配额租约表上的待补结扫描索引。 */
    private static final String LEASE_SETTLE_INDEX = PREFIX + "_quota_lease_settle_idx";

    /** 二期存量租据的周期起点。 */
    private static final Instant LEGACY_PERIOD = Instant.parse("2026-12-01T00:00:00Z");

    /** 远未到达的时刻，用来证明没有到期时刻的凭据不会被当成过期。 */
    private static final Instant FAR_FUTURE = Instant.parse("2100-01-01T00:00:00Z");

    /** 测试用配置快照哈希。 */
    private static final ConfigSnapshotHash CONFIG = new ConfigSnapshotHash("abc123");

    /** 测试用受理时刻，精确到微秒，避免数据库按微秒存时间后与纳秒精度不等。 */
    private static final Instant NOW = Instant.parse("2026-12-01T00:00:00Z");

    /** 获取执行权用的租约时长。 */
    private static final Duration LEASE = Duration.ofSeconds(30);

    /** 测试数据库。 */
    private JdbcTestDatabase database;

    /**
     * 连接属性前缀，例如 holdfast.test.mysql。
     *
     * @return 属性前缀
     */
    protected abstract String propertyPrefix();

    /**
     * 未配置用户名时使用的默认用户。
     *
     * @return 默认用户
     */
    protected abstract String defaultUser();

    /**
     * 脚本目录名，mysql 或 postgresql。
     *
     * @return 目录名
     */
    protected abstract String dialectFolder();

    /**
     * 打开测试库并清掉本用例前缀下的旧表。
     */
    @BeforeEach
    void openDatabase() {
        database = JdbcTestDatabase.open(propertyPrefix(), PREFIX, defaultUser());
        database.drop(PREFIX);
    }

    /**
     * 结束后删掉本用例前缀下的全部表。
     */
    @AfterEach
    void dropTables() {
        if (database != null) {
            database.drop(PREFIX);
        }
    }

    @Test
    void shouldCreateTheQuotaBindingColumnsAndIndexesOnAnEmptyDatabase() throws SQLException {
        assertThat(database.store(PREFIX, true).supportsQuotaBinding()).isTrue();

        assertThat(database.schemaVersion(PREFIX)).isEqualTo(12);
        assertQuotaBindingSchema();
    }

    @Test
    void shouldResetTheNewColumnsTogetherWithTheirTables() throws SQLException {
        database.store(PREFIX, true);
        database.execute("INSERT INTO " + LEASE_TABLE + " (reservation_id, scope_ref, caller_ref, period_start,"
                + " reserved_tokens, created_at, is_temporary, expires_at)"
                + " VALUES ('temp-reset', 'tenant-a', 'alice', '2026-12-01 00:00:00', 256, '2026-12-01 00:00:00',"
                + " TRUE, '2026-12-01 00:02:00')");

        database.reset();

        assertThat(count(LEASE_TABLE)).isZero();
        assertThat(count(RUN_TABLE)).isZero();
        assertThat(columns(LEASE_TABLE)).as("reset 只清数据，不动模式").contains("is_temporary", "expires_at");
        assertThat(database.schemaVersion(PREFIX)).isEqualTo(12);
    }

    @Test
    void shouldReapplyTheQuotaBindingScriptWithoutChangingAnything() throws SQLException {
        database.store(PREFIX, true);
        Set<String> runColumns = columns(RUN_TABLE);
        Set<String> leaseColumns = columns(LEASE_TABLE);
        Map<String, List<String>> runIndexes = indexColumns(RUN_TABLE);
        Map<String, List<String>> leaseIndexes = indexColumns(LEASE_TABLE);

        assertThat(applyScript(V10)).as("第一遍重跑").isPositive();
        assertThat(applyScript(V10)).as("第二遍重跑").isPositive();

        assertThat(database.schemaVersion(PREFIX)).isEqualTo(12);
        assertThat(versionRows(10)).as("版本记录不重复").isEqualTo(1);
        assertThat(columns(RUN_TABLE)).isEqualTo(runColumns);
        assertThat(columns(LEASE_TABLE)).isEqualTo(leaseColumns);
        assertThat(indexColumns(RUN_TABLE)).isEqualTo(runIndexes);
        assertThat(indexColumns(LEASE_TABLE)).isEqualTo(leaseIndexes);
        assertThat(database.store(PREFIX, false)).as("重跑后仍按当前版本打开").isNotNull();
        assertQuotaBindingSchema();
    }

    @Test
    void shouldResumeTheQuotaBindingUpgradeAfterAnInterruption() throws SQLException {
        for (String script : SCRIPTS_BEFORE_V10) {
            applyScript(script);
        }
        assertThat(database.schemaVersion(PREFIX)).isEqualTo(9);
        assertThat(columns(LEASE_TABLE)).doesNotContain("is_temporary", "expires_at");
        database.execute("INSERT INTO " + LEASE_TABLE + " (reservation_id, scope_ref, caller_ref, period_start,"
                + " reserved_tokens, created_at) VALUES ('legacy-2003', 'tenant-a', 'alice', '2026-12-01 00:00:00',"
                + " 256, '2026-12-01 00:02:01')");

        int applied = applyScriptSkipping(V10, SKIPPED_WHEN_INTERRUPTED);

        assertThat(applied).as("中断前已经执行了一部分语句").isPositive();
        assertThat(database.schemaVersion(PREFIX)).as("中断后版本仍停在 9").isEqualTo(9);
        assertThat(columns(RUN_TABLE)).contains("quota_reservation_id", "quota_bind_state");
        assertThat(columns(LEASE_TABLE)).doesNotContain("is_temporary", "expires_at");

        assertThat(database.store(PREFIX, true)).isNotNull();

        assertThat(database.schemaVersion(PREFIX)).isEqualTo(12);
        assertQuotaBindingSchema();
        applyScript(V10);
        assertThat(database.schemaVersion(PREFIX)).as("续迁后再重跑一遍也不报错").isEqualTo(12);

        QuotaStore quota = new JdbcQuotaStore(database.dataSource(), PREFIX);
        assertThat(quota.supportsTemporaryExpiry()).isTrue();
        assertThat(quota.expiredTemporaryReservations(FAR_FUTURE, 10)).as("没有到期时刻的存量凭据不按时间猜测归属")
                .isEmpty();
        assertThat(quota.releaseExpiredTemporary("legacy-2003", FAR_FUTURE)).isFalse();
        quota.settle("legacy-2003", "tenant-a", LEGACY_PERIOD, 30L);
        assertThat(count(LEASE_TABLE)).as("存量凭据仍按二期契约结算").isZero();
    }

    @Test
    void shouldResumeTheRecoveryIndexUpgradeAfterAnInterruption() throws SQLException {
        for (String script : SCRIPTS_BEFORE_V10) {
            applyScript(script);
        }
        applyScript(V10);
        assertThat(database.schemaVersion(PREFIX)).isEqualTo(10);
        assertThat(indexColumns(RUN_TABLE)).doesNotContainKey(RUN_BIND_INDEX);

        int applied = applyScriptSkipping(V11, SKIPPED_BEFORE_VERSION);

        assertThat(applied).as("索引块已经执行").isPositive();
        assertThat(database.schemaVersion(PREFIX)).as("中断后版本仍停在 10").isEqualTo(10);
        assertThat(indexColumns(RUN_TABLE)).containsKey(RUN_BIND_INDEX);

        assertThat(database.store(PREFIX, true)).isNotNull();

        assertThat(database.schemaVersion(PREFIX)).isEqualTo(12);
        assertQuotaBindingSchema();
        assertThat(applyScript(V11)).isPositive();
        assertThat(database.schemaVersion(PREFIX)).as("续迁后再重跑一遍也不报错").isEqualTo(12);
        assertThat(versionRows(11)).as("版本记录不重复").isEqualTo(1);
    }

    @Test
    void shouldResumeTheSettlementIndexUpgradeAfterAnInterruption() throws SQLException {
        for (String script : SCRIPTS_BEFORE_V10) {
            applyScript(script);
        }
        applyScript(V10);
        applyScript(V11);
        assertThat(database.schemaVersion(PREFIX)).isEqualTo(11);
        assertThat(indexColumns(LEASE_TABLE)).doesNotContainKey(LEASE_SETTLE_INDEX);

        int applied = applyScriptSkipping(V12, SKIPPED_BEFORE_VERSION);

        assertThat(applied).as("索引块已经执行").isPositive();
        assertThat(database.schemaVersion(PREFIX)).as("中断后版本仍停在 11").isEqualTo(11);
        assertThat(indexColumns(LEASE_TABLE)).containsKey(LEASE_SETTLE_INDEX);

        assertThat(database.store(PREFIX, true)).isNotNull();

        assertThat(database.schemaVersion(PREFIX)).isEqualTo(12);
        assertQuotaBindingSchema();
        assertThat(applyScript(V12)).isPositive();
        assertThat(database.schemaVersion(PREFIX)).as("续迁后再重跑一遍也不报错").isEqualTo(12);
        assertThat(versionRows(12)).as("版本记录不重复").isEqualTo(1);
    }

    @Test
    void shouldKeepTheBindingStateOnTheRunRowAcrossSchedulingAndConfirmation() {
        ExecutionStore store = database.store(PREFIX, true);
        SessionRecord session = store.createSession("assistant", "alice", NOW);
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft("alice", null, CONFIG, "你好", NOW, null,
                null, 0L, "quota-res-1");
        Instant now = NOW;

        AdmissionResult admitted = store.admitRun(session.sessionId(), draft, 8);

        RunRecord pending = admitted.run();
        assertThat(pending.quotaBinding()).isEqualTo(QuotaBindingState.PENDING);
        assertThat(pending.quotaReservationId()).isEqualTo("quota-res-1");
        assertThat(store.runByQuotaReservation("quota-res-1")).contains(pending);
        assertThat(store.queuedRuns(10)).as("等待绑定的运行不参与巡检").isEmpty();
        assertThat(store.nextQueuedRun(session.sessionId())).as("等待绑定的运行不参与接力调度").isEmpty();
        assertThat(store.acquire(session.sessionId(), pending.runId(), HolderToken.issue(), LEASE))
                .as("等待绑定的运行拿不到执行权").isFalse();
        assertThatThrownBy(() -> store.admitRun(session.sessionId(), new ExecutionStore.RunDraft("alice", null, CONFIG,
                "再来一次", now, null, null, 0L, "quota-res-1"), 8))
                .as("同一张凭据不能关联到两条运行").isInstanceOf(StorageException.class);

        assertThat(store.markQuotaBound(pending.runId())).isTrue();
        assertThat(store.markQuotaBound(pending.runId())).as("重复确认幂等").isTrue();

        RunRecord bound = store.run(pending.runId()).orElseThrow();
        assertThat(bound.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(bound.quotaReservationId()).isEqualTo("quota-res-1");
        assertThat(store.runByQuotaReservation("quota-res-1")).contains(bound);
        assertThat(store.queuedRuns(10)).hasSize(1);
        assertThat(store.nextQueuedRun(session.sessionId())).isPresent();
        assertThat(store.acquire(session.sessionId(), pending.runId(), HolderToken.issue(), LEASE)).isTrue();
        assertThat(store.clearQuotaBinding(pending.runId())).as("已绑定的运行不能被改成无配额").isFalse();
        assertThat(store.run(pending.runId()).orElseThrow().quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(store.markQuotaBound(new RunId("999999999"))).isFalse();
    }

    @Test
    void shouldClearTheBindingStateOnlyWhenAWaitingRunIsExplicitlyLetThrough() {
        ExecutionStore store = database.store(PREFIX, true);
        SessionRecord session = store.createSession("assistant", "alice", NOW);
        RunRecord waiting = store.admitRun(session.sessionId(), new ExecutionStore.RunDraft("alice", null, CONFIG,
                "你好", NOW, null, null, 0L, "quota-res-clear"), 8).run();
        RunRecord plain = store.admitRun(store.createSession("assistant", "bob", NOW).sessionId(),
                new ExecutionStore.RunDraft("bob", null, CONFIG, "你好", NOW), 8).run();

        assertThat(store.clearQuotaBinding(waiting.runId())).isTrue();

        RunRecord cleared = store.run(waiting.runId()).orElseThrow();
        assertThat(cleared.quotaBinding()).isEqualTo(QuotaBindingState.NONE);
        assertThat(cleared.quotaReservationId()).isNull();
        assertThat(store.runByQuotaReservation("quota-res-clear")).isEmpty();
        assertThat(store.clearQuotaBinding(waiting.runId())).as("已经是无配额可执行时幂等").isTrue();
        assertThat(store.queuedRuns(10)).extracting(RunRecord::runId)
                .containsExactlyInAnyOrder(waiting.runId(), plain.runId());
        assertThat(plain.quotaBinding()).as("不带凭据的运行是无配额可执行").isEqualTo(QuotaBindingState.NONE);
        assertThat(store.markQuotaBound(plain.runId())).as("无配额的运行不能被确认为已绑定").isFalse();
        assertThat(store.clearQuotaBinding(new RunId("999999999"))).isFalse();
    }

    /**
     * 断言 V10 到 V12 的列与索引都在：运行行的凭据列与绑定态列、凭据唯一索引，租约表的临时标记与到期列、
     * 过期扫描索引与待补结扫描索引。
     *
     * @throws SQLException 读取元数据失败
     */
    private void assertQuotaBindingSchema() throws SQLException {
        assertThat(columns(RUN_TABLE)).contains("quota_reservation_id", "quota_bind_state");
        assertThat(columns(LEASE_TABLE)).contains("is_temporary", "expires_at");
        assertThat(indexColumns(RUN_TABLE)).containsEntry(RUN_RESERVATION_INDEX, List.of("quota_reservation_id"));
        assertThat(indexColumns(RUN_TABLE)).containsEntry(RUN_BIND_INDEX,
                List.of("quota_bind_state", "created_at", "id"));
        assertThat(uniqueIndexes(RUN_TABLE)).as("凭据在运行行上唯一").contains(RUN_RESERVATION_INDEX);
        assertThat(indexColumns(LEASE_TABLE)).containsEntry(LEASE_EXPIRY_INDEX, List.of("is_temporary", "expires_at"));
        assertThat(indexColumns(LEASE_TABLE)).containsEntry(LEASE_SETTLE_INDEX,
                List.of("is_temporary", "created_at", "reservation_id"));
    }

    /**
     * 在同一个连接上逐条执行一个完整的模式脚本。
     *
     * @param file 脚本文件名
     * @return 执行的语句数
     */
    private int applyScript(String file) {
        return applyScriptSkipping(file, List.of());
    }

    /**
     * 在同一个连接上逐条执行一个模式脚本，跳过正文里含有任一标记的语句，用来模拟脚本执行到一半时中断。
     *
     * @param file      脚本文件名
     * @param skipped   命中任一标记就不执行的语句特征
     * @return 执行的语句数
     */
    private int applyScriptSkipping(String file, List<String> skipped) {
        List<String> statements = statementsOf(file);
        int applied = 0;
        String current = null;
        try (Connection connection = database.dataSource().getConnection();
                Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                if (skipped.stream().anyMatch(sql::contains)) {
                    continue;
                }
                current = sql;
                statement.execute(sql);
                applied++;
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("执行模式脚本失败：" + file + "，语句：" + current, exception);
        }
        return applied;
    }

    /**
     * 读出脚本并切成可执行的语句：替换表前缀、去掉整行注释、按分号拆分。
     *
     * @param file 脚本文件名
     * @return 语句列表
     */
    private List<String> statementsOf(String file) {
        String resource = RESOURCE_ROOT + dialectFolder() + "/" + file;
        String content;
        try (InputStream stream = getClass().getClassLoader().getResourceAsStream(resource)) {
            assertThat(stream).as("类路径上找不到脚本 " + resource).isNotNull();
            content = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new IllegalStateException("读取脚本失败：" + resource, exception);
        }
        String code = content.replace("${prefix}", PREFIX);
        StringBuilder withoutComments = new StringBuilder(code.length());
        for (String line : code.split("\n", -1)) {
            if (!line.stripLeading().startsWith("--")) {
                withoutComments.append(line).append('\n');
            }
        }
        List<String> statements = new ArrayList<>(32);
        for (String part : withoutComments.toString().split(";")) {
            if (!part.isBlank()) {
                statements.add(part.strip());
            }
        }
        return statements;
    }

    /**
     * 读一张表的全部列名，小写。
     *
     * @param table 表名
     * @return 列名集合
     * @throws SQLException 读取元数据失败
     */
    private Set<String> columns(String table) throws SQLException {
        Set<String> names = new LinkedHashSet<>();
        try (Connection connection = database.dataSource().getConnection()) {
            DatabaseMetaData metadata = connection.getMetaData();
            try (ResultSet result = metadata.getColumns(connection.getCatalog(), null, null, null)) {
                while (result.next()) {
                    if (table.equalsIgnoreCase(result.getString("TABLE_NAME"))) {
                        names.add(result.getString("COLUMN_NAME").toLowerCase());
                    }
                }
            }
        }
        return names;
    }

    /**
     * 读一张表上每个索引覆盖的列，按索引名分组、按列序排列。
     *
     * @param table 表名
     * @return 索引名到列名的映射
     * @throws SQLException 读取元数据失败
     */
    private Map<String, List<String>> indexColumns(String table) throws SQLException {
        Map<String, Map<Integer, String>> ordered = new LinkedHashMap<>();
        try (Connection connection = database.dataSource().getConnection()) {
            DatabaseMetaData metadata = connection.getMetaData();
            try (ResultSet result = metadata.getIndexInfo(connection.getCatalog(), null, table, false, false)) {
                while (result.next()) {
                    String index = result.getString("INDEX_NAME");
                    String column = result.getString("COLUMN_NAME");
                    if (index == null || column == null) {
                        continue;
                    }
                    ordered.computeIfAbsent(index, ignored -> new TreeMap<>())
                            .put(result.getInt("ORDINAL_POSITION"), column.toLowerCase());
                }
            }
        }
        Map<String, List<String>> indexes = new LinkedHashMap<>();
        ordered.forEach((index, columns) -> indexes.put(index, List.copyOf(columns.values())));
        return indexes;
    }

    /**
     * 读一张表上的唯一索引名。
     *
     * @param table 表名
     * @return 唯一索引名集合
     * @throws SQLException 读取元数据失败
     */
    private Set<String> uniqueIndexes(String table) throws SQLException {
        Set<String> names = new LinkedHashSet<>();
        try (Connection connection = database.dataSource().getConnection()) {
            DatabaseMetaData metadata = connection.getMetaData();
            try (ResultSet result = metadata.getIndexInfo(connection.getCatalog(), null, table, false, false)) {
                while (result.next()) {
                    String index = result.getString("INDEX_NAME");
                    if (index != null && !result.getBoolean("NON_UNIQUE")) {
                        names.add(index);
                    }
                }
            }
        }
        return names;
    }

    /**
     * 数一张表里有几行。
     *
     * @param table 表名
     * @return 行数
     */
    private int count(String table) {
        String sql = "SELECT COUNT(*) FROM " + table;
        try (Connection connection = database.dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet result = statement.executeQuery()) {
            return result.next() ? result.getInt(1) : 0;
        } catch (SQLException exception) {
            throw new IllegalStateException("统计行数失败：" + table, exception);
        }
    }

    /**
     * 数模式版本表里某个版本的记录有几行。
     *
     * @param version 模式版本
     * @return 该版本的记录数
     */
    private int versionRows(int version) {
        String sql = "SELECT COUNT(*) FROM " + PREFIX + "_schema_version WHERE version = ?";
        try (Connection connection = database.dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, version);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getInt(1) : 0;
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("统计版本记录失败：" + version, exception);
        }
    }
}
