package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.QuotaBindingState;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ReconciliationRecord;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.RunWaitRecord;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.replay.ReplayReportStore;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcQuotaStore;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcReplayReportStore;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/**
 * 从 V9 升级到当前模式版本的双库证据：空库、带二期样例数据的 V9、自定义表前缀、目标版本重启、
 * 过新库拒绝与中断续迁，以及升级后历史事实的读取和升级后的新写入。
 *
 * 测试接缝说明：
 * 子类只提供连接属性前缀、默认用户与脚本目录。V9 样例直接复用 compatibility/fixtures/v9 下的固定种子，
 * 先在测试库按前缀执行已发布的 V1 到 V9 脚本并加载种子，再由 JDBC 存储升级到当前版本。
 * 升级中断用跳过部分语句的方式模拟：运行行已经改过而版本仍停在 9，再由存储的自动升级补齐。
 *
 * @author liushuo
 * @date 2026/12/27
 */
abstract class AbstractV9UpgradeTest {

    /** 脚本所在的类路径根目录。 */
    private static final String RESOURCE_ROOT = "holdfast/store/";

    /** 当前内核支持的模式版本。 */
    private static final int CURRENT_VERSION = 12;

    /** 带样例数据的 V9 测试前缀。 */
    private static final String FIXTURE_PREFIX = "hfup";

    /** 自定义前缀的测试前缀。 */
    private static final String CUSTOM_PREFIX = "hfupc";

    /** 过新库测试前缀。 */
    private static final String TOO_NEW_PREFIX = "hfsnew";

    /** 空库测试前缀。 */
    private static final String EMPTY_PREFIX = "hfsemp";

    /** 二期已发布的九个脚本，按版本顺序。 */
    private static final List<String> V9_SCRIPTS = List.of("V1__init.sql", "V2__progress.sql",
            "V3__phase2_schema.sql", "V4__run_signal.sql", "V5__approval_policy.sql", "V6__reconciliation.sql",
            "V7__run_attempt_output.sql", "V8__quota_lease_and_telemetry.sql", "V9__replay_report.sql");

    /** 配额绑定升级脚本。 */
    private static final String V10 = "V10__quota_binding.sql";

    /** 终态补结升级脚本。 */
    private static final String V12 = "V12__quota_settlement_recovery.sql";

    /** 中断模拟时跳过改配额租约表与写版本表的语句。 */
    private static final List<String> SKIPPED_WHEN_INTERRUPTED = List.of("_quota_lease", "_schema_version");

    /** 测试用配置快照哈希，与 V9 样例一致。 */
    private static final ConfigSnapshotHash CONFIG = new ConfigSnapshotHash(
            "c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f");

    /** V9 样例的配额周期起点，按数据库保存的本地时间换算。 */
    private static final Instant PERIOD = LocalDateTime.of(2026, 12, 1, 0, 0)
            .atZone(ZoneId.systemDefault()).toInstant();

    /** 远未到达的时刻，用来证明没有到期时刻的旧凭据不会被当成过期。 */
    private static final Instant FAR_FUTURE = Instant.parse("2100-01-01T00:00:00Z");

    /** 升级后新写入使用的时刻。 */
    private static final Instant NOW = Instant.parse("2026-12-02T00:00:00Z");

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
     * 打开测试库并清掉本类用到的全部前缀下的旧表。
     */
    @BeforeEach
    void openDatabase() {
        database = JdbcTestDatabase.open(propertyPrefix(), FIXTURE_PREFIX, defaultUser());
        dropAllPrefixes();
    }

    /**
     * 结束后删掉本类用到的全部前缀下的表。
     */
    @AfterEach
    void dropTables() {
        if (database != null) {
            dropAllPrefixes();
        }
    }

    @Test
    void shouldCreateAndRestartCurrentSchemaOnAnEmptyDatabase() {
        assertThat(JdbcStoreConfig.defaults().autoUpgrade()).isFalse();
        assertThatThrownBy(() -> database.store(EMPTY_PREFIX, false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("V1__init.sql")
                .hasMessageContaining(String.valueOf(CURRENT_VERSION))
                .hasMessageContaining("auto-upgrade");

        assertThat(database.store(EMPTY_PREFIX, true).supportsQuotaBinding()).isTrue();
        assertThat(database.schemaVersion(EMPTY_PREFIX)).isEqualTo(CURRENT_VERSION);
        assertThat(totalVersionRows(EMPTY_PREFIX)).isEqualTo(CURRENT_VERSION);

        assertThat(database.store(EMPTY_PREFIX, false)).as("目标版本重启不自动升级也能打开").isNotNull();
        assertThat(database.store(EMPTY_PREFIX, true)).as("目标版本重复启动幂等").isNotNull();
        assertThat(database.schemaVersion(EMPTY_PREFIX)).isEqualTo(CURRENT_VERSION);
        assertThat(totalVersionRows(EMPTY_PREFIX)).as("重复启动不重复写版本记录").isEqualTo(CURRENT_VERSION);
        assertThat(columns(EMPTY_PREFIX + "_run")).contains("quota_reservation_id", "quota_bind_state");
        assertThat(columns(EMPTY_PREFIX + "_quota_lease")).contains("is_temporary", "expires_at");
    }

    @Test
    void shouldUpgradePopulatedV9FixtureAndKeepHistoricalFactsReadable() {
        loadFixture(FIXTURE_PREFIX);
        assertThat(database.schemaVersion(FIXTURE_PREFIX)).isEqualTo(9);

        assertThatThrownBy(() -> database.store(FIXTURE_PREFIX, false))
                .as("默认不自动升级，并指出下一个脚本与目标版本")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("9")
                .hasMessageContaining("12")
                .hasMessageContaining(dialectFolder())
                .hasMessageContaining(V10)
                .hasMessageContaining(V12);

        ExecutionStore store = database.store(FIXTURE_PREFIX, true);
        assertThat(store.supportsQuotaBinding()).isTrue();
        assertThat(database.schemaVersion(FIXTURE_PREFIX)).isEqualTo(CURRENT_VERSION);
        assertThat(totalVersionRows(FIXTURE_PREFIX)).isEqualTo(CURRENT_VERSION);
        verifyHistoricalFacts(store, FIXTURE_PREFIX);
        assertLegacyLeasesInert(store, FIXTURE_PREFIX);

        assertThat(database.store(FIXTURE_PREFIX, false)).as("升级后重启不再迁移").isNotNull();
        assertThat(database.store(FIXTURE_PREFIX, true)).as("升级后重复启动幂等").isNotNull();
        assertThat(database.schemaVersion(FIXTURE_PREFIX)).isEqualTo(CURRENT_VERSION);
        assertThat(totalVersionRows(FIXTURE_PREFIX)).isEqualTo(CURRENT_VERSION);
        verifyHistoricalFacts(store, FIXTURE_PREFIX);
    }

    @Test
    void shouldUpgradeCustomPrefixAndAllowNewReadsAndWrites() {
        loadFixture(CUSTOM_PREFIX);
        assertThat(database.schemaVersion(CUSTOM_PREFIX)).isEqualTo(9);

        assertThatThrownBy(() -> database.store(CUSTOM_PREFIX, false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(dialectFolder())
                .hasMessageContaining(V10)
                .hasMessageContaining("9")
                .hasMessageContaining("12");

        ExecutionStore store = database.store(CUSTOM_PREFIX, true);
        assertThat(database.schemaVersion(CUSTOM_PREFIX)).isEqualTo(CURRENT_VERSION);
        verifyHistoricalFacts(store, CUSTOM_PREFIX);
        exerciseNewWrites(store, CUSTOM_PREFIX);
    }

    @Test
    void shouldRefuseTooNewSchemaWithActionableReason() {
        database.store(TOO_NEW_PREFIX, true);
        database.execute("DELETE FROM " + TOO_NEW_PREFIX + "_schema_version");
        database.execute("INSERT INTO " + TOO_NEW_PREFIX + "_schema_version (version, applied_at)"
                + " VALUES (13, CURRENT_TIMESTAMP)");

        assertThatThrownBy(() -> database.store(TOO_NEW_PREFIX, false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("13")
                .hasMessageContaining("12")
                .hasMessageContaining("比内核支持的 12 新")
                .hasMessageContaining("升级内核")
                .hasMessageContaining("回退");
        assertThatThrownBy(() -> database.store(TOO_NEW_PREFIX, true))
                .as("自动升级打开时也拒绝过新库")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("13")
                .hasMessageContaining("12")
                .hasMessageContaining("回退");
        assertThat(database.schemaVersion(TOO_NEW_PREFIX)).as("拒绝时没有改写版本").isEqualTo(13);
    }

    @Test
    void shouldResumeInterruptedUpgradeOfPopulatedV9Fixture() {
        loadFixture(FIXTURE_PREFIX);
        assertThat(database.schemaVersion(FIXTURE_PREFIX)).isEqualTo(9);

        int applied = applyScriptSkipping(V10, FIXTURE_PREFIX, SKIPPED_WHEN_INTERRUPTED);
        assertThat(applied).as("中断前已经执行了一部分语句").isPositive();
        assertThat(database.schemaVersion(FIXTURE_PREFIX)).as("中断后版本仍停在 9").isEqualTo(9);
        assertThat(columns(FIXTURE_PREFIX + "_run")).contains("quota_reservation_id", "quota_bind_state");
        assertThat(columns(FIXTURE_PREFIX + "_quota_lease")).doesNotContain("is_temporary", "expires_at");

        ExecutionStore store = database.store(FIXTURE_PREFIX, true);
        assertThat(database.schemaVersion(FIXTURE_PREFIX)).isEqualTo(CURRENT_VERSION);
        assertThat(totalVersionRows(FIXTURE_PREFIX)).isEqualTo(CURRENT_VERSION);
        verifyHistoricalFacts(store, FIXTURE_PREFIX);
        assertLegacyLeasesInert(store, FIXTURE_PREFIX);

        assertThat(applyScript(V10, FIXTURE_PREFIX)).as("续迁后重跑一遍不报错").isPositive();
        assertThat(database.schemaVersion(FIXTURE_PREFIX)).isEqualTo(CURRENT_VERSION);
        assertThat(versionRows(FIXTURE_PREFIX, 10)).as("版本记录不重复").isEqualTo(1);
        assertThat(database.store(FIXTURE_PREFIX, false)).as("续迁后按当前版本打开").isNotNull();
    }

    /**
     * 在指定前缀下执行 V1 到 V9 脚本并加载固定样例；PostgreSQL 额外推进序列。
     *
     * @param prefix 表前缀
     */
    private void loadFixture(String prefix) {
        for (String script : V9_SCRIPTS) {
            applyScript(script, prefix);
        }
        Path fixtures = locateFixtures();
        runSqlFile(fixtures.resolve("seed.sql"), prefix);
        if ("postgresql".equals(dialectFolder())) {
            runSqlFile(fixtures.resolve("postgresql-sequences.sql"), prefix);
        }
    }

    /**
     * 定位仓库里的 V9 样例目录，从当前工作目录逐级向上找。
     *
     * @return 样例目录
     */
    private Path locateFixtures() {
        Path current = Path.of("").toAbsolutePath();
        while (current != null) {
            Path candidate = current.resolve("compatibility").resolve("fixtures").resolve("v9");
            if (Files.isRegularFile(candidate.resolve("seed.sql"))) {
                return candidate;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("找不到 compatibility/fixtures/v9/seed.sql");
    }

    /**
     * 执行一个带前缀占位符的 SQL 文件，去掉整行注释后按分号逐条执行。
     *
     * @param file   SQL 文件
     * @param prefix 表前缀
     */
    private void runSqlFile(Path file, String prefix) {
        String content;
        try {
            content = Files.readString(file, StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new IllegalStateException("读取 SQL 文件失败：" + file, exception);
        }
        executeStatements(content.replace("${prefix}", prefix));
    }

    /**
     * 在同一个连接上逐条执行一个完整的模式脚本。
     *
     * @param file   脚本文件名
     * @param prefix 表前缀
     * @return 执行的语句数
     */
    private int applyScript(String file, String prefix) {
        return applyScriptSkipping(file, prefix, List.of());
    }

    /**
     * 在同一个连接上逐条执行一个模式脚本，跳过正文里含有任一标记的语句，用来模拟中断。
     *
     * @param file    脚本文件名
     * @param prefix  表前缀
     * @param skipped 命中任一标记就不执行的语句特征
     * @return 执行的语句数
     */
    private int applyScriptSkipping(String file, String prefix, List<String> skipped) {
        List<String> statements = statementsOf(file, prefix);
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
     * @param file   脚本文件名
     * @param prefix 表前缀
     * @return 语句列表
     */
    private List<String> statementsOf(String file, String prefix) {
        String resource = RESOURCE_ROOT + dialectFolder() + "/" + file;
        String content;
        try (InputStream stream = getClass().getClassLoader().getResourceAsStream(resource)) {
            assertThat(stream).as("类路径上找不到脚本 " + resource).isNotNull();
            content = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new IllegalStateException("读取脚本失败：" + resource, exception);
        }
        String code = content.replace("${prefix}", prefix);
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
     * 执行一段已经替换前缀的 SQL 文本。
     *
     * @param code SQL 文本
     */
    private void executeStatements(String code) {
        StringBuilder withoutComments = new StringBuilder(code.length());
        for (String line : code.split("\n", -1)) {
            if (!line.stripLeading().startsWith("--")) {
                withoutComments.append(line).append('\n');
            }
        }
        try (Connection connection = database.dataSource().getConnection();
                Statement statement = connection.createStatement()) {
            for (String part : withoutComments.toString().split(";")) {
                if (!part.isBlank()) {
                    statement.execute(part.strip());
                }
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("执行 SQL 失败", exception);
        }
    }

    /**
     * 逐项核对 V9 样例的历史事实在升级后仍可读：快照、运行与幂等键、条目序号、台账、等待与审批、
     * 对账与后继运行、配额用量与凭据、回放报告。
     *
     * @param store  执行存储
     * @param prefix 表前缀
     */
    private void verifyHistoricalFacts(ExecutionStore store, String prefix) {
        ConfigSnapshot snapshot = store.configSnapshot(CONFIG)
                .orElseThrow(() -> new IllegalStateException("读不到配置快照"));
        assertThat(snapshot.agentKey()).isEqualTo("assistant");
        assertThat(snapshot.hash()).isEqualTo(CONFIG);

        RunRecord completed = store.run(new RunId("2001")).orElseThrow();
        assertThat(completed.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(completed.finishCause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(completed.usage()).isEqualTo(new Usage(120, 45));
        assertThat(completed.callerRef()).isEqualTo("alice");
        assertThat(completed.requestId()).isEqualTo("req-completed-1");
        assertThat(store.findRun(IdempotencyKey.of("alice", "req-completed-1")))
                .contains(completed);
        assertEntries(store, new SessionId("1001"), 0L, "session.created", "run.started", "message.user",
                "tool.call", "tool.result", "message.assistant", "run.finished");
        assertLedger(store, new RunId("2001"), "call-1", ToolLedgerStatus.FINISHED, RiskLevel.READ_ONLY, true);
        assertAttempts(store, new RunId("2001"), 1);

        RunRecord failed = store.run(new RunId("2002")).orElseThrow();
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.finishCause()).isEqualTo(FinishCause.CALL_FAILED);
        assertThat(failed.usage()).isEqualTo(new Usage(80, 0));
        assertThat(store.findRun(IdempotencyKey.of("bob", "req-failed-1"))).contains(failed);
        assertEntries(store, new SessionId("1002"), 0L, "session.created", "run.started", "message.user",
                "tool.call", "tool.result", "run.finished");
        assertLedger(store, new RunId("2002"), "call-f1", ToolLedgerStatus.FINISHED, RiskLevel.READ_ONLY, true);
        assertAttempts(store, new RunId("2002"), 1);

        RunRecord waiting = store.run(new RunId("2003")).orElseThrow();
        assertThat(waiting.status()).isEqualTo(RunStatus.WAITING);
        assertThat(waiting.scopeRef()).isEqualTo("tenant-a");
        RunWaitRecord approvalWait = store.runWait(new RunId("2003")).orElseThrow();
        assertThat(approvalWait.status()).isEqualTo("OPEN");
        assertThat(approvalWait.reason()).isEqualTo("APPROVAL");
        assertThat(approvalWait.signalKeys()).containsExactly("approval:2003:call-w1");
        assertThat(approvalWait.checkpoint()).isEqualTo("{\"cursor\":\"approval:call-w1\"}");
        List<ApprovalRecord> approvals = store.approvals(new RunId("2003"));
        assertThat(approvals).hasSize(1);
        ApprovalRecord approval = approvals.get(0);
        assertThat(ApprovalStatus.fromCode(approval.status())).isEqualTo(ApprovalStatus.PENDING);
        assertThat(approval.callId()).isEqualTo("call-w1");
        assertThat(approval.toolName()).isEqualTo("writeNote");
        assertThat(approval.riskLevel()).isEqualTo(RiskLevel.WRITE);
        assertThat(approval.scopeRef()).isEqualTo("tenant-a");
        assertThat(approval.approverRef()).isNull();
        assertThat(approval.decidedAt()).isNull();
        assertEntries(store, new SessionId("1003"), 0L, "session.created", "run.started", "message.user",
                "tool.call", "approval.requested");
        assertLedger(store, new RunId("2003"), "call-w1", ToolLedgerStatus.PENDING, RiskLevel.WRITE, false);

        RunRecord suspended = store.run(new RunId("2004")).orElseThrow();
        assertThat(suspended.status()).isEqualTo(RunStatus.WAITING);
        assertThat(suspended.scopeRef()).isEqualTo("tenant-b");
        RunWaitRecord inputWait = store.runWait(new RunId("2004")).orElseThrow();
        assertThat(inputWait.status()).isEqualTo("OPEN");
        assertThat(inputWait.reason()).isEqualTo("USER_INPUT");
        assertThat(inputWait.signalKeys()).containsExactly("input:2004");
        assertThat(inputWait.checkpoint()).isEqualTo("{\"phase\":\"await_input\",\"nextSeq\":4}");
        assertEntries(store, new SessionId("1004"), 0L, "session.created", "run.started", "message.user",
                "message.assistant");

        RunRecord reconciled = store.run(new RunId("2005")).orElseThrow();
        assertThat(reconciled.status()).isEqualTo(RunStatus.FAILED);
        assertThat(reconciled.finishCause()).isEqualTo(FinishCause.RECONCILIATION_REQUIRED);
        assertEntries(store, new SessionId("1005"), 0L, "session.created", "run.started", "message.user",
                "tool.call", "run.finished");
        assertLedger(store, new RunId("2005"), "call-r1", ToolLedgerStatus.DISPATCHING, RiskLevel.WRITE, false);
        ReconciliationRecord record = store.reconciliation(new RunId("2005"), "call-r1").orElseThrow();
        assertThat(record.decision()).isEqualTo(ReconciliationDecision.SUCCEEDED);
        assertThat(record.decidedBy()).isEqualTo("ops-lead");
        assertThat(record.idempotencyKey()).isEqualTo("2005:call-r1");
        RunRecord successor = store.successorOf(new RunId("2005")).orElseThrow();
        assertThat(successor.runId()).isEqualTo(new RunId("2006"));
        assertThat(successor.resumeFromRunId()).isEqualTo(new RunId("2005"));
        assertThat(successor.resumeSeq()).isEqualTo(5L);
        assertThat(successor.status()).isEqualTo(RunStatus.COMPLETED);
        assertEntries(store, new SessionId("1005"), 5L, "run.started", "reconciliation.decided", "tool.result",
                "message.assistant", "run.finished");

        JdbcQuotaStore quota = new JdbcQuotaStore(database.dataSource(), prefix);
        QuotaUsage usage = quota.usage("tenant-a", PERIOD).orElseThrow();
        assertThat(usage.callerRef()).isEqualTo("alice");
        assertThat(usage.runs()).isEqualTo(6);
        assertThat(usage.tokens()).isEqualTo(877L);
        assertThat(queryStrings(prefix + "_quota_lease",
                "SELECT reservation_id FROM " + prefix + "_quota_lease ORDER BY reservation_id"))
                .containsExactly("2003", "res-2026-12-01-orphan");
        assertThat(queryLongs(prefix + "_quota_lease",
                "SELECT reserved_tokens FROM " + prefix + "_quota_lease ORDER BY reservation_id"))
                .containsExactly(256L, 256L);

        ReplayReportStore reports = new JdbcReplayReportStore(database.dataSource(), prefix, new SimpleJsonCodec());
        ReplayReport stored = reports.findByReplayRunId(new RunId("replay-9001")).orElseThrow();
        assertThat(stored.originalRunId()).isEqualTo(new RunId("2002"));
        assertThat(stored.mode()).isEqualTo(ReplayMode.FULL);
        assertThat(stored.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(stored.entriesMatch()).isTrue();
        assertThat(reports.findByIdempotencyKey("replay-key-1").orElseThrow().replayRunId())
                .isEqualTo(new RunId("replay-9001"));
    }

    /**
     * 断言 V9 遗留凭据升级后保持惰性：不因时间自动过期，也不被当作已绑定的终态补结候选。
     *
     * @param store  执行存储
     * @param prefix 表前缀
     */
    private void assertLegacyLeasesInert(ExecutionStore store, String prefix) {
        JdbcQuotaStore quota = new JdbcQuotaStore(database.dataSource(), prefix);
        assertThat(quota.supportsTemporaryExpiry()).isTrue();
        assertThat(quota.expiredTemporaryReservations(FAR_FUTURE, 10)).as("没有到期时刻的旧凭据不按时间猜测归属")
                .isEmpty();
        assertThat(quota.releaseExpiredTemporary("res-2026-12-01-orphan", FAR_FUTURE)).isFalse();
        assertThat(quota.unsettledBoundLeases(10)).as("旧凭据不被当作已绑定终态补结候选").isEmpty();
        assertThat(queryLongs(prefix + "_quota_lease",
                "SELECT COUNT(*) FROM " + prefix + "_quota_lease"
                        + " WHERE is_temporary = TRUE AND expires_at IS NULL")).containsExactly(2L);
        assertThat(queryLongs(prefix + "_run",
                "SELECT COUNT(*) FROM " + prefix + "_run WHERE quota_bind_state = 'NONE'"))
                .containsExactly(6L);
        assertThat(queryLongs(prefix + "_run",
                "SELECT COUNT(*) FROM " + prefix + "_run WHERE quota_reservation_id IS NOT NULL"))
                .containsExactly(0L);
        assertThat(store.supportsQuotaBinding()).isTrue();
    }

    /**
     * 在升级后的库上执行新写入并读回：沿用历史会话追加条目、新运行与新台账、审批裁决、配置快照、
     * 配额预占绑定结算与回放报告，同时确认历史事实未被改写。
     *
     * @param store  执行存储
     * @param prefix 表前缀
     */
    private void exerciseNewWrites(ExecutionStore store, String prefix) {
        SessionId sessionId = new SessionId("1001");
        AdmissionResult admitted = store.admitRun(sessionId, new ExecutionStore.RunDraft("alice",
                "req-after-upgrade-1", CONFIG, "升级后新运行", NOW, "tenant-a"), 8);
        RunRecord run = admitted.run();
        assertThat(run.status()).isEqualTo(RunStatus.QUEUED);
        assertThat(run.quotaBinding()).isEqualTo(QuotaBindingState.NONE);
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(sessionId, run.runId(), token, LEASE)).isTrue();
        Entry entry = new Entry(sessionId, run.runId(), 8L, 1, new EntryPayload.UserMessage("升级后追加"));
        ToolLedgerRecord ledger = new ToolLedgerRecord(run.runId(), "call-after-1", "lookupOrder",
                RiskLevel.READ_ONLY, true, ToolLedgerStatus.PENDING,
                new ToolIdempotencyKey(run.runId(), "call-after-1"), 0L);
        assertThat(store.commit(sessionId, run.runId(), token, LEASE,
                List.of(new ExecutionStore.AppendEntry(entry), new ExecutionStore.AppendToolLedger(ledger))))
                .isTrue();
        assertThat(store.entries(sessionId, 7L)).extracting(Entry::seq, Entry::type)
                .containsExactly(tuple(8L, EntryType.MESSAGE_USER));
        assertThat(store.toolCalls(run.runId())).extracting(ToolLedgerRecord::callId, ToolLedgerRecord::status)
                .containsExactly(tuple("call-after-1", ToolLedgerStatus.PENDING));

        assertThat(store.recordApprovalDecision(new RunId("2003"), "call-w1", ApprovalStatus.APPROVED,
                "ops-lead", "升级后确认", NOW)).isTrue();
        ApprovalRecord decided = store.approvals(new RunId("2003")).get(0);
        assertThat(ApprovalStatus.fromCode(decided.status())).isEqualTo(ApprovalStatus.APPROVED);
        assertThat(decided.approverRef()).isEqualTo("ops-lead");
        assertThat(decided.decisionReason()).isEqualTo("升级后确认");

        ConfigSnapshot fresh = new ConfigSnapshot(new ConfigSnapshotHash("d0a1b2c3d4e5f60718293a4b5c6d7e8f"),
                "assistant", "升级后快照", "default", List.of("lookupOrder"), "REACT", 4, 8, 2000L,
                Duration.ofSeconds(30), "FOLLOW_UP", 3, Map.of("lookupOrder", "schema-1"));
        assertThat(store.saveConfigSnapshot(fresh)).isTrue();
        assertThat(store.configSnapshot(fresh.hash())).contains(fresh);
        assertThat(store.configSnapshot(CONFIG)).as("历史快照保持原内容").isPresent();

        JdbcQuotaStore quota = new JdbcQuotaStore(database.dataSource(), prefix);
        QuotaStore.Decision decision = quota.reserve(new QuotaStore.Request("quota-after-upgrade", "tenant-c",
                "dave", NOW, 100L, 10, 10000L, 2, NOW.plusSeconds(120)));
        assertThat(decision.granted()).isTrue();
        quota.bind("quota-after-upgrade", run.runId().value());
        assertThat(quota.unsettledBoundLeases(10)).containsExactly(run.runId().value());
        quota.settle(run.runId().value(), "tenant-c", NOW, 42L);
        assertThat(quota.usage("tenant-c", NOW).orElseThrow().runs()).isEqualTo(1);
        assertThat(quota.usage("tenant-c", NOW).orElseThrow().tokens()).isEqualTo(42L);
        assertThat(quota.usage("tenant-a", PERIOD).orElseThrow().runs()).as("历史周期账目不受影响").isEqualTo(6);

        ReplayReportStore reports = new JdbcReplayReportStore(database.dataSource(), prefix, new SimpleJsonCodec());
        ReplayReport after = new ReplayReport(new RunId("2001"), new RunId("replay-after-1"),
                new SessionId("replay-session-after-1"), ReplayMode.FULL, RunStatus.COMPLETED, FinishCause.GOAL_REACHED,
                new Usage(120, 45), true, true, true, List.of(), List.of(), 10L, null);
        ReplayReport saved = reports.save(after, "replay-after-key-1");
        assertThat(saved.replayRunId()).isEqualTo(new RunId("replay-after-1"));
        assertThat(reports.findByIdempotencyKey("replay-after-key-1")).isPresent();
        assertThat(reports.findByReplayRunId(new RunId("replay-9001"))).as("历史报告未被改写").isPresent();
    }

    /**
     * 断言一个会话里从 afterSeq 之后的条目顺序号连续、类型符合预期。
     *
     * @param store    执行存储
     * @param session  会话标识
     * @param afterSeq 已读到的顺序号
     * @param types    预期的条目类型代码
     */
    private void assertEntries(ExecutionStore store, SessionId session, long afterSeq, String... types) {
        long upperSeq = afterSeq + types.length;
        List<Entry> entries = store.entries(session, afterSeq).stream()
                .filter(entry -> entry.seq() <= upperSeq).toList();
        assertThat(entries).hasSize(types.length);
        long previous = afterSeq;
        for (int index = 0; index < types.length; index++) {
            Entry entry = entries.get(index);
            assertThat(entry.seq()).isEqualTo(previous + 1);
            assertThat(entry.type().code()).isEqualTo(types[index]);
            previous = entry.seq();
        }
    }

    /**
     * 断言运行只有一条指定状态与属性的台账行，幂等键与运行、调用一致。
     *
     * @param store      执行存储
     * @param runId      运行标识
     * @param callId     调用标识
     * @param status     台账状态
     * @param riskLevel  风险等级
     * @param replaySafe 是否可重放
     */
    private void assertLedger(ExecutionStore store, RunId runId, String callId, ToolLedgerStatus status,
            RiskLevel riskLevel, boolean replaySafe) {
        List<ToolLedgerRecord> ledger = store.toolCalls(runId);
        assertThat(ledger).hasSize(1);
        ToolLedgerRecord record = ledger.get(0);
        assertThat(record.callId()).isEqualTo(callId);
        assertThat(record.status()).isEqualTo(status);
        assertThat(record.riskLevel()).isEqualTo(riskLevel);
        assertThat(record.replaySafe()).isEqualTo(replaySafe);
        assertThat(record.idempotencyKey().value()).isEqualTo(runId.value() + ":" + callId);
    }

    /**
     * 断言运行的尝试记录条数与序号。
     *
     * @param store  执行存储
     * @param runId  运行标识
     * @param count  预期条数
     */
    private void assertAttempts(ExecutionStore store, RunId runId, int count) {
        List<RunAttemptRecord> attempts = store.runAttempts(runId);
        assertThat(attempts).hasSize(count);
        for (int index = 0; index < attempts.size(); index++) {
            assertThat(attempts.get(index).attemptNo()).isEqualTo(index + 1);
        }
    }

    /**
     * 读一张表的全部列名，小写。
     *
     * @param table 表名
     * @return 列名集合
     */
    private Set<String> columns(String table) {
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
        } catch (SQLException exception) {
            throw new IllegalStateException("读取列失败：" + table, exception);
        }
        return names;
    }

    /**
     * 数模式版本表里的全部记录。
     *
     * @param prefix 表前缀
     * @return 记录数
     */
    private long totalVersionRows(String prefix) {
        return queryLongs(prefix + "_schema_version", "SELECT COUNT(*) FROM " + prefix + "_schema_version").get(0);
    }

    /**
     * 数模式版本表里某个版本的记录。
     *
     * @param prefix  表前缀
     * @param version 模式版本
     * @return 记录数
     */
    private long versionRows(String prefix, int version) {
        String sql = "SELECT COUNT(*) FROM " + prefix + "_schema_version WHERE version = ?";
        try (Connection connection = database.dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, version);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getLong(1) : 0L;
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("统计版本记录失败：" + version, exception);
        }
    }

    /**
     * 执行一条查询并读出第一列的字符串列表。
     *
     * @param label 查询用途
     * @param sql   SQL 文本
     * @return 字符串列表
     */
    private List<String> queryStrings(String label, String sql) {
        List<String> values = new ArrayList<>();
        try (Connection connection = database.dataSource().getConnection();
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery(sql)) {
            while (result.next()) {
                values.add(result.getString(1));
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("查询失败：" + label, exception);
        }
        return values;
    }

    /**
     * 执行一条查询并读出第一列的长整数列表。
     *
     * @param label 查询用途
     * @param sql   SQL 文本
     * @return 长整数列表
     */
    private List<Long> queryLongs(String label, String sql) {
        List<Long> values = new ArrayList<>();
        try (Connection connection = database.dataSource().getConnection();
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery(sql)) {
            while (result.next()) {
                values.add(result.getLong(1));
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("查询失败：" + label, exception);
        }
        return values;
    }

    /**
     * 清掉本类用到的全部前缀下的表。
     */
    private void dropAllPrefixes() {
        database.drop(FIXTURE_PREFIX);
        database.drop(CUSTOM_PREFIX);
        database.drop(TOO_NEW_PREFIX);
        database.drop(EMPTY_PREFIX);
    }
}
