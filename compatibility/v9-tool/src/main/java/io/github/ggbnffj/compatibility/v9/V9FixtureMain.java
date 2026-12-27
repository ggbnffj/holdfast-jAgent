package io.github.ggbnffj.compatibility.v9;

import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.JsonCodec;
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
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.replay.ReplayReportStore;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcQuotaStore;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcReplayReportStore;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStores;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.logging.Logger;

/**
 * V9 历史样例工具：用 holdfast 基线制品在隔离的 MySQL 与 PostgreSQL 上生成并校验 V9 数据。
 *
 * 职责说明：
 * generate 模式用基线 JDBC 存储执行 V1 到 V9 迁移脚本，再加载固定内容的 seed.sql 并推进 PostgreSQL 序列；
 * verify 模式用基线公开存储端口读取历史数据，与 expected-relations.txt 逐项核对；
 * verify-upgraded、upgrade、startup-check、new-writes、list-tables 与 drop 模式供 ticket 08 的升级回退演练复用，
 * 其中升级与有限写入只用基线已有的公开端口，所以同一份源码既能对基线编译也能对候选编译；
 * digest 模式输出除模式版本表外全部表内容的稳定摘要，用于确认两次生成结果一致。
 *
 * 约束说明：
 * 只操作指定前缀下的表，不连接真实数据；不打印连接串与密码；数据内容全部为合成样例。
 *
 * @author liushuo
 * @date 2026/12/26
 */
public final class V9FixtureMain {

    private static final Logger LOGGER = Logger.getLogger(V9FixtureMain.class.getName());

    private static final int EXPECTED_SCHEMA_VERSION = 9;

    private static final int EXPECTED_SCHEMA_ROWS = 9;

    private static final int UPGRADED_SCHEMA_VERSION = 12;

    private static final int UPGRADED_SCHEMA_ROWS = 12;

    private static final Instant DRILL_NOW = Instant.parse("2026-12-02T00:00:00Z");

    private static final Duration DRILL_LEASE = Duration.ofSeconds(30);

    private static final ConfigSnapshotHash FIXTURE_CONFIG = new ConfigSnapshotHash(
            "c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f");

    private static final List<String> TABLE_SUFFIXES = List.of(
            "schema_version", "session", "run", "entry", "run_input", "tool_call", "config_version", "task",
            "run_wait", "run_signal", "approval", "reconciliation", "run_attempt", "quota_usage", "blob",
            "quota_lease", "telemetry", "replay_report");

    private static final String DIGEST_EXCLUDED_TABLE = "schema_version";

    private V9FixtureMain() {
    }

    /**
     * 入口：按参数执行生成、校验或摘要。
     *
     * @param args 命令行参数
     * @throws Exception 数据库或文件读写失败
     */
    public static void main(String[] args) throws Exception {
        Map<String, String> options = parseArguments(args);
        String dialect = required(options, "dialect");
        String url = required(options, "url");
        String user = options.getOrDefault("user", "");
        String password = options.getOrDefault("password", "");
        String prefix = options.getOrDefault("prefix", "hf_v9");
        String mode = options.getOrDefault("mode", "verify");
        loadDriver(dialect);
        DataSource dataSource = new SimpleDataSource(url, user, password);
        JsonCodec codec = new SimpleJsonCodec();
        switch (mode) {
            case "generate" -> generate(dataSource, codec, dialect, prefix, Path.of(required(options, "seed")),
                    Path.of(required(options, "expected")));
            case "verify" -> verify(dataSource, codec, prefix, Path.of(required(options, "expected")));
            case "verify-upgraded" -> verifyUpgraded(dataSource, codec, prefix,
                    Path.of(required(options, "expected")));
            case "upgrade" -> upgrade(dataSource, codec, dialect, prefix);
            case "startup-check" -> startupCheck(dataSource, codec, dialect, prefix);
            case "new-writes" -> newWrites(dataSource, codec, dialect, prefix);
            case "list-tables" -> listTables(dataSource, prefix);
            case "drop" -> {
                dropTables(dataSource, prefix);
                System.out.println("DROPPED prefix=" + prefix);
            }
            case "digest" -> System.out.println("digest=" + digest(dataSource, prefix));
            default -> throw new IllegalArgumentException("不认识的模式：" + mode
                    + "，可选 generate、verify、verify-upgraded、upgrade、startup-check、new-writes、list-tables、"
                    + "drop 或 digest");
        }
    }

    /**
     * 生成模式：删表、执行基线迁移、加载固定样例、推进 PostgreSQL 序列并立即校验。
     *
     * @param dataSource 数据源
     * @param codec      JSON 编解码端口
     * @param dialect    数据库方言
     * @param prefix     表前缀
     * @param seed       样例 SQL
     * @param expected   预期关系清单
     * @throws Exception 数据库或文件读写失败
     */
    private static void generate(DataSource dataSource, JsonCodec codec, String dialect, String prefix, Path seed,
            Path expected) throws Exception {
        dropTables(dataSource, prefix);
        ExecutionStore store = JdbcStores.create(dataSource, codec, new JdbcStoreConfig(prefix, true));
        Objects.requireNonNull(store, "执行存储不能为空");
        runScript(dataSource, seed, prefix);
        if ("postgresql".equals(dialect)) {
            Path sequences = seed.toAbsolutePath().getParent().resolve("postgresql-sequences.sql");
            runScript(dataSource, sequences, prefix);
        }
        verify(dataSource, codec, prefix, expected);
        System.out.println("GENERATED dialect=" + dialect + " prefix=" + prefix + " schema="
                + EXPECTED_SCHEMA_VERSION);
    }

    /**
     * 校验模式：用基线公开存储端口读取历史数据并与预期关系清单核对。
     *
     * @param dataSource 数据源
     * @param codec      JSON 编解码端口
     * @param prefix     表前缀
     * @param expected   预期关系清单
     * @throws Exception 数据库或文件读写失败
     */
    private static void verify(DataSource dataSource, JsonCodec codec, String prefix, Path expected) throws Exception {
        int checks = verify(dataSource, codec, prefix, expected, EXPECTED_SCHEMA_VERSION, EXPECTED_SCHEMA_ROWS);
        System.out.println("VERIFIED prefix=" + prefix + " checks=" + checks);
    }

    /**
     * 校验升级到当前模式版本后的数据：模式版本与版本行数按当前版本核对，其余历史关系与 V9 预期一致，
     * 并核对 V10 新增的遗留凭据列保持惰性。
     *
     * @param dataSource 数据源
     * @param codec      JSON 编解码端口
     * @param prefix     表前缀
     * @param expected   预期关系清单
     * @throws Exception 数据库或文件读写失败
     */
    private static void verifyUpgraded(DataSource dataSource, JsonCodec codec, String prefix, Path expected)
            throws Exception {
        int checks = verify(dataSource, codec, prefix, expected, UPGRADED_SCHEMA_VERSION, UPGRADED_SCHEMA_ROWS);
        checks += verifyUpgradedSchema(dataSource, prefix);
        System.out.println("VERIFIED-UPGRADED prefix=" + prefix + " checks=" + checks);
    }

    /**
     * 按指定模式版本与版本行数校验历史关系。
     *
     * @param dataSource     数据源
     * @param codec          JSON 编解码端口
     * @param prefix         表前缀
     * @param expected       预期关系清单
     * @param schemaVersion  预期模式版本
     * @param schemaRows     预期版本行数
     * @return 检查项数
     * @throws Exception 数据库或文件读写失败
     */
    private static int verify(DataSource dataSource, JsonCodec codec, String prefix, Path expected, int schemaVersion,
            int schemaRows) throws Exception {
        Map<String, String> relations = readRelations(expected);
        int checks = 0;
        int version = queryInt(dataSource, "SELECT MAX(version) FROM " + prefix + "_schema_version");
        assertEquals(schemaVersion, version, "模式版本");
        int rows = queryInt(dataSource, "SELECT COUNT(DISTINCT version) FROM " + prefix + "_schema_version");
        assertEquals(schemaRows, rows, "模式版本行数");
        checks += 2;

        ExecutionStore store = JdbcStores.create(dataSource, codec, new JdbcStoreConfig(prefix, false));
        checks += verifyConfig(store, relations);
        checks += verifyRun(store, relations, "completed", 1, FinishCause.GOAL_REACHED);
        checks += verifyRun(store, relations, "failed", 1, FinishCause.CALL_FAILED);
        checks += verifyApproval(store, relations);
        checks += verifySuspended(store, relations);
        checks += verifyReconcile(store, relations);
        checks += verifyQuota(dataSource, prefix, relations);
        checks += verifyReplay(dataSource, codec, prefix, relations);
        return checks;
    }

    /**
     * 校验 V10 新增列在升级后的 V9 存量上保持惰性：两条旧凭据为临时且无到期时刻，六条运行都是无配额态，
     * 没有任何运行带预占凭据关联。
     *
     * @param dataSource 数据源
     * @param prefix     表前缀
     * @return 检查项数
     * @throws SQLException 查询失败
     */
    private static int verifyUpgradedSchema(DataSource dataSource, String prefix) throws SQLException {
        int legacyLeases = queryInt(dataSource, "SELECT COUNT(*) FROM " + prefix + "_quota_lease"
                + " WHERE is_temporary = TRUE AND expires_at IS NULL");
        assertEquals(2, legacyLeases, "升级后旧凭据保持临时且无到期时刻");
        int unboundRuns = queryInt(dataSource, "SELECT COUNT(*) FROM " + prefix + "_run"
                + " WHERE quota_bind_state = 'NONE'");
        assertEquals(6, unboundRuns, "升级后历史运行保持无配额态");
        int linkedRuns = queryInt(dataSource, "SELECT COUNT(*) FROM " + prefix + "_run"
                + " WHERE quota_reservation_id IS NOT NULL");
        assertEquals(0, linkedRuns, "升级后历史运行没有凭据关联");
        return 3;
    }

    /**
     * 用当前制品打开存储并自动升级到该制品支持的模式版本。
     *
     * @param dataSource 数据源
     * @param codec      JSON 编解码端口
     * @param dialect    数据库方言
     * @param prefix     表前缀
     * @throws SQLException 读取模式版本失败
     */
    private static void upgrade(DataSource dataSource, JsonCodec codec, String dialect, String prefix)
            throws SQLException {
        ExecutionStore store = JdbcStores.create(dataSource, codec, new JdbcStoreConfig(prefix, true));
        Objects.requireNonNull(store, "执行存储不能为空");
        System.out.println("UPGRADED dialect=" + dialect + " prefix=" + prefix + " schema="
                + queryInt(dataSource, "SELECT MAX(version) FROM " + prefix + "_schema_version"));
    }

    /**
     * 用不自动升级的配置尝试启动，打印接受或拒绝的结论与原因，供脚本核对默认关闭与版本提示。
     *
     * @param dataSource 数据源
     * @param codec      JSON 编解码端口
     * @param dialect    数据库方言
     * @param prefix     表前缀
     * @throws SQLException 读取模式版本失败
     */
    private static void startupCheck(DataSource dataSource, JsonCodec codec, String dialect, String prefix)
            throws SQLException {
        try {
            JdbcStores.create(dataSource, codec, new JdbcStoreConfig(prefix, false));
            System.out.println("STARTUP_ACCEPTED dialect=" + dialect + " prefix=" + prefix + " schema="
                    + queryInt(dataSource, "SELECT MAX(version) FROM " + prefix + "_schema_version"));
        } catch (IllegalStateException exception) {
            System.out.println("STARTUP_REJECTED dialect=" + dialect + " prefix=" + prefix + " schema="
                    + queryInt(dataSource, "SELECT MAX(version) FROM " + prefix + "_schema_version")
                    + " message=" + exception.getMessage());
        }
    }

    /**
     * 在升级后的库上执行有限的新写入并读回：新会话与新运行、条目、历史审批裁决、新快照、配额预占绑定结算与回放报告。
     *
     * @param dataSource 数据源
     * @param codec      JSON 编解码端口
     * @param dialect    数据库方言
     * @param prefix     表前缀
     * @throws SQLException 查询失败
     */
    private static void newWrites(DataSource dataSource, JsonCodec codec, String dialect, String prefix)
            throws SQLException {
        ExecutionStore store = JdbcStores.create(dataSource, codec, new JdbcStoreConfig(prefix, false));
        SessionRecord session = store.createSession("assistant", "drill", DRILL_NOW);
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft("drill", "drill-req-1", FIXTURE_CONFIG,
                "升级后有限验证写入", DRILL_NOW, "tenant-drill");
        RunRecord run = store.admitRun(session.sessionId(), draft, 8).run();
        HolderToken token = HolderToken.issue();
        assertEquals(Boolean.TRUE, store.acquire(session.sessionId(), run.runId(), token, DRILL_LEASE), "获取执行权");
        Entry entry = new Entry(session.sessionId(), run.runId(), 1L, 0, new EntryPayload.SessionCreated("assistant"));
        assertEquals(Boolean.TRUE, store.commit(session.sessionId(), run.runId(), token, DRILL_LEASE,
                List.of(new ExecutionStore.AppendEntry(entry))), "写入新条目");
        assertEquals(1, store.entries(session.sessionId(), 0L).size(), "读回新条目");

        assertEquals(Boolean.TRUE, store.recordApprovalDecision(new RunId("2003"), "call-w1",
                ApprovalStatus.APPROVED, "drill-approver", "有限验证确认", DRILL_NOW), "记录审批裁决");
        List<ApprovalRecord> approvals = store.approvals(new RunId("2003"));
        assertEquals(1, approvals.size(), "读回审批记录条数");
        assertEquals(ApprovalStatus.APPROVED.code(), approvals.get(0).status(), "读回审批状态");

        ConfigSnapshot snapshot = new ConfigSnapshot(new ConfigSnapshotHash("drill-snapshot-hash-1"), "assistant",
                "有限验证快照", "default", List.of("lookupOrder"), "REACT", 4, 8, 2000L, Duration.ofSeconds(30),
                "FOLLOW_UP", 3, Map.of("lookupOrder", "schema-1"));
        assertEquals(Boolean.TRUE, store.saveConfigSnapshot(snapshot), "保存新快照");
        assertEquals(Boolean.TRUE, store.configSnapshot(snapshot.hash()).isPresent(), "读回新快照");

        JdbcQuotaStore quota = new JdbcQuotaStore(dataSource, prefix);
        QuotaStore.Decision decision = quota.reserve(new QuotaStore.Request("quota-drill-1", "tenant-drill",
                "drill", DRILL_NOW, 100L, 10, 10000L, 2));
        assertEquals(Boolean.TRUE, decision.granted(), "新预占应被允许");
        quota.bind("quota-drill-1", run.runId().value());
        quota.settle(run.runId().value(), "tenant-drill", DRILL_NOW, 42L);
        QuotaUsage usage = quota.usage("tenant-drill", DRILL_NOW)
                .orElseThrow(() -> new IllegalStateException("读不到新配额用量"));
        assertEquals(1, usage.runs(), "新配额运行次数");
        assertEquals(42L, usage.tokens(), "新配额 token");

        ReplayReportStore reports = new JdbcReplayReportStore(dataSource, prefix, codec);
        ReplayReport report = new ReplayReport(new RunId("2001"), new RunId("replay-drill-1"),
                new SessionId("replay-session-drill-1"), ReplayMode.FULL, RunStatus.COMPLETED, FinishCause.GOAL_REACHED,
                new Usage(120, 45), true, true, true, List.of(), List.of(), 10L, null);
        ReplayReport saved = reports.save(report, "replay-drill-key-1");
        assertEquals("replay-drill-1", saved.replayRunId().value(), "新回放报告标识");
        assertEquals(Boolean.TRUE, reports.findByIdempotencyKey("replay-drill-key-1").isPresent(), "读回新回放报告");
        System.out.println("NEW WRITES OK dialect=" + dialect + " prefix=" + prefix + " run=" + run.runId().value());
    }

    /**
     * 列出指定前缀下存在的表，供备份脚本传入表名。
     *
     * @param dataSource 数据源
     * @param prefix     表前缀
     * @throws SQLException 读取元数据失败
     */
    private static void listTables(DataSource dataSource, String prefix) throws SQLException {
        Set<String> existing = new TreeSet<>();
        try (Connection connection = dataSource.getConnection()) {
            try (ResultSet tables = connection.getMetaData().getTables(connection.getCatalog(),
                    connection.getSchema(), null, new String[] {"TABLE"})) {
                while (tables.next()) {
                    String name = tables.getString("TABLE_NAME");
                    if (name != null && name.toLowerCase().startsWith(prefix.toLowerCase() + "_")) {
                        existing.add(name);
                    }
                }
            }
        }
        for (String name : existing) {
            System.out.println("TABLE " + name);
        }
    }

    private static int verifyConfig(ExecutionStore store, Map<String, String> relations) {
        ConfigSnapshotHash hash = new ConfigSnapshotHash(required(relations, "config.hash"));
        ConfigSnapshot snapshot = store.configSnapshot(hash)
                .orElseThrow(() -> new IllegalStateException("读不到配置快照：" + hash.value()));
        assertEquals(required(relations, "config.agent"), snapshot.agentKey(), "配置快照智能体键");
        assertEquals(hash, snapshot.hash(), "配置快照哈希");
        return 2;
    }

    private static int verifyRun(ExecutionStore store, Map<String, String> relations, String section, int attempts,
            FinishCause cause) {
        String sessionId = required(relations, section + ".session.id");
        RunId runId = new RunId(required(relations, section + ".run.id"));
        RunRecord run = store.run(runId).orElseThrow(() -> new IllegalStateException("读不到运行：" + runId.value()));
        assertEquals(RunStatus.valueOf(required(relations, section + ".run.status")), run.status(),
                section + " 运行状态");
        assertEquals(cause, run.finishCause(), section + " 结束原因");
        String[] tokens = required(relations, section + ".run.tokens").split(",");
        assertEquals(Integer.parseInt(tokens[0]), run.usage().inputTokens(), section + " 输入用量");
        assertEquals(Integer.parseInt(tokens[1]), run.usage().outputTokens(), section + " 输出用量");
        String[] idempotency = required(relations, section + ".run.idempotency").split(",");
        assertEquals(idempotency[0], run.callerRef(), section + " 调用者");
        assertEquals(idempotency[1], run.requestId(), section + " 请求标识");
        RunRecord found = store.findRun(IdempotencyKey.of(idempotency[0], idempotency[1]))
                .orElseThrow(() -> new IllegalStateException(section + " 幂等键查不到运行"));
        assertEquals(runId, found.runId(), section + " 幂等键对应运行");
        int checks = 6;
        checks += verifyEntries(store, new SessionId(sessionId), 0L, required(relations, section + ".run.entries"),
                section + " 条目");
        checks += verifyLedger(store, runId, required(relations, section + ".run.ledger"), section + " 台账");
        int expectedAttempts = Integer.parseInt(required(relations, section + ".run.attempts"));
        assertEquals(attempts, expectedAttempts, section + " 尝试条数预期");
        List<RunAttemptRecord> records = store.runAttempts(runId);
        assertEquals(expectedAttempts, records.size(), section + " 尝试条数");
        for (int index = 0; index < records.size(); index++) {
            assertEquals(index + 1, records.get(index).attemptNo(), section + " 尝试序号");
        }
        checks += 2;
        return checks;
    }

    private static int verifyEntries(ExecutionStore store, SessionId sessionId, long afterSeq, String expected,
            String label) {
        String[] parts = expected.split(",");
        long lastExpected = afterSeq;
        for (String part : parts) {
            lastExpected = Math.max(lastExpected, Long.parseLong(part.split(":")[0]));
        }
        final long upperSeq = lastExpected;
        List<Entry> entries = store.entries(sessionId, afterSeq).stream()
                .filter(entry -> entry.seq() <= upperSeq).toList();
        assertEquals(parts.length, entries.size(), label + " 条数");
        long previous = afterSeq;
        for (int index = 0; index < parts.length; index++) {
            String[] item = parts[index].split(":");
            long seq = Long.parseLong(item[0]);
            Entry entry = entries.get(index);
            assertEquals(seq, entry.seq(), label + " 顺序号");
            assertEquals(item[1], entry.type().code(), label + " 类型");
            assertEquals(previous + 1, seq, label + " 顺序号连续");
            previous = seq;
        }
        return 2;
    }

    private static int verifyLedger(ExecutionStore store, RunId runId, String expected, String label) {
        List<ToolLedgerRecord> ledger = store.toolCalls(runId);
        String[] items = expected.split(",");
        assertEquals(items.length, ledger.size(), label + " 条数");
        for (int index = 0; index < items.length; index++) {
            String[] parts = items[index].split(":");
            ToolLedgerRecord record = ledger.get(index);
            assertEquals(parts[0], record.callId(), label + " 调用标识");
            assertEquals(ToolLedgerStatus.valueOf(parts[1]), record.status(), label + " 状态");
            assertEquals(RiskLevel.valueOf(parts[2]), record.riskLevel(), label + " 风险等级");
            assertEquals(Boolean.parseBoolean(parts[3]), record.replaySafe(), label + " 可重放");
            assertEquals(runId.value() + ":" + parts[0], record.idempotencyKey().value(), label + " 幂等键");
        }
        return 1;
    }

    private static int verifyApproval(ExecutionStore store, Map<String, String> relations) {
        RunId runId = new RunId(required(relations, "approval.run.id"));
        RunRecord run = store.run(runId).orElseThrow(() -> new IllegalStateException("读不到等待审批运行"));
        assertEquals(RunStatus.valueOf(required(relations, "approval.run.status")), run.status(), "等待审批运行状态");
        assertEquals(required(relations, "approval.run.scope"), run.scopeRef(), "等待审批运行作用域");
        RunWaitRecord wait = store.runWait(runId).orElseThrow(() -> new IllegalStateException("读不到审批等待记录"));
        assertEquals(required(relations, "approval.wait.status"), wait.status(), "审批等待状态");
        assertEquals(required(relations, "approval.wait.reason"), wait.reason(), "审批等待原因");
        assertEquals(List.of(required(relations, "approval.wait.signal_keys")), wait.signalKeys(), "审批等待信号键");
        assertEquals(required(relations, "approval.wait.checkpoint"), wait.checkpoint(), "审批等待检查点");
        if (wait.deadline() == null) {
            throw new IllegalStateException("审批等待缺少截止时间");
        }
        List<ApprovalRecord> approvals = store.approvals(runId);
        assertEquals(1, approvals.size(), "审批记录条数");
        ApprovalRecord approval = approvals.get(0);
        assertEquals(ApprovalStatus.valueOf(required(relations, "approval.record.status")), ApprovalStatus
                .valueOf(approval.status()), "审批记录状态");
        assertEquals(required(relations, "approval.record.call"), approval.callId(), "审批记录调用标识");
        assertEquals(required(relations, "approval.record.tool"), approval.toolName(), "审批记录工具名");
        assertEquals(RiskLevel.valueOf(required(relations, "approval.record.risk")), approval.riskLevel(),
                "审批记录风险等级");
        assertEquals(required(relations, "approval.record.scope"), approval.scopeRef(), "审批记录作用域");
        if (approval.approverRef() != null || approval.decidedAt() != null) {
            throw new IllegalStateException("待确认审批不应带审批人或决定时间");
        }
        int checks = 10;
        checks += verifyEntries(store, new SessionId(required(relations, "approval.session.id")), 0L,
                required(relations, "approval.run.entries"), "等待审批条目");
        checks += verifyLedger(store, runId, required(relations, "approval.run.ledger"), "等待审批台账");
        return checks;
    }

    private static int verifySuspended(ExecutionStore store, Map<String, String> relations) {
        RunId runId = new RunId(required(relations, "suspended.run.id"));
        RunRecord run = store.run(runId).orElseThrow(() -> new IllegalStateException("读不到挂起运行"));
        assertEquals(RunStatus.valueOf(required(relations, "suspended.run.status")), run.status(), "挂起运行状态");
        assertEquals(required(relations, "suspended.run.scope"), run.scopeRef(), "挂起运行作用域");
        RunWaitRecord wait = store.runWait(runId).orElseThrow(() -> new IllegalStateException("读不到挂起等待记录"));
        assertEquals(required(relations, "suspended.wait.status"), wait.status(), "挂起等待状态");
        assertEquals(required(relations, "suspended.wait.reason"), wait.reason(), "挂起等待原因");
        assertEquals(List.of(required(relations, "suspended.wait.signal_keys")), wait.signalKeys(), "挂起信号键");
        assertEquals(required(relations, "suspended.wait.checkpoint"), wait.checkpoint(), "挂起检查点");
        int checks = 6;
        checks += verifyEntries(store, new SessionId(required(relations, "suspended.session.id")), 0L,
                required(relations, "suspended.run.entries"), "挂起条目");
        return checks;
    }

    private static int verifyReconcile(ExecutionStore store, Map<String, String> relations) {
        RunId runId = new RunId(required(relations, "reconcile.run.id"));
        RunRecord run = store.run(runId).orElseThrow(() -> new IllegalStateException("读不到待对账运行"));
        assertEquals(RunStatus.valueOf(required(relations, "reconcile.run.status")), run.status(), "待对账运行状态");
        assertEquals(FinishCause.valueOf(required(relations, "reconcile.run.cause")), run.finishCause(),
                "待对账结束原因");
        int checks = 2;
        checks += verifyEntries(store, new SessionId(required(relations, "reconcile.session.id")), 0L,
                required(relations, "reconcile.run.entries"), "待对账条目");
        checks += verifyLedger(store, runId, required(relations, "reconcile.run.ledger"), "待对账台账");
        ReconciliationRecord record = store.reconciliation(runId, "call-r1")
                .orElseThrow(() -> new IllegalStateException("读不到对账记录"));
        assertEquals(ReconciliationDecision.valueOf(required(relations, "reconcile.record.decision")),
                record.decision(), "对账裁决");
        assertEquals(required(relations, "reconcile.record.decided_by"), record.decidedBy(), "对账裁决人");
        assertEquals(required(relations, "reconcile.record.idempotency_key"), record.idempotencyKey(), "对账幂等键");
        checks += 3;
        RunRecord successor = store.successorOf(runId)
                .orElseThrow(() -> new IllegalStateException("读不到后继运行"));
        assertEquals(required(relations, "reconcile.successor.run.id"), successor.runId().value(), "后继运行标识");
        assertEquals(runId, successor.resumeFromRunId(), "后继运行原运行");
        assertEquals(Long.parseLong(required(relations, "reconcile.successor.resume_seq")), successor.resumeSeq(),
                "后继运行续跑游标");
        assertEquals(RunStatus.valueOf(required(relations, "reconcile.successor.status")), successor.status(),
                "后继运行状态");
        checks += 4;
        checks += verifyEntries(store, new SessionId(required(relations, "reconcile.session.id")), 5L,
                required(relations, "reconcile.successor.entries"), "后继运行条目");
        return checks;
    }

    private static int verifyQuota(DataSource dataSource, String prefix, Map<String, String> relations)
            throws SQLException {
        Instant periodStart = LocalDateTime.of(2026, 12, 1, 0, 0)
                .atZone(ZoneId.systemDefault()).toInstant();
        JdbcQuotaStore quota = new JdbcQuotaStore(dataSource, prefix);
        QuotaUsage usage = quota.usage(required(relations, "quota.usage.scope"), periodStart)
                .orElseThrow(() -> new IllegalStateException("读不到配额用量"));
        assertEquals(required(relations, "quota.usage.caller"), usage.callerRef(), "配额调用者");
        assertEquals(Integer.parseInt(required(relations, "quota.usage.runs")), usage.runs(), "配额运行次数");
        assertEquals(Long.parseLong(required(relations, "quota.usage.tokens")), usage.tokens(), "配额 token");
        String expectedPeriod = required(relations, "quota.usage.period_start");
        assertEquals(expectedPeriod, queryDateTime(dataSource,
                "SELECT period_start FROM " + prefix + "_quota_usage WHERE scope_ref = 'tenant-a'"), "配额周期起点");
        List<String> ids = new ArrayList<>();
        List<String> tokens = new ArrayList<>();
        String sql = "SELECT reservation_id, reserved_tokens FROM " + prefix
                + "_quota_lease ORDER BY reservation_id";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet result = statement.executeQuery()) {
            while (result.next()) {
                ids.add(result.getString(1));
                tokens.add(String.valueOf(result.getLong(2)));
            }
        }
        assertEquals(required(relations, "quota.lease.ids"), String.join(",", ids), "配额预占凭据");
        assertEquals(required(relations, "quota.lease.tokens"), String.join(",", tokens), "配额预占 token");
        return 6;
    }

    private static int verifyReplay(DataSource dataSource, JsonCodec codec, String prefix,
            Map<String, String> relations) throws SQLException {
        ReplayReportStore reports = new JdbcReplayReportStore(dataSource, prefix, codec);
        String replayRunId = required(relations, "replay.winner.replay_run");
        ReplayReport stored = reports.findByReplayRunId(new RunId(replayRunId))
                .orElseThrow(() -> new IllegalStateException("读不到回放报告：" + replayRunId));
        assertEquals(required(relations, "replay.original_run"), stored.originalRunId().value(), "回放原运行");
        assertEquals(ReplayMode.valueOf(required(relations, "replay.winner.mode")), stored.mode(), "回放模式");
        assertEquals(RunStatus.valueOf(required(relations, "replay.winner.status")), stored.status(), "回放状态");
        assertEquals(Boolean.parseBoolean(required(relations, "replay.winner.entries_match")), stored.entriesMatch(),
                "回放条目匹配");
        String key = required(relations, "replay.winner.idempotency_key");
        ReplayReport byKey = reports.findByIdempotencyKey(key)
                .orElseThrow(() -> new IllegalStateException("按幂等键读不到回放报告"));
        assertEquals(replayRunId, byKey.replayRunId().value(), "幂等键赢家");
        ReplayReport loser = new ReplayReport(stored.originalRunId(), new RunId("replay-9002"),
                new SessionId("replay-session-9002"), ReplayMode.FULL, RunStatus.COMPLETED, FinishCause.GOAL_REACHED,
                stored.usage(), true, true, true, List.of(), List.of(), 0L, null);
        ReplayReport winner = reports.save(loser, key);
        assertEquals(replayRunId, winner.replayRunId().value(), "同键写入应返回先写入的赢家");
        int count = queryInt(dataSource, "SELECT COUNT(*) FROM " + prefix + "_replay_report WHERE idempotency_key = '"
                + key + "'");
        assertEquals(1, count, "同键只保留一份报告");
        return 7;
    }

    /**
     * 计算指定前缀下除模式版本表外全部表的稳定摘要。
     *
     * @param dataSource 数据源
     * @param prefix     表前缀
     * @return 十六进制 SHA-256
     * @throws Exception 数据库读写失败
     */
    private static String digest(DataSource dataSource, String prefix) throws Exception {
        StringBuilder content = new StringBuilder();
        for (String suffix : TABLE_SUFFIXES) {
            if (DIGEST_EXCLUDED_TABLE.equals(suffix)) {
                continue;
            }
            String table = prefix + "_" + suffix;
            List<String> rows = new ArrayList<>();
            try (Connection connection = dataSource.getConnection();
                    Statement statement = connection.createStatement();
                    ResultSet result = statement.executeQuery("SELECT * FROM " + table)) {
                ResultSetMetaData meta = result.getMetaData();
                int columns = meta.getColumnCount();
                while (result.next()) {
                    StringBuilder row = new StringBuilder();
                    for (int index = 1; index <= columns; index++) {
                        if (index > 1) {
                            row.append('|');
                        }
                        row.append(meta.getColumnLabel(index)).append('=').append(result.getString(index));
                    }
                    rows.add(row.toString());
                }
            }
            rows.sort(String::compareTo);
            content.append(table).append('\n');
            for (String row : rows) {
                content.append(row).append('\n');
            }
        }
        return sha256(content.toString());
    }

    private static void dropTables(DataSource dataSource, String prefix) throws SQLException {
        List<String> reversed = new ArrayList<>(TABLE_SUFFIXES);
        java.util.Collections.reverse(reversed);
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            for (String suffix : reversed) {
                statement.execute("DROP TABLE IF EXISTS " + prefix + "_" + suffix);
            }
        }
    }

    private static void runScript(DataSource dataSource, Path script, String prefix) throws Exception {
        String content = Files.readString(script, StandardCharsets.UTF_8).replace("${prefix}", prefix);
        StringBuilder withoutComments = new StringBuilder(content.length());
        for (String line : content.split("\n", -1)) {
            if (!line.stripLeading().startsWith("--")) {
                withoutComments.append(line).append('\n');
            }
        }
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            for (String part : withoutComments.toString().split(";")) {
                if (!part.isBlank()) {
                    statement.execute(part.strip());
                }
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("执行 SQL 脚本失败：" + script.getFileName(), exception);
        }
    }

    private static Map<String, String> readRelations(Path expected) throws IOException {
        Map<String, String> relations = new LinkedHashMap<>();
        for (String raw : Files.readAllLines(expected, StandardCharsets.UTF_8)) {
            String line = raw.strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            int separator = line.indexOf('=');
            if (separator <= 0) {
                throw new IllegalArgumentException("预期关系行不是 key=value 格式：" + line);
            }
            relations.put(line.substring(0, separator).strip(), line.substring(separator + 1).strip());
        }
        return relations;
    }

    private static int queryInt(DataSource dataSource, String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet result = statement.executeQuery()) {
            if (!result.next()) {
                throw new IllegalStateException("查询没有结果");
            }
            return result.getInt(1);
        }
    }

    private static String queryDateTime(DataSource dataSource, String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet result = statement.executeQuery()) {
            if (!result.next()) {
                throw new IllegalStateException("查询没有结果");
            }
            LocalDateTime value = result.getObject(1, LocalDateTime.class);
            return value == null ? null : DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").format(value);
        }
    }

    private static Map<String, String> parseArguments(String[] args) {
        Map<String, String> options = new TreeMap<>();
        for (int index = 0; index < args.length; index++) {
            String argument = args[index];
            if (!argument.startsWith("--")) {
                throw new IllegalArgumentException("无法识别的参数：" + argument);
            }
            String key = argument.substring(2);
            if (index + 1 >= args.length) {
                throw new IllegalArgumentException("参数缺少值：" + argument);
            }
            options.put(key, args[++index]);
        }
        return options;
    }

    private static String required(Map<String, String> options, String key) {
        String value = options.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("缺少参数：" + key);
        }
        return value;
    }

    private static void loadDriver(String dialect) throws ClassNotFoundException {
        if ("mysql".equals(dialect)) {
            Class.forName("com.mysql.cj.jdbc.Driver");
        } else if ("postgresql".equals(dialect)) {
            Class.forName("org.postgresql.Driver");
        } else {
            throw new IllegalArgumentException("不认识的方言：" + dialect + "，可选 mysql 或 postgresql");
        }
    }

    private static void assertEquals(Object expected, Object actual, String label) {
        if (!Objects.equals(expected, actual)) {
            throw new IllegalStateException("校验失败：" + label + "，预期 " + expected + "，实际 " + actual);
        }
    }

    private static String sha256(String text) throws NoSuchAlgorithmException {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
        StringBuilder hex = new StringBuilder(digest.length * 2);
        for (byte value : digest) {
            hex.append(String.format("%02x", value));
        }
        return hex.toString();
    }

    /**
     * 极简数据源：只用 JDBC 驱动建立连接，不提供连接池。
     *
     * @author liushuo
     * @date 2026/12/26
     */
    static final class SimpleDataSource implements DataSource {

        private final String url;

        private final String user;

        private final String password;

        SimpleDataSource(String url, String user, String password) {
            this.url = url;
            this.user = user;
            this.password = password;
        }

        @Override
        public Connection getConnection() throws SQLException {
            return java.sql.DriverManager.getConnection(url, user, password);
        }

        @Override
        public Connection getConnection(String username, String secret) throws SQLException {
            return java.sql.DriverManager.getConnection(url, username, secret);
        }

        @Override
        public PrintWriter getLogWriter() {
            return null;
        }

        @Override
        public void setLogWriter(PrintWriter out) {
        }

        @Override
        public void setLoginTimeout(int seconds) {
        }

        @Override
        public int getLoginTimeout() {
            return 0;
        }

        @Override
        public Logger getParentLogger() {
            return LOGGER;
        }

        @Override
        public <T> T unwrap(Class<T> iface) throws SQLException {
            throw new SQLException("不支持 unwrap");
        }

        @Override
        public boolean isWrapperFor(Class<?> iface) {
            return false;
        }
    }
}
