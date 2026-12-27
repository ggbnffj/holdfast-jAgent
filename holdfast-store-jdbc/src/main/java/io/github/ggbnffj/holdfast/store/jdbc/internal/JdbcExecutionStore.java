package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.BlobRecord;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.QuotaBindingState;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ReconciliationRecord;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunInputRecord;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.RunWaitRecord;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.SignalDelivery;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.port.TaskRecord;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 执行存储的 JDBC 适配：会话、运行、条目与执行权落到关系数据库。
 *
 * 职责说明：
 * 每次提交都用一个独立连接、一个事务：第一句是带持有者令牌与租约条件的更新并顺带续租，影响行数为 0 就整批回滚，
 * 返回 false；随后的写入按顺序执行，任何一句失败也整批回滚。获取执行权、续租、释放都是对会话行的带条件更新，
 * 租约边界全部由数据库当前时间计算。适配器不加入调用线程上由宿主事务管理器开启的事务。
 *
 * 约束说明：
 * 只支持 MySQL 8 与 PostgreSQL；表前缀来自配置并经过严格校验，直接参与拼 SQL。
 * 连接获取与提交之前的瞬时错误按背压做有限重试；其余 SQLException 都转成 StorageException，
 * 提交途中断连这种结果未知的情况同样如此，调用方只需处理一种运行时异常。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class JdbcExecutionStore implements ExecutionStore {

    /** 条目结构版本，一期只有 1。 */
    private static final int ENTRY_SCHEMA_VERSION = 1;

    /** 还没跑过回合的运行，回合数为 0。 */
    private static final int NO_TURNS = 0;

    /** 条目列表的初始容量。 */
    private static final int ENTRY_CAPACITY = 16;

    /** 台账列表的初始容量。 */
    private static final int TOOL_CALL_CAPACITY = 8;

    /** 微秒换算。 */
    private static final long NANOS_PER_MICRO = 1_000L;

    /** 建连失败。 */
    private static final String CONNECTION_FAILED = "打开数据库连接失败";

    /** 创建会话失败。 */
    private static final String CREATE_SESSION_FAILED = "创建会话失败";

    /** 受理失败。 */
    private static final String ADMIT_FAILED = "受理运行失败";

    /** 幂等键冲突但找不到已有运行。 */
    private static final String ADMIT_LOST = "受理运行失败：幂等键冲突但找不到已有的运行";

    /** 会话不存在。 */
    private static final String SESSION_ABSENT = "会话不存在：";

    /** 读会话失败。 */
    private static final String READ_SESSION_FAILED = "读取会话失败";

    /** 读运行失败。 */
    private static final String READ_RUN_FAILED = "读取运行失败";

    /** 读运行上暂存的生成中文本失败。 */
    private static final String READ_PROGRESS_FAILED = "读取运行上暂存的生成中文本失败";

    /** 读排队运行失败。 */
    private static final String READ_QUEUE_FAILED = "读取排队中的运行失败";

    /** 读取过期租约失败。 */
    private static final String READ_EXPIRED_FAILED = "读取过期租约失败";

    /** 读取条目结构版本失败。 */
    private static final String READ_ENTRY_SCHEMA_FAILED = "读取条目结构版本失败";

    /** 取执行权失败。 */
    private static final String ACQUIRE_FAILED = "获取执行权失败";

    /** 心跳续租执行失败。 */
    private static final String RENEW_FAILED = "续租执行权失败";

    /** 提交失败。 */
    private static final String COMMIT_FAILED = "过闸提交失败，整批写入已经回滚";

    /** 读条目失败。 */
    private static final String READ_ENTRIES_FAILED = "读取条目失败";

    /** 追加台账行失败。 */
    private static final String APPEND_TOOL_CALL_FAILED = "追加工具台账行失败";

    /** 放行台账行失败。 */
    private static final String PERMIT_TOOL_CALL_FAILED = "放行工具台账行失败，整批回滚";

    /** 结束台账行失败。 */
    private static final String FINISH_TOOL_CALL_FAILED = "结束工具台账行失败，整批回滚";

    /** 读台账失败。 */
    private static final String READ_TOOL_CALLS_FAILED = "读取工具台账失败";

    /** 登记取消请求失败。 */
    private static final String REQUEST_CANCEL_FAILED = "登记取消请求失败";

    /** 读取消请求失败。 */
    private static final String READ_CANCEL_FAILED = "读取取消请求失败";

    /** 写收件箱失败。 */
    private static final String APPEND_INPUT_FAILED = "写入收件箱失败";

    /** 读收件箱失败。 */
    private static final String READ_INPUT_FAILED = "读取收件箱失败";

    /** 取走收件箱行失败。 */
    private static final String CONSUME_INPUT_FAILED = "取走收件箱行失败，整批回滚";

    /** 保存配置快照失败。 */
    private static final String SAVE_CONFIG_FAILED = "保存配置快照失败";

    /** 读取配置快照失败。 */
    private static final String READ_CONFIG_FAILED = "读取配置快照失败";

    /** 配置快照的内容与主键不一致。 */
    private static final String CONFIG_MISMATCH = "配置快照的内容与主键不一致：";

    /** 取消排队中的运行失败。 */
    private static final String CANCEL_QUEUED_FAILED = "取消排队中的运行失败";

    /** 丢弃刚受理的排队运行失败。 */
    private static final String DISCARD_QUEUED_FAILED = "丢弃刚受理的排队运行失败";

    /** 确认配额绑定失败。 */
    private static final String QUOTA_BIND_FAILED = "确认配额绑定失败";

    /** 清除配额等待绑定态失败。 */
    private static final String QUOTA_CLEAR_FAILED = "清除配额等待绑定态失败";

    /** 读取等待配额绑定的运行失败。 */
    private static final String READ_PENDING_QUOTA_FAILED = "读取等待配额绑定的运行失败";

    /** 收口无法建立配额绑定的运行失败。 */
    private static final String CLOSE_UNBOUND_FAILED = "收口无法建立配额绑定的运行失败";

    /** 取消挂起中的运行失败。 */
    private static final String CANCEL_WAITING_FAILED = "取消挂起中的运行失败";

    /** 回滚失败。 */
    private static final String ROLLBACK_FAILED = "回滚失败";

    /** 瞬时错误的总尝试次数。 */
    private static final int RETRY_ATTEMPTS = 3;

    /** 第几次重试之前的等待基数，毫秒。 */
    private static final long RETRY_BACKOFF_MILLIS = 20L;

    /** MySQL 锁等待超时的错误码。 */
    private static final int MYSQL_LOCK_WAIT_TIMEOUT = 1205;

    /** MySQL 死锁的错误码。 */
    private static final int MYSQL_DEADLOCK = 1213;

    /** 等待重试时被中断。 */
    private static final String RETRY_INTERRUPTED = "等待存储重试时被中断";

    /** 数据源。 */
    private final DataSource dataSource;

    /** JSON 编解码端口。 */
    private final JsonCodec codec;

    /** SQL 方言。 */
    private final SqlDialect dialect;

    /** 会话表名。 */
    private final String sessionTable;

    /** 运行表名。 */
    private final String runTable;

    /** 条目表名。 */
    private final String entryTable;

    /** 工具台账表名。 */
    private final String toolCallTable;

    /** 收件箱表名。 */
    private final String runInputTable;

    /** 配置快照表名。 */
    private final String configTable;

    /** 任务表名。 */
    private final String taskTable;

    /** 等待表名。 */
    private final String waitTable;

    /** 信号收件箱表名。 */
    private final String signalTable;

    /** 审批表名。 */
    private final String approvalTable;

    /** 对账表名。 */
    private final String reconciliationTable;

    /** 运行尝试表名。 */
    private final String attemptTable;

    /** 配额用量表名。 */
    private final String quotaTable;

    /** 大对象表名。 */
    private final String blobTable;

    /**
     * 用数据源、JSON 编解码器与配置构造，构造时校验模式版本。
     *
     * @param dataSource 数据源
     * @param codec      JSON 编解码器
     * @param config     存储配置
     * @throws IllegalStateException 连不上数据库，或模式版本不可用
     */
    public JdbcExecutionStore(DataSource dataSource, JsonCodec codec, JdbcStoreConfig config) {
        this.dataSource = dataSource;
        this.codec = codec;
        this.sessionTable = config.tablePrefix() + "_session";
        this.runTable = config.tablePrefix() + "_run";
        this.entryTable = config.tablePrefix() + "_entry";
        this.toolCallTable = config.tablePrefix() + "_tool_call";
        this.runInputTable = config.tablePrefix() + "_run_input";
        this.configTable = config.tablePrefix() + "_config_version";
        this.taskTable = config.tablePrefix() + "_task";
        this.waitTable = config.tablePrefix() + "_run_wait";
        this.signalTable = config.tablePrefix() + "_run_signal";
        this.approvalTable = config.tablePrefix() + "_approval";
        this.reconciliationTable = config.tablePrefix() + "_reconciliation";
        this.attemptTable = config.tablePrefix() + "_run_attempt";
        this.quotaTable = config.tablePrefix() + "_quota_usage";
        this.blobTable = config.tablePrefix() + "_blob";
        this.dialect = detectDialect(dataSource);
        new JdbcSchema(dataSource, config, dialect).verify();
    }

    /**
     * 创建一个会话。
     *
     * @param agentKey  会话归属的智能体
     * @param ownerRef  归属引用
     * @param createdAt 创建时间
     * @return 带标识的会话记录
     */
    @Override
    public SessionRecord createSession(String agentKey, String ownerRef, Instant createdAt) {
        String sql = "INSERT INTO " + sessionTable + " (agent_key, owner_ref, created_at) VALUES (?, ?, ?)";
        try (Connection connection = openForWrite();
                PreparedStatement statement = connection.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS)) {
            statement.setString(1, agentKey);
            statement.setString(2, ownerRef);
            statement.setObject(3, local(createdAt));
            statement.executeUpdate();
            try (ResultSet keys = statement.getGeneratedKeys()) {
                if (!keys.next()) {
                    throw new IllegalStateException(CREATE_SESSION_FAILED + "：数据库没有返回标识");
                }
                return new SessionRecord(new SessionId(Long.toString(keys.getLong(1))), agentKey, ownerRef,
                        createdAt);
            }
        } catch (SQLException exception) {
            throw new StorageException(CREATE_SESSION_FAILED, exception);
        }
    }

    /**
     * 受理一个运行：锁住会话行后按幂等键查重、按排队上限裁定，再写入排队中的运行记录。
     * 锁会话行让同一会话的并发受理串行，排队计数与插入之间不会插队。接口说明见执行存储端口。
     */
    @Override
    public AdmissionResult admitRun(SessionId sessionId, RunDraft draft, int queueLimit) {
        if (queueLimit < 0) {
            throw new IllegalArgumentException("队列上限不能为负数，实际是 " + queueLimit);
        }
        IdempotencyKey key = draft.requestId() == null
                ? null : IdempotencyKey.of(draft.callerRef(), draft.requestId());
        return withTransientRetry(ADMIT_FAILED, () -> admitOnce(sessionId, draft, queueLimit, key));
    }

    /**
     * 受理的一次事务尝试：锁住会话行后查重、裁定并写入。提交之前的瞬时错误回滚后重新抛出，交给外层重试；
     * 已经发出提交之后的错误不再重试，按存储失败报告。
     *
     * @param sessionId  所属会话
     * @param draft      受理内容
     * @param queueLimit 每会话排队运行数上限
     * @param key        幂等键，没有时为空
     * @return 受理结论
     * @throws SQLException 提交之前的瞬时错误
     */
    private AdmissionResult admitOnce(SessionId sessionId, RunDraft draft, int queueLimit, IdempotencyKey key)
            throws SQLException {
        try (Connection connection = openConnection()) {
            connection.setAutoCommit(false);
            try {
                Boolean leaseActive = lockSessionLease(connection, sessionId);
                if (leaseActive == null) {
                    connection.rollback();
                    throw new IllegalArgumentException(SESSION_ABSENT + sessionId.value());
                }
                if (key != null) {
                    RunRecord existing = runByIdempotencyKey(connection, key);
                    if (existing != null) {
                        if (!sameContent(existing, draft)) {
                            connection.rollback();
                            return AdmissionResult.conflict(existing);
                        }
                        int position = queuedPosition(connection, existing);
                        connection.rollback();
                        return AdmissionResult.existing(existing, position);
                    }
                }
                int queued = queuedCount(connection, sessionId);
                if ((leaseActive || queued > 0) && queued >= queueLimit) {
                    connection.rollback();
                    return AdmissionResult.queueFull();
                }
                RunRecord created = insertRun(connection, sessionId, draft);
                try {
                    connection.commit();
                } catch (SQLException exception) {
                    throw new StorageException(ADMIT_FAILED, exception);
                }
                return AdmissionResult.created(created, queued);
            } catch (SQLException exception) {
                rollback(connection, exception);
                if (isDuplicateKey(exception) && key != null) {
                    return resolveExisting(sessionId, draft, key);
                }
                throw exception;
            } catch (RuntimeException exception) {
                rollback(connection, exception);
                if (exception instanceof IllegalArgumentException invalid) {
                    throw invalid;
                }
                if (exception instanceof StorageException storage) {
                    throw storage;
                }
                throw new IllegalStateException(ADMIT_FAILED, exception);
            } finally {
                restoreAutoCommit(connection);
            }
        }
    }

    /**
     * 取排队中的运行，按受理顺序，跨会话。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> queuedRuns(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        String sql = "SELECT " + runColumns() + " FROM " + runTable
                + " WHERE status = ? AND quota_bind_state <> ? ORDER BY created_at, id LIMIT ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, RunStatus.QUEUED.name());
            statement.setString(2, QuotaBindingState.PENDING.name());
            statement.setInt(3, limit);
            try (ResultSet result = statement.executeQuery()) {
                List<RunRecord> queued = new ArrayList<>(limit);
                while (result.next()) {
                    queued.add(run(result));
                }
                return queued;
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_QUEUE_FAILED, exception);
        }
    }

    /**
     * 取租约已经过期的会话，按到期时间升序。接口说明见执行存储端口。
     */
    @Override
    public List<ExpiredLease> expiredLeases(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        String sql = "SELECT id, active_run_id, lease_until FROM " + sessionTable
                + " WHERE active_run_id IS NOT NULL AND lease_until IS NOT NULL AND lease_until < " + dialect.now()
                + " ORDER BY lease_until LIMIT ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, limit);
            try (ResultSet result = statement.executeQuery()) {
                List<ExpiredLease> expired = new ArrayList<>(limit);
                while (result.next()) {
                    expired.add(new ExpiredLease(new SessionId(Long.toString(result.getLong("id"))),
                            new RunId(Long.toString(result.getLong("active_run_id"))),
                            instant(result, "lease_until")));
                }
                return expired;
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_EXPIRED_FAILED, exception);
        }
    }

    /**
     * 会话里全部条目的结构版本都不高于当前适配器支持的版本时返回 true。接口说明见执行存储端口。
     */
    @Override
    public boolean entriesCompatible(SessionId sessionId) {
        String sql = "SELECT MAX(schema_version) FROM " + entryTable + " WHERE session_id = ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(sessionId));
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return true;
                }
                int version = result.getInt(1);
                return result.wasNull() || version <= ENTRY_SCHEMA_VERSION;
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_ENTRY_SCHEMA_FAILED, exception);
        }
    }

    /**
     * 按幂等键读已经受理的运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> findRun(IdempotencyKey key) {
        try (Connection connection = openConnection()) {
            return Optional.ofNullable(runByIdempotencyKey(connection, key));
        } catch (SQLException exception) {
            throw new StorageException(READ_RUN_FAILED, exception);
        }
    }

    /**
     * JDBC 适配器具备配额绑定确认能力：运行行保存临时预占凭据与绑定态，等待绑定的运行不参与调度、巡检与接管。
     *
     * @return 总是为 true
     */
    @Override
    public boolean supportsQuotaBinding() {
        return true;
    }

    /**
     * 按受理时关联的临时配额预占凭据查运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> runByQuotaReservation(String reservationId) {
        Objects.requireNonNull(reservationId, "预占凭据不能为空");
        String sql = "SELECT " + runColumns() + " FROM " + runTable + " WHERE quota_reservation_id = ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, reservationId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(run(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_RUN_FAILED, exception);
        }
    }

    /**
     * 把等待绑定的运行确认为已绑定。接口说明见执行存储端口。
     */
    @Override
    public boolean markQuotaBound(RunId runId) {
        Long id = numeric(runId.value());
        if (id == null) {
            return false;
        }
        return withTransientRetry(QUOTA_BIND_FAILED, () -> {
            try (Connection connection = openForWrite()) {
                String sql = "UPDATE " + runTable + " SET quota_bind_state = ? WHERE id = ? AND quota_bind_state = ?";
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setString(1, QuotaBindingState.BOUND.name());
                    statement.setLong(2, id);
                    statement.setString(3, QuotaBindingState.PENDING.name());
                    if (statement.executeUpdate() == 1) {
                        return true;
                    }
                }
                return quotaBindingState(connection, id) == QuotaBindingState.BOUND;
            }
        });
    }

    /**
     * 显式放行没有配额预占的运行：清掉等待绑定态与临时凭据。接口说明见执行存储端口。
     */
    @Override
    public boolean clearQuotaBinding(RunId runId) {
        Long id = numeric(runId.value());
        if (id == null) {
            return false;
        }
        return withTransientRetry(QUOTA_CLEAR_FAILED, () -> {
            try (Connection connection = openForWrite()) {
                String sql = "UPDATE " + runTable + " SET quota_bind_state = ?, quota_reservation_id = NULL"
                        + " WHERE id = ? AND quota_bind_state = ?";
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setString(1, QuotaBindingState.NONE.name());
                    statement.setLong(2, id);
                    statement.setString(3, QuotaBindingState.PENDING.name());
                    if (statement.executeUpdate() == 1) {
                        return true;
                    }
                }
                return quotaBindingState(connection, id) == QuotaBindingState.NONE;
            }
        });
    }

    /**
     * 列出等待配额绑定的运行，按受理时间与运行标识升序，最多 limit 条。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> runsPendingQuotaBinding(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        String sql = "SELECT " + runColumns() + " FROM " + runTable
                + " WHERE quota_bind_state = ? ORDER BY created_at, id LIMIT ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, QuotaBindingState.PENDING.name());
            statement.setInt(2, limit);
            try (ResultSet result = statement.executeQuery()) {
                List<RunRecord> pending = new ArrayList<>(Math.min(limit, ENTRY_CAPACITY));
                while (result.next()) {
                    pending.add(run(result));
                }
                return pending;
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_PENDING_QUOTA_FAILED, exception);
        }
    }

    /**
     * 收口一个无法建立配额绑定的等待绑定运行：锁住运行行，确认仍在排队、仍为等待绑定、没有条目、没有持有者，
     * 再按是否登记过取消请求写入已取消或配额绑定失败，并清掉等待绑定态与临时预占凭据。接口说明见执行存储端口。
     */
    @Override
    public boolean closeUnboundQuotaRun(RunId runId, Instant finishedAt) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(finishedAt, "结束时间不能为空");
        Long id = numeric(runId.value());
        if (id == null) {
            return false;
        }
        return withTransientRetry(CLOSE_UNBOUND_FAILED, () -> closeUnboundOnce(id, finishedAt));
    }

    /**
     * 收口等待绑定运行的一次事务尝试。提交之前的瞬时错误回滚后重新抛出，交给外层重试；
     * 已经发出提交之后的错误不再重试，按存储失败报告。
     *
     * @param id         运行主键
     * @param finishedAt 结束时间
     * @return 本次调用把运行安全收口时为 true
     * @throws SQLException 提交之前的瞬时错误
     */
    private boolean closeUnboundOnce(long id, Instant finishedAt) throws SQLException {
        try (Connection connection = openConnection()) {
            connection.setAutoCommit(false);
            try {
                String select = "SELECT session_id, status, quota_bind_state, cancel_requested_at FROM " + runTable
                        + " WHERE id = ? FOR UPDATE";
                long sessionId;
                boolean cancelled;
                try (PreparedStatement statement = connection.prepareStatement(select)) {
                    statement.setLong(1, id);
                    try (ResultSet result = statement.executeQuery()) {
                        if (!result.next()) {
                            connection.rollback();
                            return false;
                        }
                        boolean closable = RunStatus.QUEUED.name().equals(result.getString("status"))
                                && QuotaBindingState.PENDING.name().equals(result.getString("quota_bind_state"));
                        if (!closable) {
                            connection.rollback();
                            return false;
                        }
                        sessionId = result.getLong("session_id");
                        cancelled = result.getObject("cancel_requested_at") != null;
                    }
                }
                if (executionRightHeld(connection, sessionId, id) || runHasEntries(connection, id)) {
                    connection.rollback();
                    return false;
                }
                RunStatus terminal = cancelled ? RunStatus.CANCELLED : RunStatus.FAILED;
                FinishCause cause = cancelled ? FinishCause.CANCELLED : FinishCause.QUOTA_BINDING_FAILED;
                String sql = "UPDATE " + runTable + " SET status = ?, finish_cause = ?, finished_at = ?,"
                        + " quota_bind_state = ?, quota_reservation_id = NULL WHERE id = ? AND status = ?"
                        + " AND quota_bind_state = ?";
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setString(1, terminal.name());
                    statement.setString(2, cause.name());
                    statement.setObject(3, local(finishedAt));
                    statement.setString(4, QuotaBindingState.NONE.name());
                    statement.setLong(5, id);
                    statement.setString(6, RunStatus.QUEUED.name());
                    statement.setString(7, QuotaBindingState.PENDING.name());
                    if (statement.executeUpdate() != 1) {
                        connection.rollback();
                        return false;
                    }
                }
                try {
                    connection.commit();
                } catch (SQLException exception) {
                    throw new StorageException(CLOSE_UNBOUND_FAILED, exception);
                }
                return true;
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            } catch (RuntimeException exception) {
                rollback(connection, exception);
                if (exception instanceof StorageException storage) {
                    throw storage;
                }
                throw new IllegalStateException(CLOSE_UNBOUND_FAILED, exception);
            } finally {
                restoreAutoCommit(connection);
            }
        }
    }

    /**
     * 读一条运行当前的配额绑定态。
     *
     * @param connection 数据库连接
     * @param id         运行主键
     * @return 绑定态，运行不存在时为空
     * @throws SQLException 读取失败
     */
    private QuotaBindingState quotaBindingState(Connection connection, long id) throws SQLException {
        String sql = "SELECT quota_bind_state FROM " + runTable + " WHERE id = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? QuotaBindingState.valueOf(result.getString("quota_bind_state")) : null;
            }
        }
    }

    /**
     * 一个运行前面还有几个排队中的运行。接口说明见执行存储端口。
     */
    @Override
    public int queuedPosition(RunId runId) {
        RunRecord run = run(runId).orElse(null);
        if (run == null) {
            return 0;
        }
        try (Connection connection = openConnection()) {
            return queuedPosition(connection, run);
        } catch (SQLException exception) {
            throw new StorageException(READ_QUEUE_FAILED, exception);
        }
    }

    /**
     * 会话当前握有执行权的运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> activeRun(SessionId sessionId) {
        String sql = "SELECT r.* FROM " + sessionTable + " s JOIN " + runTable + " r ON r.id = s.active_run_id"
                + " WHERE s.id = ? AND s.lease_until >= " + dialect.now() + " AND r.status NOT IN (?, ?, ?)";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(sessionId));
            statement.setString(2, RunStatus.COMPLETED.name());
            statement.setString(3, RunStatus.FAILED.name());
            statement.setString(4, RunStatus.CANCELLED.name());
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(run(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_RUN_FAILED, exception);
        }
    }

    /**
     * 往运行的收件箱追加一条输入；运行已经结束或不存在时不写入。接口说明见执行存储端口。
     */
    @Override
    public boolean appendRunInput(RunId runId, String text, Instant createdAt) {
        String sql = "INSERT INTO " + runInputTable + " (run_id, payload, created_at)"
                + " SELECT ?, ?, ? FROM " + runTable + " WHERE id = ? AND status NOT IN (?, ?, ?, ?)";
        try (Connection connection = openForWrite();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(runId));
            statement.setString(2, text);
            statement.setObject(3, local(createdAt));
            statement.setLong(4, requiredId(runId));
            statement.setString(5, RunStatus.FINISHING.name());
            statement.setString(6, RunStatus.COMPLETED.name());
            statement.setString(7, RunStatus.FAILED.name());
            statement.setString(8, RunStatus.CANCELLED.name());
            return statement.executeUpdate() == 1;
        } catch (SQLException exception) {
            throw new StorageException(APPEND_INPUT_FAILED, exception);
        }
    }

    /**
     * 读运行收件箱里还没被取走的输入。接口说明见执行存储端口。
     */
    @Override
    public List<RunInputRecord> unconsumedRunInputs(RunId runId) {
        String sql = "SELECT id, payload FROM " + runInputTable
                + " WHERE run_id = ? AND consumed_at IS NULL ORDER BY id";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(runId));
            try (ResultSet result = statement.executeQuery()) {
                List<RunInputRecord> inputs = new ArrayList<>(ENTRY_CAPACITY);
                while (result.next()) {
                    inputs.add(new RunInputRecord(result.getLong("id"), result.getString("payload")));
                }
                return inputs;
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_INPUT_FAILED, exception);
        }
    }

    /**
     * 取走收件箱里的若干行：标记已消费并记下落成的条目顺序号，行不存在或已经取走时整批回滚。
     *
     * @param connection 提交用的连接
     * @param runId      提交者的运行
     * @param consume    取走写入
     * @throws SQLException 执行失败
     */
    private void consumeInputs(Connection connection, RunId runId, ConsumeRunInputs consume) throws SQLException {
        String sql = "UPDATE " + runInputTable + " SET consumed_at = " + dialect.now() + ", consumed_seq = ?"
                + " WHERE id = ? AND run_id = ? AND consumed_at IS NULL";
        for (Long inputId : consume.inputIds()) {
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setLong(1, consume.consumedSeq());
                statement.setLong(2, inputId);
                statement.setLong(3, requiredId(runId));
                if (statement.executeUpdate() != 1) {
                    throw new IllegalStateException(CONSUME_INPUT_FAILED);
                }
            }
        }
    }

    /**
     * 锁住会话行并读出租约是否有效；会话不存在时返回空。
     *
     * @param connection 事务连接
     * @param sessionId  会话标识
     * @return 租约是否有效，会话不存在时为空
     * @throws SQLException 执行失败
     */
    private Boolean lockSessionLease(Connection connection, SessionId sessionId) throws SQLException {
        String sql = "SELECT COALESCE(lease_until >= " + dialect.now() + ", FALSE) AS lease_active FROM "
                + sessionTable + " WHERE id = ? FOR UPDATE";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(sessionId));
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getBoolean("lease_active") : null;
            }
        }
    }

    /**
     * 按幂等键读已有的运行，不存在时返回空。
     *
     * @param connection 事务连接
     * @param key        幂等键
     * @return 运行记录，不存在时为空
     * @throws SQLException 执行失败
     */
    private RunRecord runByIdempotencyKey(Connection connection, IdempotencyKey key) throws SQLException {
        String sql = "SELECT " + runColumns() + " FROM " + runTable
                + " WHERE caller_ref = ? AND request_id = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, key.callerRef());
            statement.setString(2, key.requestId());
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? run(result) : null;
            }
        }
    }

    /**
     * 幂等键命中时比较受理内容：用户输入与作用域必须一致。一次性运行每次建私有会话，会话不参与比较。
     *
     * @param existing 已有的运行
     * @param draft    这次受理的内容
     * @return 内容一致时为 true
     */
    private static boolean sameContent(RunRecord existing, RunDraft draft) {
        return existing.input().equals(draft.input()) && Objects.equals(existing.scopeRef(), draft.scopeRef());
    }

    /**
     * 会话里排队中的运行数。
     *
     * @param connection 事务连接
     * @param sessionId  会话标识
     * @return 排队中的运行数
     * @throws SQLException 执行失败
     */
    private int queuedCount(Connection connection, SessionId sessionId) throws SQLException {
        String sql = "SELECT COUNT(*) FROM " + runTable + " WHERE session_id = ? AND status = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(sessionId));
            statement.setString(2, RunStatus.QUEUED.name());
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getInt(1) : 0;
            }
        }
    }

    /**
     * 一个排队中的运行前面还有几个排队中的运行。
     *
     * @param connection 事务连接
     * @param run        运行记录
     * @return 前面的排队数；不在排队中时为 0
     * @throws SQLException 执行失败
     */
    private int queuedPosition(Connection connection, RunRecord run) throws SQLException {
        if (run.status() != RunStatus.QUEUED) {
            return 0;
        }
        String sql = "SELECT COUNT(*) FROM " + runTable
                + " WHERE session_id = ? AND status = ? AND id < ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(run.sessionId()));
            statement.setString(2, RunStatus.QUEUED.name());
            statement.setLong(3, requiredId(run.runId()));
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getInt(1) : 0;
            }
        }
    }

    /**
     * 写入一条排队中的运行记录。
     *
     * @param connection 事务连接
     * @param sessionId  所属会话
     * @param draft      受理内容
     * @return 带标识的运行记录
     * @throws SQLException 执行失败
     */
    private RunRecord insertRun(Connection connection, SessionId sessionId, RunDraft draft) throws SQLException {
        String sql = "INSERT INTO " + runTable
                + " (session_id, status, caller_ref, request_id, config_hash, input_text, turn_count, token_in,"
                + " token_out, created_at, scope_ref, resume_from_run_id, resume_seq, quota_reservation_id,"
                + " quota_bind_state) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS)) {
            statement.setLong(1, requiredId(sessionId));
            statement.setString(2, RunStatus.QUEUED.name());
            statement.setString(3, draft.callerRef());
            statement.setString(4, draft.requestId());
            statement.setString(5, draft.configHash().value());
            statement.setString(6, draft.input());
            statement.setInt(7, NO_TURNS);
            statement.setInt(8, NO_TURNS);
            statement.setInt(9, NO_TURNS);
            statement.setObject(10, local(draft.createdAt()));
            statement.setString(11, draft.scopeRef());
            if (draft.resumeFromRunId() == null) {
                statement.setObject(12, null);
                statement.setObject(13, null);
            } else {
                statement.setLong(12, requiredId(draft.resumeFromRunId()));
                statement.setLong(13, draft.resumeSeq());
            }
            statement.setString(14, draft.quotaReservationId());
            statement.setString(15, draft.quotaReservationId() == null
                    ? QuotaBindingState.NONE.name() : QuotaBindingState.PENDING.name());
            statement.executeUpdate();
            try (ResultSet keys = statement.getGeneratedKeys()) {
                if (!keys.next()) {
                    throw new IllegalStateException(ADMIT_FAILED + "：数据库没有返回标识");
                }
                return new RunRecord(new RunId(Long.toString(keys.getLong(1))), sessionId, RunStatus.QUEUED,
                        draft.callerRef(), draft.requestId(), draft.configHash(), draft.input(), null, NO_TURNS,
                        NO_TURNS, Usage.NONE, draft.createdAt(), null, draft.scopeRef(), draft.resumeFromRunId(),
                        draft.resumeSeq(), draft.quotaReservationId(), draft.quotaReservationId() == null
                                ? QuotaBindingState.NONE : QuotaBindingState.PENDING);
            }
        }
    }

    /**
     * 插入撞上跨会话的幂等键并发时，换一个连接读回已有的运行并按内容给出现有或冲突。
     *
     * @param sessionId 这次受理的会话
     * @param draft     这次受理的内容
     * @param key       幂等键
     * @return 受理结果
     */
    private AdmissionResult resolveExisting(SessionId sessionId, RunDraft draft, IdempotencyKey key) {
        try (Connection connection = openConnection()) {
            RunRecord existing = runByIdempotencyKey(connection, key);
            if (existing == null) {
                throw new IllegalStateException(ADMIT_LOST);
            }
            if (!sameContent(existing, draft)) {
                return AdmissionResult.conflict(existing);
            }
            return AdmissionResult.existing(existing, queuedPosition(connection, existing));
        } catch (SQLException exception) {
            throw new StorageException(ADMIT_FAILED, exception);
        }
    }

    /**
     * 是否撞上了唯一约束。
     *
     * @param exception SQL 异常
     * @return SQLState 以 23 开头时为 true
     */
    private static boolean isDuplicateKey(SQLException exception) {
        return exception.getSQLState() != null && exception.getSQLState().startsWith("23");
    }

    /**
     * 获取执行权：一条带条件的更新，条件是会话行上没有未过期的租约。
     *
     * @param sessionId 会话标识
     * @param runId     要取得执行权的运行
     * @param token     持有者令牌
     * @param lease     租约时长
     * @return 获得执行权时为 true
     */
    @Override
    public boolean acquire(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        String sql = "UPDATE " + sessionTable + " SET active_run_id = ?, owner_token = ?, lease_until = "
                + dialect.addMicros() + " WHERE id = ? AND (lease_until IS NULL OR lease_until < " + dialect.now()
                + ") AND NOT EXISTS (SELECT 1 FROM " + runTable + " WHERE session_id = ? AND status = ?"
                + " AND id < ?) AND NOT EXISTS (SELECT 1 FROM " + runTable + " WHERE id = ? AND quota_bind_state = ?)";
        return withTransientRetry(ACQUIRE_FAILED, () -> {
            try (Connection connection = openForWrite();
                    PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setLong(1, requiredId(runId));
                statement.setString(2, token.value());
                statement.setLong(3, micros(lease));
                statement.setLong(4, requiredId(sessionId));
                statement.setLong(5, requiredId(sessionId));
                statement.setString(6, RunStatus.QUEUED.name());
                statement.setLong(7, requiredId(runId));
                statement.setLong(8, requiredId(runId));
                statement.setString(9, QuotaBindingState.PENDING.name());
                return statement.executeUpdate() == 1;
            }
        });
    }

    /**
     * 续租：一条带令牌条件的更新，只有当前运行与令牌都匹配时才把租约从数据库此刻重新起算。
     *
     * @param sessionId 会话标识
     * @param runId     持有者的运行
     * @param token     持有者令牌
     * @param lease     续租的时长
     * @return 租约仍在原持有者手里并成功延长时为 true
     */
    @Override
    public boolean renew(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        String sql = "UPDATE " + sessionTable + " SET lease_until = " + dialect.addMicros()
                + " WHERE id = ? AND active_run_id = ? AND owner_token = ?";
        return withTransientRetry(RENEW_FAILED, () -> {
            try (Connection connection = openForWrite();
                    PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setLong(1, micros(lease));
                statement.setLong(2, requiredId(sessionId));
                statement.setLong(3, requiredId(runId));
                statement.setString(4, token.value());
                return statement.executeUpdate() == 1;
            }
        });
    }

    /**
     * 过闸提交：一个连接、一个事务，第一句是过闸并续租，然后按顺序应用写入。
     *
     * 连接获取与提交之前的瞬时错误（锁等待超时、死锁、连接暂不可用）按背压做有限重试，每次重试先回滚整个事务；
     * 已经发出提交之后的错误不再重试，因为结果未知，按存储失败报告。非存储类的写入错误直接整批回滚。
     *
     * @param sessionId 会话标识
     * @param runId     提交者的运行
     * @param token     持有者令牌
     * @param lease     续租的时长
     * @param writes    按顺序应用的写入
     * @return 过闸通过并全部写入时为 true
     * @throws StorageException 存储错误，或提交结果未知
     */
    @Override
    public boolean commit(SessionId sessionId, RunId runId, HolderToken token, Duration lease, List<Write> writes) {
        for (int attempt = 1; attempt <= RETRY_ATTEMPTS; attempt++) {
            try (Connection connection = openConnection()) {
                connection.setAutoCommit(false);
                boolean committing = false;
                try {
                    if (!renew(connection, sessionId, runId, token, lease)) {
                        connection.rollback();
                        return false;
                    }
                    for (Write write : writes) {
                        if (!apply(connection, sessionId, runId, token, write)) {
                            connection.rollback();
                            return false;
                        }
                    }
                    committing = true;
                    connection.commit();
                    return true;
                } catch (SQLException exception) {
                    rollback(connection, exception);
                    if (!committing && transientError(exception) && attempt < RETRY_ATTEMPTS) {
                        pause(attempt);
                        continue;
                    }
                    throw new StorageException(COMMIT_FAILED, exception);
                } catch (RuntimeException exception) {
                    rollback(connection, exception);
                    if (exception instanceof StorageException storage) {
                        throw storage;
                    }
                    throw new IllegalStateException(COMMIT_FAILED, exception);
                } finally {
                    restoreAutoCommit(connection);
                }
            } catch (SQLException exception) {
                throw new StorageException(COMMIT_FAILED, exception);
            }
        }
        throw new StorageException(COMMIT_FAILED);
    }

    /**
     * 创建一个任务并绑定会话。接口说明见执行存储端口。
     *
     * @param sessionId  所属会话
     * @param agentKey   任务使用的智能体
     * @param callerRef  调用者标识
     * @param scopeRef   作用域引用
     * @param goal       业务目标
     * @param acceptance 验收条件
     * @param createdAt  创建时间
     * @return 带标识的任务记录
     */
    @Override
    public TaskRecord createTask(SessionId sessionId, String agentKey, String callerRef, String scopeRef,
            String goal, String acceptance, Instant createdAt) {
        if (session(sessionId).isEmpty()) {
            throw new IllegalArgumentException("会话不存在：" + sessionId.value());
        }
        String sql = "INSERT INTO " + taskTable
                + " (session_id, agent_key, caller_ref, scope_ref, goal, acceptance, created_at)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?)";
        try (Connection connection = openForWrite();
                PreparedStatement statement = connection.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS)) {
            statement.setLong(1, requiredId(sessionId));
            statement.setString(2, agentKey);
            statement.setString(3, callerRef);
            statement.setString(4, scopeRef);
            statement.setString(5, goal);
            statement.setString(6, acceptance);
            statement.setObject(7, local(createdAt));
            statement.executeUpdate();
            try (ResultSet keys = statement.getGeneratedKeys()) {
                if (!keys.next()) {
                    throw new IllegalStateException("创建任务失败：数据库没有返回标识");
                }
                return new TaskRecord(Long.toString(keys.getLong(1)), sessionId, agentKey, callerRef, scopeRef, goal,
                        acceptance, createdAt, null);
            }
        } catch (SQLException exception) {
            if (dialect.duplicateKey(exception)) {
                throw new IllegalArgumentException("会话已经绑定任务：" + sessionId.value());
            }
            throw new StorageException("创建任务失败", exception);
        }
    }

    /**
     * 按标识读任务。接口说明见执行存储端口。
     *
     * @param taskId 任务标识
     * @return 任务记录，不存在时为空
     */
    @Override
    public Optional<TaskRecord> task(String taskId) {
        Long id = numeric(taskId);
        if (id == null) {
            return Optional.empty();
        }
        String sql = "SELECT " + taskColumns() + " FROM " + taskTable + " WHERE task_id = ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(task(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException("读取任务失败", exception);
        }
    }

    /**
     * 按会话读任务。接口说明见执行存储端口。
     *
     * @param sessionId 会话标识
     * @return 任务记录，没有绑定任务时为空
     */
    @Override
    public Optional<TaskRecord> taskBySession(SessionId sessionId) {
        String sql = "SELECT " + taskColumns() + " FROM " + taskTable + " WHERE session_id = ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(sessionId));
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(task(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException("读取任务失败", exception);
        }
    }

    /**
     * 按作用域列出任务。接口说明见执行存储端口。
     */
    @Override
    public List<TaskRecord> tasks(String scopeRef, int limit) {
        if (scopeRef == null || scopeRef.isBlank()) {
            throw new IllegalArgumentException("任务查询必须带作用域引用");
        }
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        String sql = "SELECT " + taskColumns() + " FROM " + taskTable
                + " WHERE scope_ref = ? ORDER BY created_at, task_id LIMIT ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, scopeRef);
            statement.setInt(2, limit);
            try (ResultSet result = statement.executeQuery()) {
                List<TaskRecord> records = new ArrayList<>(Math.min(limit, 16));
                while (result.next()) {
                    records.add(task(result));
                }
                return records;
            }
        } catch (SQLException exception) {
            throw new StorageException("读取任务失败", exception);
        }
    }

    /**
     * 关闭任务。接口说明见执行存储端口。
     *
     * @param taskId   任务标识
     * @param closedAt 关闭时间
     * @return 本次调用首次关闭任务时为 true
     */
    @Override
    public boolean closeTask(String taskId, Instant closedAt) {
        Long id = numeric(taskId);
        if (id == null) {
            return false;
        }
        String sql = "UPDATE " + taskTable + " SET closed_at = ? WHERE task_id = ? AND closed_at IS NULL";
        return withTransientRetry("关闭任务失败", () -> {
            try (Connection connection = openForWrite();
                    PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setObject(1, local(closedAt));
                statement.setLong(2, id);
                return statement.executeUpdate() == 1;
            }
        });
    }

    /**
     * 按运行读等待记录。接口说明见执行存储端口。
     *
     * @param runId 运行标识
     * @return 等待记录，没有等待时为空
     */
    @Override
    public Optional<RunWaitRecord> runWait(RunId runId) {
        Long id = numeric(runId.value());
        if (id == null) {
            return Optional.empty();
        }
        String sql = "SELECT " + waitColumns() + " FROM " + waitTable + " WHERE run_id = ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(wait(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException("读取等待失败", exception);
        }
    }

    /**
     * 取已经到期的等待记录。接口说明见执行存储端口。
     *
     * @param now   当前时间
     * @param limit 最多取几条
     * @return 到期的等待记录
     */
    @Override
    public List<RunWaitRecord> dueRunWaits(Instant now, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        String sql = "SELECT " + waitColumns() + " FROM " + waitTable
                + " WHERE closed_at IS NULL AND run_id IN (SELECT id FROM " + runTable
                + " WHERE wake_at IS NOT NULL AND wake_at <= ?)"
                + " ORDER BY CASE WHEN deadline IS NULL THEN 1 ELSE 0 END, deadline LIMIT ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, local(now));
            statement.setInt(2, limit);
            try (ResultSet result = statement.executeQuery()) {
                List<RunWaitRecord> due = new ArrayList<>(limit);
                while (result.next()) {
                    due.add(wait(result));
                }
                return due;
            }
        } catch (SQLException exception) {
            throw new StorageException("读取到期的等待失败", exception);
        }
    }

    /**
     * 投递一个信号。接口说明见执行存储端口。
     *
     * @param runId     运行标识
     * @param signalKey 信号键
     * @param at        投递时间
     * @return 投递结论
     */
    @Override
    public SignalDelivery deliverSignal(RunId runId, String signalKey, Instant at) {
        if (signalKey == null || signalKey.isBlank()) {
            throw new IllegalArgumentException("信号键不能为空白");
        }
        Long id = numeric(runId.value());
        if (id == null) {
            return SignalDelivery.NOT_FOUND;
        }
        try (Connection connection = openConnection()) {
            connection.setAutoCommit(false);
            try {
                SignalDelivery result = deliverSignalOnce(connection, id, signalKey, at);
                if (result == SignalDelivery.NOT_FOUND) {
                    connection.rollback();
                } else {
                    connection.commit();
                }
                return result;
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            } finally {
                restoreAutoCommit(connection);
            }
        } catch (SQLException exception) {
            throw new StorageException("投递信号失败", exception);
        }
    }

    /**
     * 在事务里投递一个信号：锁住运行行与等待行，按等待状态给出五类结论。
     *
     * @param connection 事务连接
     * @param id         运行主键
     * @param signalKey  信号键
     * @param at         投递时间
     * @return 投递结论
     * @throws SQLException 执行失败
     */
    private SignalDelivery deliverSignalOnce(Connection connection, long id, String signalKey, Instant at)
            throws SQLException {
        String runSql = "SELECT status FROM " + runTable + " WHERE id = ? FOR UPDATE";
        String runStatus;
        try (PreparedStatement statement = connection.prepareStatement(runSql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return SignalDelivery.NOT_FOUND;
                }
                runStatus = result.getString(1);
            }
        }
        String waitSql = "SELECT status, signal_keys, closed_at FROM " + waitTable + " WHERE run_id = ? FOR UPDATE";
        String waitStatus = null;
        List<String> keys = List.of();
        boolean closed = false;
        try (PreparedStatement statement = connection.prepareStatement(waitSql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                if (result.next()) {
                    waitStatus = result.getString("status");
                    keys = decodeSignalKeys(result.getString("signal_keys"));
                    closed = result.getObject("closed_at") != null;
                }
            }
        }
        if (waitStatus == null) {
            if (isTerminalStatus(runStatus)) {
                return SignalDelivery.CLOSED;
            }
            return storeEarlySignal(connection, id, signalKey, at);
        }
        if (closed) {
            return SignalDelivery.CLOSED;
        }
        if (signalExists(connection, id, signalKey)) {
            return SignalDelivery.DUPLICATE;
        }
        if (!keys.contains(signalKey)) {
            return SignalDelivery.INVALID;
        }
        if ("SIGNALED".equals(waitStatus)) {
            return SignalDelivery.DUPLICATE;
        }
        String insert = "INSERT INTO " + signalTable
                + " (run_id, signal_key, delivered_at, consumed_at) VALUES (?, ?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(insert)) {
            statement.setLong(1, id);
            statement.setString(2, signalKey);
            statement.setObject(3, local(at));
            statement.setObject(4, local(at));
            statement.executeUpdate();
        }
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE " + waitTable + " SET status = ? WHERE run_id = ? AND closed_at IS NULL")) {
            statement.setString(1, "SIGNALED");
            statement.setLong(2, id);
            statement.executeUpdate();
        }
        String wake = "UPDATE " + runTable + " SET wake_at = CASE WHEN wake_at IS NULL OR wake_at > ?"
                + " THEN ? ELSE wake_at END WHERE id = ?";
        try (PreparedStatement statement = connection.prepareStatement(wake)) {
            statement.setObject(1, local(at));
            statement.setObject(2, local(at));
            statement.setLong(3, id);
            statement.executeUpdate();
        }
        return SignalDelivery.DELIVERED;
    }

    /**
     * 保存一个提前到达的信号；同一个键已经存在时报告重复。
     *
     * @param connection 事务连接
     * @param id         运行主键
     * @param signalKey  信号键
     * @param at         投递时间
     * @return 投递结论
     * @throws SQLException 执行失败
     */
    private SignalDelivery storeEarlySignal(Connection connection, long id, String signalKey, Instant at)
            throws SQLException {
        if (signalExists(connection, id, signalKey)) {
            return SignalDelivery.DUPLICATE;
        }
        String insert = "INSERT INTO " + signalTable
                + " (run_id, signal_key, delivered_at, consumed_at) VALUES (?, ?, ?, NULL)";
        try (PreparedStatement statement = connection.prepareStatement(insert)) {
            statement.setLong(1, id);
            statement.setString(2, signalKey);
            statement.setObject(3, local(at));
            statement.executeUpdate();
        }
        return SignalDelivery.DELIVERED;
    }

    /**
     * 信号收件箱里是否已经有这个键。
     *
     * @param connection 事务连接
     * @param id         运行主键
     * @param signalKey  信号键
     * @return 已经存在时为 true
     * @throws SQLException 执行失败
     */
    private boolean signalExists(Connection connection, long id, String signalKey) throws SQLException {
        String sql = "SELECT 1 FROM " + signalTable + " WHERE run_id = ? AND signal_key = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            statement.setString(2, signalKey);
            try (ResultSet result = statement.executeQuery()) {
                return result.next();
            }
        }
    }

    /**
     * 锁住运行行，作为等待与信号相关写入的互斥点。锁顺序统一为先运行行、后等待行与信号行，
     * 避免信号投递与打开/关闭等待之间出现死锁或丢失提前信号。
     *
     * @param connection 事务连接
     * @param id         运行主键
     * @throws SQLException 执行失败
     */
    private void lockRun(Connection connection, long id) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT id FROM " + runTable + " WHERE id = ? FOR UPDATE")) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                result.next();
            }
        }
    }

    /**
     * 运行状态是不是终态。
     *
     * @param status 运行状态文本
     * @return 终态时为 true
     */
    private static boolean isTerminalStatus(String status) {
        return RunStatus.COMPLETED.name().equals(status) || RunStatus.FAILED.name().equals(status)
                || RunStatus.CANCELLED.name().equals(status);
    }

    /**
     * 关闭等待。接口说明见执行存储端口。
     *
     * @param runId    运行标识
     * @param status   关闭后的等待状态
     * @param closedAt 关闭时间
     * @return 本次调用关闭了一个未关闭的等待时为 true
     */
    @Override
    public boolean closeRunWait(RunId runId, String status, Instant closedAt) {
        Objects.requireNonNull(status, "等待状态不能为空");
        Objects.requireNonNull(closedAt, "关闭时间不能为空");
        Long id = numeric(runId.value());
        if (id == null) {
            return false;
        }
        String updateWait = "UPDATE " + waitTable + " SET status = ?, closed_at = ?"
                + " WHERE run_id = ? AND closed_at IS NULL";
        String clearWake = "UPDATE " + runTable + " SET wake_at = NULL WHERE id = ?";
        String consumeSignals = "UPDATE " + signalTable + " SET consumed_at = ?"
                + " WHERE run_id = ? AND consumed_at IS NULL";
        try (Connection connection = openConnection()) {
            connection.setAutoCommit(false);
            try {
                lockRun(connection, id);
                int closed;
                try (PreparedStatement statement = connection.prepareStatement(updateWait)) {
                    statement.setString(1, status);
                    statement.setObject(2, local(closedAt));
                    statement.setLong(3, id);
                    closed = statement.executeUpdate();
                }
                if (closed != 1) {
                    connection.rollback();
                    return false;
                }
                try (PreparedStatement statement = connection.prepareStatement(clearWake)) {
                    statement.setLong(1, id);
                    statement.executeUpdate();
                }
                try (PreparedStatement statement = connection.prepareStatement(consumeSignals)) {
                    statement.setObject(1, local(closedAt));
                    statement.setLong(2, id);
                    statement.executeUpdate();
                }
                connection.commit();
                return true;
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            } finally {
                restoreAutoCommit(connection);
            }
        } catch (SQLException exception) {
            throw new StorageException("关闭等待失败", exception);
        }
    }

    /**
     * 取消一个挂起中的运行。接口说明见执行存储端口。
     *
     * @param runId      运行标识
     * @param finishedAt 结束时刻
     * @return 本次调用把运行推进到已取消时为 true
     */
    @Override
    public boolean cancelWaiting(RunId runId, Instant finishedAt) {
        Objects.requireNonNull(finishedAt, "结束时间不能为空");
        Long id = numeric(runId.value());
        if (id == null) {
            return false;
        }
        return withTransientRetry(CANCEL_WAITING_FAILED, () -> cancelWaitingOnce(id, finishedAt));
    }

    /**
     * 取消挂起运行的一次事务尝试。
     *
     * @param id         运行主键
     * @param finishedAt 结束时刻
     * @return 本次调用把运行推进到已取消时为 true
     * @throws SQLException 执行失败
     */
    private boolean cancelWaitingOnce(long id, Instant finishedAt) throws SQLException {
        try (Connection connection = openConnection()) {
            connection.setAutoCommit(false);
            try {
                Long sessionId = waitingSessionForUpdate(connection, id);
                if (sessionId == null || executionRightHeld(connection, sessionId, id)) {
                    connection.rollback();
                    return false;
                }
                String sql = "UPDATE " + runTable
                        + " SET status = ?, finish_cause = ?, finished_at = ?, wake_at = NULL WHERE id = ?";
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setString(1, RunStatus.CANCELLED.name());
                    statement.setString(2, FinishCause.CANCELLED.name());
                    statement.setObject(3, local(finishedAt));
                    statement.setLong(4, id);
                    if (statement.executeUpdate() != 1) {
                        connection.rollback();
                        return false;
                    }
                }
                try (PreparedStatement statement = connection.prepareStatement(
                        "UPDATE " + waitTable + " SET status = ?, closed_at = ?"
                                + " WHERE run_id = ? AND closed_at IS NULL")) {
                    statement.setString(1, "CANCELLED");
                    statement.setObject(2, local(finishedAt));
                    statement.setLong(3, id);
                    statement.executeUpdate();
                }
                try (PreparedStatement statement = connection.prepareStatement(
                        "UPDATE " + signalTable + " SET consumed_at = ?"
                                + " WHERE run_id = ? AND consumed_at IS NULL")) {
                    statement.setObject(1, local(finishedAt));
                    statement.setLong(2, id);
                    statement.executeUpdate();
                }
                connection.commit();
                return true;
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            } finally {
                restoreAutoCommit(connection);
            }
        }
    }

    /**
     * 锁住一条挂起中的运行行，返回它所属的会话；运行不在挂起、没有取消请求或不存在时返回空。
     *
     * @param connection 事务连接
     * @param runId      运行主键
     * @return 会话主键，不可取消时为空
     * @throws SQLException 执行失败
     */
    private Long waitingSessionForUpdate(Connection connection, long runId) throws SQLException {
        String sql = "SELECT session_id, status, cancel_requested_at FROM " + runTable + " WHERE id = ? FOR UPDATE";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, runId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return null;
                }
                if (!RunStatus.WAITING.name().equals(result.getString("status"))
                        || result.getObject("cancel_requested_at") == null) {
                    return null;
                }
                return result.getLong("session_id");
            }
        }
    }

    /**
     * 读一个运行的全部审批记录。接口说明见执行存储端口。
     *
     * @param runId 运行标识
     * @return 审批记录列表
     */
    @Override
    public List<ApprovalRecord> approvals(RunId runId) {
        String sql = "SELECT " + approvalColumns() + " FROM " + approvalTable + " WHERE run_id = ? ORDER BY id";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(runId));
            try (ResultSet result = statement.executeQuery()) {
                List<ApprovalRecord> records = new ArrayList<>(ENTRY_CAPACITY);
                while (result.next()) {
                    records.add(approval(result));
                }
                return records;
            }
        } catch (SQLException exception) {
            throw new StorageException("读取审批失败", exception);
        }
    }

    /**
     * 按作用域列出待确认的审批。接口说明见执行存储端口。
     *
     * @param scopeRef 作用域引用
     * @param limit    最多取几条
     * @return 待确认的审批记录
     */
    @Override
    public List<ApprovalRecord> pendingApprovals(String scopeRef, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        String sql = "SELECT " + approvalColumns() + " FROM " + approvalTable
                + " WHERE scope_ref = ? AND status = ? ORDER BY created_at, run_id, call_id LIMIT ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, scopeRef);
            statement.setString(2, ApprovalStatus.PENDING.code());
            statement.setInt(3, limit);
            try (ResultSet result = statement.executeQuery()) {
                List<ApprovalRecord> records = new ArrayList<>(limit);
                while (result.next()) {
                    records.add(approval(result));
                }
                return records;
            }
        } catch (SQLException exception) {
            throw new StorageException("读取待确认审批失败", exception);
        }
    }

    /**
     * 按作用域、状态与创建时间列出审批。接口说明见执行存储端口。
     *
     * @param scopeRef 作用域引用
     * @param status   审批状态，可空
     * @param from     创建时间下界，可空
     * @param to       创建时间上界，可空
     * @param limit    最多取几条
     * @return 审批记录
     */
    @Override
    public List<ApprovalRecord> queryApprovals(String scopeRef, ApprovalStatus status, Instant from, Instant to,
            int limit) {
        return queryApprovals(scopeRef, status, from, to, null, null, null, limit);
    }

    /**
     * 按作用域、状态与创建时间列出审批，并从游标之后继续。接口说明见执行存储端口。
     */
    @Override
    public List<ApprovalRecord> queryApprovals(String scopeRef, ApprovalStatus status, Instant from, Instant to,
            Instant afterCreatedAt, RunId afterRunId, String afterCallId, int limit) {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        requireApprovalCursor(afterCreatedAt, afterRunId, afterCallId);
        StringBuilder sql = new StringBuilder("SELECT ").append(approvalColumns())
                .append(" FROM ").append(approvalTable).append(" WHERE scope_ref = ?");
        List<Object> parameters = new ArrayList<>(9);
        parameters.add(scopeRef);
        if (status != null) {
            sql.append(" AND status = ?");
            parameters.add(status.code());
        }
        if (from != null) {
            sql.append(" AND created_at >= ?");
            parameters.add(local(from));
        }
        if (to != null) {
            sql.append(" AND created_at <= ?");
            parameters.add(local(to));
        }
        if (afterCreatedAt != null) {
            sql.append(" AND (created_at > ? OR (created_at = ? AND (run_id > ? OR (run_id = ? AND call_id > ?))))");
            parameters.add(local(afterCreatedAt));
            parameters.add(local(afterCreatedAt));
            parameters.add(requiredId(afterRunId));
            parameters.add(requiredId(afterRunId));
            parameters.add(afterCallId);
        }
        sql.append(" ORDER BY created_at, run_id, call_id LIMIT ?");
        parameters.add(limit);
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql.toString())) {
            for (int index = 0; index < parameters.size(); index++) {
                statement.setObject(index + 1, parameters.get(index));
            }
            try (ResultSet result = statement.executeQuery()) {
                List<ApprovalRecord> records = new ArrayList<>(limit);
                while (result.next()) {
                    records.add(approval(result));
                }
                return records;
            }
        } catch (SQLException exception) {
            throw new StorageException("按条件读取审批失败", exception);
        }
    }

    /**
     * 校验审批游标：三部分要么都为空，要么都不为空，且运行标识必须是数字。
     *
     * @param createdAt 游标创建时间
     * @param runId     游标运行标识
     * @param callId    游标调用标识
     */
    private static void requireApprovalCursor(Instant createdAt, RunId runId, String callId) {
        int present = (createdAt == null ? 0 : 1) + (runId == null ? 0 : 1) + (callId == null ? 0 : 1);
        if (present == 0) {
            return;
        }
        if (present != 3 || callId.isBlank() || numeric(runId.value()) == null) {
            throw new IllegalArgumentException("审批游标不合法");
        }
    }

    /**
     * 记录一次审批决定，只更新审批行。接口说明见执行存储端口。
     *
     * @param runId       运行标识
     * @param callId      调用标识
     * @param status      决定后的状态
     * @param approverRef 审批人标识
     * @param reason      决定理由
     * @param decidedAt   决定时间
     * @return 本次调用把审批推进到终态时为 true
     */
    @Override
    public boolean recordApprovalDecision(RunId runId, String callId, ApprovalStatus status, String approverRef,
            String reason, Instant decidedAt) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(callId, "调用标识不能为空");
        Objects.requireNonNull(status, "审批状态不能为空");
        Objects.requireNonNull(approverRef, "审批人标识不能为空");
        Objects.requireNonNull(decidedAt, "决定时间不能为空");
        if (!status.decided()) {
            throw new IllegalArgumentException("决定后的审批状态不能是待确认");
        }
        String sql = "UPDATE " + approvalTable
                + " SET status = ?, approver_ref = ?, decision_reason = ?, decided_at = ?"
                + " WHERE run_id = ? AND call_id = ? AND status = ?";
        try (Connection connection = openForWrite();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, status.code());
            statement.setString(2, approverRef);
            statement.setString(3, reason == null ? "" : reason);
            statement.setObject(4, local(decidedAt));
            statement.setLong(5, requiredId(runId));
            statement.setString(6, callId);
            statement.setString(7, ApprovalStatus.PENDING.code());
            return statement.executeUpdate() == 1;
        } catch (SQLException exception) {
            throw new StorageException("记录审批决定失败", exception);
        }
    }

    /**
     * 按原运行取它的后继运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> successorOf(RunId runId) {
        Long id = numeric(runId.value());
        if (id == null) {
            return Optional.empty();
        }
        String sql = "SELECT " + runColumns() + " FROM " + runTable
                + " WHERE resume_from_run_id = ? ORDER BY id LIMIT 1";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(run(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException("读取后继运行失败", exception);
        }
    }

    /**
     * 读一个原运行的全部对账记录。接口说明见执行存储端口。
     */
    @Override
    public List<ReconciliationRecord> reconciliations(RunId runId) {
        String sql = "SELECT " + reconciliationColumns() + " FROM " + reconciliationTable
                + " WHERE run_id = ? ORDER BY decided_at, id";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(runId));
            try (ResultSet result = statement.executeQuery()) {
                List<ReconciliationRecord> records = new ArrayList<>(ENTRY_CAPACITY);
                while (result.next()) {
                    records.add(reconciliation(result));
                }
                return records;
            }
        } catch (SQLException exception) {
            throw new StorageException("读取对账记录失败", exception);
        }
    }

    /**
     * 按运行与调用读一条对账记录。接口说明见执行存储端口。
     */
    @Override
    public Optional<ReconciliationRecord> reconciliation(RunId runId, String callId) {
        Long id = numeric(runId.value());
        if (id == null) {
            return Optional.empty();
        }
        String sql = "SELECT " + reconciliationColumns() + " FROM " + reconciliationTable
                + " WHERE run_id = ? AND call_id = ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            statement.setString(2, callId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(reconciliation(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException("读取对账记录失败", exception);
        }
    }

    /**
     * 按作用域与受理时间列出待对账运行。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> pendingReconciliations(String scopeRef, Instant from, Instant to, int limit) {
        return pendingReconciliations(scopeRef, from, to, null, null, limit);
    }

    /**
     * 按作用域与受理时间列出待对账运行，并从游标之后继续。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> pendingReconciliations(String scopeRef, Instant from, Instant to, Instant afterCreatedAt,
            RunId afterRunId, int limit) {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        if ((afterCreatedAt == null) != (afterRunId == null)) {
            throw new IllegalArgumentException("对账游标必须同时带受理时间与运行标识");
        }
        StringBuilder sql = new StringBuilder("SELECT ").append(runColumns()).append(" FROM ").append(runTable)
                .append(" r WHERE r.status = ? AND r.finish_cause = ? AND r.scope_ref = ?"
                        + " AND NOT EXISTS (SELECT 1 FROM ").append(reconciliationTable)
                .append(" c WHERE c.run_id = r.id)");
        List<Object> parameters = new ArrayList<>(7);
        parameters.add(RunStatus.FAILED.name());
        parameters.add(FinishCause.RECONCILIATION_REQUIRED.name());
        parameters.add(scopeRef);
        if (from != null) {
            sql.append(" AND r.created_at >= ?");
            parameters.add(local(from));
        }
        if (to != null) {
            sql.append(" AND r.created_at <= ?");
            parameters.add(local(to));
        }
        if (afterCreatedAt != null) {
            sql.append(" AND (r.created_at > ? OR (r.created_at = ? AND r.id > ?))");
            parameters.add(local(afterCreatedAt));
            parameters.add(local(afterCreatedAt));
            parameters.add(requiredId(afterRunId));
        }
        sql.append(" ORDER BY r.created_at, r.id LIMIT ?");
        parameters.add(limit);
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql.toString())) {
            bind(statement, parameters);
            try (ResultSet result = statement.executeQuery()) {
                List<RunRecord> records = new ArrayList<>(limit);
                while (result.next()) {
                    records.add(run(result));
                }
                return records;
            }
        } catch (SQLException exception) {
            throw new StorageException("读取待对账运行失败", exception);
        }
    }

    /**
     * 按作用域、裁决与决定时间列出已裁决的对账记录。接口说明见执行存储端口。
     */
    @Override
    public List<ReconciliationRecord> queryReconciliations(String scopeRef, ReconciliationDecision decision,
            Instant from, Instant to, int limit) {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        StringBuilder sql = new StringBuilder("SELECT ").append(reconciliationColumns())
                .append(" FROM ").append(reconciliationTable).append(" WHERE scope_ref = ?");
        List<Object> parameters = new ArrayList<>(5);
        parameters.add(scopeRef);
        if (decision != null) {
            sql.append(" AND decision = ?");
            parameters.add(decision.code());
        }
        if (from != null) {
            sql.append(" AND decided_at >= ?");
            parameters.add(local(from));
        }
        if (to != null) {
            sql.append(" AND decided_at <= ?");
            parameters.add(local(to));
        }
        sql.append(" ORDER BY decided_at, id LIMIT ?");
        parameters.add(limit);
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql.toString())) {
            bind(statement, parameters);
            try (ResultSet result = statement.executeQuery()) {
                List<ReconciliationRecord> records = new ArrayList<>(limit);
                while (result.next()) {
                    records.add(reconciliation(result));
                }
                return records;
            }
        } catch (SQLException exception) {
            throw new StorageException("查询对账记录失败", exception);
        }
    }

    /**
     * 记录一次对账裁决。接口说明见执行存储端口。
     */
    @Override
    public boolean recordReconciliationDecision(ReconciliationRecord record) {
        Objects.requireNonNull(record, "对账记录不能为空");
        String sql = "INSERT INTO " + reconciliationTable
                + " (run_id, call_id, tool_name, parameters, idempotency_key, decision, decided_by,"
                + " decision_reason, scope_ref, decided_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        try (Connection connection = openForWrite();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(record.runId()));
            statement.setString(2, record.callId());
            statement.setString(3, record.toolName());
            statement.setString(4, record.parameters());
            statement.setString(5, record.idempotencyKey());
            statement.setString(6, record.decision().code());
            statement.setString(7, record.decidedBy());
            statement.setString(8, record.reason());
            statement.setString(9, record.scopeRef());
            statement.setObject(10, local(record.decidedAt()));
            return statement.executeUpdate() == 1;
        } catch (SQLException exception) {
            if (dialect.duplicateKey(exception)) {
                return false;
            }
            throw new StorageException("记录对账裁决失败", exception);
        }
    }

    /**
     * 按顺序绑定一组参数，位置从 1 开始。
     *
     * @param statement  预编译语句
     * @param parameters 参数列表
     * @throws SQLException 绑定失败
     */
    private static void bind(PreparedStatement statement, List<Object> parameters) throws SQLException {
        for (int index = 0; index < parameters.size(); index++) {
            statement.setObject(index + 1, parameters.get(index));
        }
    }

    /**
     * 追加一条运行尝试记录。接口说明见执行存储端口。
     *
     * @param attempt 尝试记录
     */
    @Override
    public void appendRunAttempt(RunAttemptRecord attempt) {
        Objects.requireNonNull(attempt, "运行尝试记录不能为空");
        withTransientRetry("写入运行尝试失败", () -> {
            try (Connection connection = openForWrite()) {
                appendRunAttempt(connection, attempt.runId(), attempt);
                return Boolean.TRUE;
            }
        });
    }

    /**
     * 读一个运行的全部模型尝试。接口说明见执行存储端口。
     *
     * @param runId 运行标识
     * @return 尝试记录列表
     */
    @Override
    public List<RunAttemptRecord> runAttempts(RunId runId) {
        String sql = "SELECT " + attemptColumns() + " FROM " + attemptTable
                + " WHERE run_id = ? ORDER BY attempt_no";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(runId));
            try (ResultSet result = statement.executeQuery()) {
                List<RunAttemptRecord> records = new ArrayList<>(ENTRY_CAPACITY);
                while (result.next()) {
                    records.add(attempt(result));
                }
                return records;
            }
        } catch (SQLException exception) {
            throw new StorageException("读取运行尝试失败", exception);
        }
    }

    /**
     * 删除开始时间早于截止时刻的尝试记录。接口说明见执行存储端口。
     *
     * @param cutoff 截止时刻
     * @return 删除的尝试记录数
     */
    @Override
    public int deleteRunAttemptsBefore(Instant cutoff, int limit) {
        Objects.requireNonNull(cutoff, "截止时刻不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("单次清理上限必须是正数");
        }
        String sql = dialect == SqlDialect.MYSQL
                ? "DELETE FROM " + attemptTable + " WHERE started_at < ? ORDER BY started_at LIMIT ?"
                : "DELETE FROM " + attemptTable + " WHERE id IN (SELECT id FROM " + attemptTable
                        + " WHERE started_at < ? ORDER BY started_at LIMIT ?)";
        return withTransientRetry("清理运行尝试失败", () -> {
            try (Connection connection = openForWrite();
                    PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setObject(1, local(cutoff));
                statement.setInt(2, limit);
                return statement.executeUpdate();
            }
        });
    }

    /**
     * 读一个作用域在某个周期的配额用量。接口说明见执行存储端口。
     *
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @return 配额用量，还没有记录时为空
     */
    @Override
    public Optional<QuotaUsage> quotaUsage(String scopeRef, Instant periodStart) {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        Objects.requireNonNull(periodStart, "周期起点不能为空");
        String sql = "SELECT " + quotaColumns() + " FROM " + quotaTable
                + " WHERE scope_ref = ? AND period_start = ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, scopeRef);
            statement.setObject(2, local(periodStart));
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(quotaUsage(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException("读取配额用量失败", exception);
        }
    }

    /**
     * 原子累加配额用量。接口说明见执行存储端口。
     *
     * @param scopeRef    作用域引用
     * @param callerRef   调用者标识
     * @param periodStart 周期起点
     * @param runs        本次增加或减少的运行次数
     * @param tokens      本次增加或减少的 token 数
     * @param updatedAt   更新时间
     * @return 累加后的配额用量
     */
    @Override
    public QuotaUsage addQuotaUsage(String scopeRef, String callerRef, Instant periodStart, int runs, long tokens,
            Instant updatedAt) {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        Objects.requireNonNull(callerRef, "调用者标识不能为空");
        Objects.requireNonNull(periodStart, "周期起点不能为空");
        Objects.requireNonNull(updatedAt, "更新时间不能为空");
        String sql = quotaUpsert();
        try (Connection connection = openForWrite();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, scopeRef);
            statement.setString(2, callerRef);
            statement.setObject(3, local(periodStart));
            statement.setInt(4, runs);
            statement.setLong(5, tokens);
            statement.setObject(6, local(updatedAt));
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new StorageException("累加配额用量失败", exception);
        }
        return quotaUsage(scopeRef, periodStart)
                .orElseThrow(() -> new IllegalStateException("累加配额用量之后读不到记录"));
    }

    /**
     * 保存一个大对象。接口说明见执行存储端口。
     *
     * @param blob 大对象记录
     * @return 本次写入了一个新大对象时为 true
     */
    @Override
    public boolean saveBlob(BlobRecord blob) {
        String sql = "INSERT INTO " + blobTable
                + " (sha256, content_type, size_bytes, content, storage_ref, created_at)"
                + " VALUES (?, ?, ?, ?, ?, ?)";
        try (Connection connection = openForWrite();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, blob.sha256());
            statement.setString(2, blob.contentType());
            statement.setLong(3, blob.sizeBytes());
            statement.setString(4, blob.content());
            statement.setString(5, blob.storageRef());
            statement.setObject(6, local(blob.createdAt()));
            statement.executeUpdate();
            return true;
        } catch (SQLException exception) {
            if (dialect.duplicateKey(exception)) {
                return false;
            }
            throw new StorageException("保存大对象失败", exception);
        }
    }

    /**
     * 按内容哈希读大对象。接口说明见执行存储端口。
     *
     * @param sha256 内容哈希
     * @return 大对象记录，不存在时为空
     */
    @Override
    public Optional<BlobRecord> blob(String sha256) {
        String sql = "SELECT " + blobColumns() + " FROM " + blobTable + " WHERE sha256 = ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, sha256);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(blob(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException("读取大对象失败", exception);
        }
    }

    /**
     * 按内容哈希删除大对象。接口说明见执行存储端口。
     *
     * @param sha256 内容哈希
     * @return 删除了一行时为 true
     */
    @Override
    public boolean deleteBlob(String sha256) {
        String sql = "DELETE FROM " + blobTable + " WHERE sha256 = ?";
        return withTransientRetry("删除大对象失败", () -> {
            try (Connection connection = openForWrite();
                    PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, sha256);
                return statement.executeUpdate() == 1;
            }
        });
    }

    /**
     * 读一个运行里属于某个编排节点或阶段的条目。接口说明见执行存储端口。
     *
     * @param runId  运行标识
     * @param nodeId 节点或阶段标识
     * @return 条目列表
     */
    @Override
    public List<Entry> entriesByNode(RunId runId, String nodeId) {
        Objects.requireNonNull(nodeId, "节点标识不能为空");
        String sql = "SELECT session_id, run_id, seq, turn_no, node_id, type, payload FROM " + entryTable
                + " WHERE run_id = ? AND node_id = ? ORDER BY seq";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(runId));
            statement.setString(2, nodeId);
            try (ResultSet result = statement.executeQuery()) {
                List<Entry> entries = new ArrayList<>(ENTRY_CAPACITY);
                while (result.next()) {
                    entries.add(entry(result));
                }
                return entries;
            }
        } catch (SQLException exception) {
            throw new StorageException("按节点读取条目失败", exception);
        }
    }

    /**
     * 按标识读会话。
     *
     * @param sessionId 会话标识
     * @return 会话记录，不存在时为空
     */
    @Override
    public Optional<SessionRecord> session(SessionId sessionId) {
        String sql = "SELECT id, agent_key, owner_ref, created_at FROM " + sessionTable + " WHERE id = ?";
        Long id = numeric(sessionId.value());
        if (id == null) {
            return Optional.empty();
        }
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(session(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_SESSION_FAILED, exception);
        }
    }

    /**
     * 按标识读运行。
     *
     * @param runId 运行标识
     * @return 运行记录，不存在时为空
     */
    @Override
    public Optional<RunRecord> run(RunId runId) {
        String sql = "SELECT " + runColumns() + " FROM " + runTable + " WHERE id = ?";
        Long id = numeric(runId.value());
        if (id == null) {
            return Optional.empty();
        }
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(run(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_RUN_FAILED, exception);
        }
    }

    /**
     * 按会话列出运行。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> runsBySession(SessionId sessionId, int limit) {
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        String sql = "SELECT " + runColumns() + " FROM " + runTable
                + " WHERE session_id = ? ORDER BY created_at DESC, id DESC LIMIT ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(sessionId));
            statement.setInt(2, limit);
            try (ResultSet result = statement.executeQuery()) {
                List<RunRecord> records = new ArrayList<>(Math.min(limit, 16));
                while (result.next()) {
                    records.add(run(result));
                }
                return records;
            }
        } catch (SQLException exception) {
            throw new StorageException("读取会话运行失败", exception);
        }
    }

    /**
     * 读运行上暂存的生成中文本。
     *
     * @param runId 运行标识
     * @return 暂存文本，没有时为空
     */
    @Override
    public Optional<String> progress(RunId runId) {
        String sql = "SELECT progress_text FROM " + runTable + " WHERE id = ?";
        Long id = numeric(runId.value());
        if (id == null) {
            return Optional.empty();
        }
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.ofNullable(result.getString("progress_text")) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_PROGRESS_FAILED, exception);
        }
    }

    /**
     * 取会话里最早受理的、仍在排队中的运行。
     *
     * @param sessionId 会话标识
     * @return 运行记录，没有排队中的运行时为空
     */
    @Override
    public Optional<RunRecord> nextQueuedRun(SessionId sessionId) {
        String sql = "SELECT " + runColumns() + " FROM " + runTable
                + " WHERE session_id = ? AND status = ? AND quota_bind_state <> ? ORDER BY created_at, id LIMIT 1";
        Long id = numeric(sessionId.value());
        if (id == null) {
            return Optional.empty();
        }
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            statement.setString(2, RunStatus.QUEUED.name());
            statement.setString(3, QuotaBindingState.PENDING.name());
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(run(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_QUEUE_FAILED, exception);
        }
    }

    /**
     * 登记取消请求：未结束且还没有登记过时才写入。接口说明见执行存储端口。
     */
    @Override
    public boolean requestCancel(RunId runId, Instant at) {
        Long id = numeric(runId.value());
        if (id == null) {
            return false;
        }
        String sql = "UPDATE " + runTable + " SET cancel_requested_at = ? WHERE id = ?"
                + " AND cancel_requested_at IS NULL AND status NOT IN (?, ?, ?)";
        return withTransientRetry(REQUEST_CANCEL_FAILED, () -> {
            try (Connection connection = openForWrite();
                    PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setObject(1, local(at));
                statement.setLong(2, id);
                statement.setString(3, RunStatus.COMPLETED.name());
                statement.setString(4, RunStatus.FAILED.name());
                statement.setString(5, RunStatus.CANCELLED.name());
                return statement.executeUpdate() == 1;
            }
        });
    }

    /**
     * 运行上是否已经登记取消请求。接口说明见执行存储端口。
     */
    @Override
    public boolean cancelRequested(RunId runId) {
        Long id = numeric(runId.value());
        if (id == null) {
            return false;
        }
        String sql = "SELECT 1 FROM " + runTable + " WHERE id = ? AND cancel_requested_at IS NOT NULL";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                return result.next();
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_CANCEL_FAILED, exception);
        }
    }

    /**
     * 取消一个排队中的运行：锁住运行行，确认仍在排队且已经登记取消请求，并确认这次运行没有握着会话执行权。
     * 接口说明见执行存储端口。
     */
    @Override
    public boolean cancelQueued(RunId runId, Instant finishedAt) {
        Long id = numeric(runId.value());
        if (id == null) {
            return false;
        }
        return withTransientRetry(CANCEL_QUEUED_FAILED, () -> cancelQueuedOnce(id, finishedAt));
    }

    /**
     * 取消排队运行的一次事务尝试。提交之前的瞬时错误回滚后重新抛出，交给外层重试；
     * 已经发出提交之后的错误不再重试，按存储失败报告。
     *
     * @param id         运行主键
     * @param finishedAt 结束时刻
     * @return 本次调用把运行推进到已取消时为 true
     * @throws SQLException 提交之前的瞬时错误
     */
    private boolean cancelQueuedOnce(long id, Instant finishedAt) throws SQLException {
        try (Connection connection = openConnection()) {
            connection.setAutoCommit(false);
            try {
                Long sessionId = queuedSessionForUpdate(connection, id);
                if (sessionId == null) {
                    connection.rollback();
                    return false;
                }
                if (executionRightHeld(connection, sessionId, id)) {
                    connection.rollback();
                    return false;
                }
                String sql = "UPDATE " + runTable
                        + " SET status = ?, finish_cause = ?, finished_at = ? WHERE id = ?";
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setString(1, RunStatus.CANCELLED.name());
                    statement.setString(2, FinishCause.CANCELLED.name());
                    statement.setObject(3, local(finishedAt));
                    statement.setLong(4, id);
                    if (statement.executeUpdate() != 1) {
                        connection.rollback();
                        return false;
                    }
                }
                try {
                    connection.commit();
                } catch (SQLException exception) {
                    throw new StorageException(CANCEL_QUEUED_FAILED, exception);
                }
                return true;
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            } catch (RuntimeException exception) {
                rollback(connection, exception);
                if (exception instanceof StorageException storage) {
                    throw storage;
                }
                throw new IllegalStateException(CANCEL_QUEUED_FAILED, exception);
            } finally {
                restoreAutoCommit(connection);
            }
        }
    }

    /**
     * 丢弃一次刚受理、还没有调度也没有任何条目的排队运行：删除运行行，连带删除幂等映射。
     * 只对仍然排队、没有条目、也没有持有者握着执行权的运行生效。接口说明见执行存储端口。
     */
    @Override
    public boolean discardQueued(RunId runId) {
        Long id = numeric(runId.value());
        if (id == null) {
            return false;
        }
        return withTransientRetry(DISCARD_QUEUED_FAILED, () -> discardQueuedOnce(id));
    }

    /**
     * 丢弃排队运行的一次事务尝试。提交之前的瞬时错误回滚后重新抛出，交给外层重试；
     * 已经发出提交之后的错误不再重试，按存储失败报告。
     *
     * @param id 运行主键
     * @return 本次调用删除了这条排队运行时为 true
     * @throws SQLException 提交之前的瞬时错误
     */
    private boolean discardQueuedOnce(long id) throws SQLException {
        try (Connection connection = openConnection()) {
            connection.setAutoCommit(false);
            try {
                Long sessionId = queuedRunSessionForUpdate(connection, id);
                if (sessionId == null) {
                    connection.rollback();
                    return false;
                }
                if (executionRightHeld(connection, sessionId, id)) {
                    connection.rollback();
                    return false;
                }
                if (runHasEntries(connection, id)) {
                    connection.rollback();
                    return false;
                }
                String sql = "DELETE FROM " + runTable + " WHERE id = ?";
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setLong(1, id);
                    if (statement.executeUpdate() != 1) {
                        connection.rollback();
                        return false;
                    }
                }
                try {
                    connection.commit();
                } catch (SQLException exception) {
                    throw new StorageException(DISCARD_QUEUED_FAILED, exception);
                }
                return true;
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            } catch (RuntimeException exception) {
                rollback(connection, exception);
                if (exception instanceof StorageException storage) {
                    throw storage;
                }
                throw new IllegalStateException(DISCARD_QUEUED_FAILED, exception);
            } finally {
                restoreAutoCommit(connection);
            }
        }
    }

    /**
     * 锁住一条排队中的运行行并返回它所属的会话；运行不在排队或不存在时返回空。丢弃不要求已经登记取消请求。
     *
     * @param connection 事务连接
     * @param runId      运行主键
     * @return 会话主键，不可丢弃时为空
     * @throws SQLException 执行失败
     */
    private Long queuedRunSessionForUpdate(Connection connection, long runId) throws SQLException {
        String sql = "SELECT session_id, status FROM " + runTable + " WHERE id = ? FOR UPDATE";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, runId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next() || !RunStatus.QUEUED.name().equals(result.getString("status"))) {
                    return null;
                }
                return result.getLong("session_id");
            }
        }
    }

    /**
     * 这次运行是否已经写过条目。已经产生事实的运行不能丢弃，只能取消。
     *
     * @param connection 事务连接
     * @param runId      运行主键
     * @return 有至少一条条目时为 true
     * @throws SQLException 执行失败
     */
    private boolean runHasEntries(Connection connection, long runId) throws SQLException {
        String sql = "SELECT 1 FROM " + entryTable + " WHERE run_id = ? LIMIT 1";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, runId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next();
            }
        }
    }

    /**
     * 锁住一条排队中的运行行，返回它所属的会话；运行不在排队、没有取消请求或不存在时返回空。
     *
     * @param connection 事务连接
     * @param runId      运行主键
     * @return 会话主键，不可取消时为空
     * @throws SQLException 执行失败
     */
    private Long queuedSessionForUpdate(Connection connection, long runId) throws SQLException {
        String sql = "SELECT session_id, status, cancel_requested_at FROM " + runTable + " WHERE id = ? FOR UPDATE";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, runId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return null;
                }
                if (!RunStatus.QUEUED.name().equals(result.getString("status"))
                        || result.getObject("cancel_requested_at") == null) {
                    return null;
                }
                return result.getLong("session_id");
            }
        }
    }

    /**
     * 这次运行是否握着会话执行权：会话行上的当前运行就是它，且租约未过期。
     *
     * @param connection 事务连接
     * @param sessionId  会话主键
     * @param runId      运行主键
     * @return 握着执行权时为 true
     * @throws SQLException 执行失败
     */
    private boolean executionRightHeld(Connection connection, long sessionId, long runId) throws SQLException {
        String sql = "SELECT 1 FROM " + sessionTable + " WHERE id = ? AND active_run_id = ? AND lease_until >= "
                + dialect.now();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, sessionId);
            statement.setLong(2, runId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next();
            }
        }
    }

    /**
     * 增量读取条目：顺序号大于 afterSeq 的全部条目，按顺序号升序。
     *
     * @param sessionId 会话标识
     * @param afterSeq  已读到的顺序号，从头读时传 0
     * @return 条目列表
     */
    @Override
    public List<Entry> entries(SessionId sessionId, long afterSeq) {
        String sql = "SELECT session_id, run_id, seq, turn_no, node_id, type, payload FROM " + entryTable
                + " WHERE session_id = ? AND seq > ? ORDER BY seq";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(sessionId));
            statement.setLong(2, afterSeq);
            try (ResultSet result = statement.executeQuery()) {
                List<Entry> entries = new ArrayList<>(ENTRY_CAPACITY);
                while (result.next()) {
                    entries.add(entry(result));
                }
                return entries;
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_ENTRIES_FAILED, exception);
        }
    }

    /**
     * 读一个运行的全部工具台账行，按落库顺序。
     *
     * @param runId 运行标识
     * @return 台账行列表
     */
    @Override
    public List<ToolLedgerRecord> toolCalls(RunId runId) {
        String sql = "SELECT call_id, tool_name, risk_level, replay_safe, status, duration_ms FROM " + toolCallTable
                + " WHERE run_id = ? ORDER BY id";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(runId));
            try (ResultSet result = statement.executeQuery()) {
                List<ToolLedgerRecord> records = new ArrayList<>(TOOL_CALL_CAPACITY);
                while (result.next()) {
                    records.add(toolLedger(runId, result));
                }
                return records;
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_TOOL_CALLS_FAILED, exception);
        }
    }

    /**
     * 保存一份配置快照，已经存在的哈希复用原快照。接口说明见执行存储端口。
     */
    @Override
    public boolean saveConfigSnapshot(ConfigSnapshot snapshot) {
        String sql = "INSERT INTO " + configTable + " (config_hash, agent_key, snapshot, created_at) VALUES (?, ?, ?, "
                + dialect.now() + ")";
        try (Connection connection = openForWrite();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, snapshot.hash().value());
            statement.setString(2, snapshot.agentKey());
            statement.setString(3, codec.encode(snapshot));
            statement.executeUpdate();
            return true;
        } catch (SQLException exception) {
            if (dialect.duplicateKey(exception)) {
                return false;
            }
            throw new StorageException(SAVE_CONFIG_FAILED, exception);
        }
    }

    /**
     * 按内容哈希读配置快照。接口说明见执行存储端口。
     */
    @Override
    public Optional<ConfigSnapshot> configSnapshot(ConfigSnapshotHash hash) {
        String sql = "SELECT snapshot FROM " + configTable + " WHERE config_hash = ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, hash.value());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                ConfigSnapshot snapshot = codec.decode(result.getString("snapshot"), ConfigSnapshot.class);
                if (!snapshot.hash().equals(hash)) {
                    throw new IllegalStateException(CONFIG_MISMATCH + hash.value());
                }
                return Optional.of(snapshot);
            }
        } catch (SQLException exception) {
            throw new StorageException(READ_CONFIG_FAILED, exception);
        }
    }

    /**
     * 过闸：带令牌条件的更新并顺带续租，影响行数为 1 才算通过。
     *
     * @param connection 提交用的连接
     * @param sessionId  会话标识
     * @param runId      提交者的运行
     * @param token      持有者令牌
     * @param lease      续租时长
     * @return 通过时为 true
     * @throws SQLException 执行失败
     */
    private boolean renew(Connection connection, SessionId sessionId, RunId runId, HolderToken token, Duration lease)
            throws SQLException {
        String sql = "UPDATE " + sessionTable + " SET lease_until = " + dialect.addMicros()
                + " WHERE id = ? AND active_run_id = ? AND owner_token = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, micros(lease));
            statement.setLong(2, requiredId(sessionId));
            statement.setLong(3, requiredId(runId));
            statement.setString(4, token.value());
            return statement.executeUpdate() == 1;
        }
    }

    /**
     * 应用一条写入。
     *
     * @param connection 提交用的连接
     * @param sessionId  会话标识
     * @param runId      提交者的运行
     * @param token      持有者令牌
     * @param write      写入
     * @throws SQLException 执行失败
     */
    private boolean apply(Connection connection, SessionId sessionId, RunId runId, HolderToken token, Write write)
            throws SQLException {
        if (write instanceof AppendEntry append) {
            Entry entry = append.entry();
            if (!entry.sessionId().equals(sessionId) || !entry.runId().equals(runId)) {
                throw new IllegalArgumentException("条目不属于本次提交的会话或运行");
            }
            append(connection, entry);
        } else if (write instanceof AppendToolLedger append) {
            appendToolLedger(connection, runId, append.record());
        } else if (write instanceof PermitToolLedger permit) {
            permitToolLedger(connection, runId, permit.idempotencyKey());
        } else if (write instanceof FinishToolLedger finish) {
            finishToolLedger(connection, runId, finish.idempotencyKey(), finish.durationMillis());
        } else if (write instanceof UpdateRun update) {
            RunRecord run = update.run();
            if (!run.runId().equals(runId) || !run.sessionId().equals(sessionId)) {
                throw new IllegalArgumentException("运行记录不属于本次提交的会话或运行");
            }
            return update(connection, run);
        } else if (write instanceof ReleaseExecutionRight) {
            release(connection, sessionId, runId, token);
        } else if (write instanceof UpdateProgress update) {
            updateProgress(connection, runId, update.text());
        } else if (write instanceof ConsumeRunInputs consume) {
            consumeInputs(connection, runId, consume);
        } else if (write instanceof OpenRunWait open) {
            openRunWait(connection, runId, open.waitRecord());
        } else if (write instanceof CloseRunWait close) {
            closeRunWait(connection, runId, close.status(), close.closedAt());
        } else if (write instanceof AppendApproval append) {
            appendApproval(connection, runId, append.approval());
        } else if (write instanceof DecideApproval decide) {
            decideApproval(connection, runId, decide);
        } else if (write instanceof AppendRunAttempt append) {
            appendRunAttempt(connection, runId, append.attempt());
        } else {
            throw new IllegalArgumentException("不认识的写入类型：" + write.getClass().getName());
        }
        return true;
    }

    /**
     * 追加一条条目。
     *
     * @param connection 提交用的连接
     * @param entry      条目
     * @throws SQLException 执行失败
     */
    private void append(Connection connection, Entry entry) throws SQLException {
        String sql = "INSERT INTO " + entryTable
                + " (session_id, run_id, seq, turn_no, node_id, schema_version, type, payload, call_id, created_at)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, " + dialect.now() + ")";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(entry.sessionId()));
            statement.setLong(2, requiredId(entry.runId()));
            statement.setLong(3, entry.seq());
            statement.setInt(4, entry.turnNo());
            statement.setString(5, entry.nodeId());
            statement.setInt(6, ENTRY_SCHEMA_VERSION);
            statement.setString(7, entry.type().code());
            statement.setString(8, codec.encode(entry.payload()));
            statement.setString(9, callId(entry.payload()));
            statement.executeUpdate();
        }
    }

    /**
     * 工具调用与工具结果条目上的调用标识，其他条目为空。
     *
     * @param payload 条目内容
     * @return 调用标识或空
     */
    private static String callId(EntryPayload payload) {
        if (payload instanceof EntryPayload.ToolCallRequest call) {
            return call.callId();
        }
        if (payload instanceof EntryPayload.ToolResult result) {
            return result.callId();
        }
        if (payload instanceof EntryPayload.ApprovalRequested requested) {
            return requested.callId();
        }
        if (payload instanceof EntryPayload.ApprovalDecided decided) {
            return decided.callId();
        }
        return null;
    }

    /**
     * 追加一条待派发的工具台账行。
     *
     * @param connection 提交用的连接
     * @param runId      提交者的运行
     * @param record     台账行
     */
    private void appendToolLedger(Connection connection, RunId runId, ToolLedgerRecord record) {
        if (!record.runId().equals(runId)) {
            throw new IllegalArgumentException("台账行不属于本次提交的运行");
        }
        String sql = "INSERT INTO " + toolCallTable
                + " (run_id, call_id, tool_name, risk_level, replay_safe, status, idempotency_key, duration_ms)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(runId));
            statement.setString(2, record.callId());
            statement.setString(3, record.toolName());
            statement.setString(4, record.riskLevel().name());
            statement.setBoolean(5, record.replaySafe());
            statement.setString(6, record.status().name());
            statement.setString(7, record.idempotencyKey().value());
            statement.setInt(8, duration(record.durationMillis()));
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new StorageException(APPEND_TOOL_CALL_FAILED, exception);
        }
    }

    /**
     * 放行一条待派发的台账行：改成派发中。
     *
     * @param connection      提交用的连接
     * @param runId           提交者的运行
     * @param idempotencyKey  工具幂等键
     * @throws SQLException 执行失败
     */
    private void permitToolLedger(Connection connection, RunId runId, ToolIdempotencyKey idempotencyKey)
            throws SQLException {
        String sql = "UPDATE " + toolCallTable + " SET status = ? WHERE idempotency_key = ? AND run_id = ?"
                + " AND status = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, ToolLedgerStatus.DISPATCHING.name());
            statement.setString(2, idempotencyKey.value());
            statement.setLong(3, requiredId(runId));
            statement.setString(4, ToolLedgerStatus.PENDING.name());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException(PERMIT_TOOL_CALL_FAILED);
            }
        }
    }

    /**
     * 结束一条台账行：改成已结束并记下耗时。
     *
     * @param connection     提交用的连接
     * @param runId          提交者的运行
     * @param idempotencyKey 工具幂等键
     * @param durationMillis 调用耗时毫秒数
     * @throws SQLException 执行失败
     */
    private void finishToolLedger(Connection connection, RunId runId, ToolIdempotencyKey idempotencyKey,
            long durationMillis) throws SQLException {
        String sql = "UPDATE " + toolCallTable + " SET status = ?, duration_ms = ? WHERE idempotency_key = ?"
                + " AND run_id = ? AND status <> ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, ToolLedgerStatus.FINISHED.name());
            statement.setInt(2, duration(durationMillis));
            statement.setString(3, idempotencyKey.value());
            statement.setLong(4, requiredId(runId));
            statement.setString(5, ToolLedgerStatus.FINISHED.name());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException(FINISH_TOOL_CALL_FAILED);
            }
        }
    }

    /**
     * 从结果集读一条台账行。
     *
     * @param runId  运行标识
     * @param result 结果集，当前行是台账
     * @return 台账行
     * @throws SQLException 读取失败
     */
    private static ToolLedgerRecord toolLedger(RunId runId, ResultSet result) throws SQLException {
        String callId = result.getString("call_id");
        return new ToolLedgerRecord(runId, callId, result.getString("tool_name"),
                RiskLevel.valueOf(result.getString("risk_level")), result.getBoolean("replay_safe"),
                ToolLedgerStatus.valueOf(result.getString("status")), new ToolIdempotencyKey(runId, callId),
                result.getLong("duration_ms"));
    }

    /**
     * 耗时转数据库的毫秒列，超出整数范围时取上限。
     *
     * @param durationMillis 耗时毫秒数
     * @return 毫秒列的值
     */
    private static int duration(long durationMillis) {
        return (int) Math.min(durationMillis, Integer.MAX_VALUE);
    }

    /**
     * 更新运行记录。运行已经进入终态时不更新，返回 false 让整批提交回滚。
     *
     * @param connection 提交用的连接
     * @param run        新的运行记录
     * @return 更新了一行时为 true
     * @throws SQLException 执行失败
     */
    private boolean update(Connection connection, RunRecord run) throws SQLException {
        String sql = "UPDATE " + runTable + " SET status = ?, finish_cause = ?, turn_count = ?, interruptions = ?,"
                + " token_in = ?, token_out = ?, finished_at = ? WHERE id = ? AND status NOT IN (?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, run.status().name());
            statement.setString(2, run.finishCause() == null ? null : run.finishCause().name());
            statement.setInt(3, run.turnCount());
            statement.setInt(4, run.interruptions());
            statement.setInt(5, run.usage().inputTokens());
            statement.setInt(6, run.usage().outputTokens());
            statement.setObject(7, run.finishedAt() == null ? null : local(run.finishedAt()));
            statement.setLong(8, requiredId(run.runId()));
            statement.setString(9, RunStatus.COMPLETED.name());
            statement.setString(10, RunStatus.FAILED.name());
            statement.setString(11, RunStatus.CANCELLED.name());
            return statement.executeUpdate() == 1;
        }
    }

    /**
     * 更新运行上暂存的生成中文本：只碰这一列，空串写成空值。
     *
     * @param connection 提交用的连接
     * @param runId      提交者的运行
     * @param text       暂存文本
     * @throws SQLException 执行失败
     */
    private void updateProgress(Connection connection, RunId runId, String text) throws SQLException {
        String sql = "UPDATE " + runTable + " SET progress_text = ? WHERE id = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, text.isEmpty() ? null : text);
            statement.setLong(2, requiredId(runId));
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("更新生成中文本失败：运行不存在，整批回滚");
            }
        }
    }

    /**
     * 开启一次等待：写入等待记录，消费已经提前到达的信号，并把运行的唤醒时间设为截止时间或最早信号到达时间。
     *
     * @param connection 提交用的连接
     * @param runId      提交者的运行
     * @param wait       等待记录
     * @throws SQLException 执行失败
     */
    private void openRunWait(Connection connection, RunId runId, RunWaitRecord wait) throws SQLException {
        if (!wait.runId().equals(runId)) {
            throw new IllegalArgumentException("等待记录不属于本次提交的运行");
        }
        long id = requiredId(runId);
        lockRun(connection, id);
        String openSql = "SELECT 1 FROM " + waitTable + " WHERE run_id = ? AND closed_at IS NULL";
        try (PreparedStatement statement = connection.prepareStatement(openSql)) {
            statement.setLong(1, id);
            try (ResultSet result = statement.executeQuery()) {
                if (result.next()) {
                    throw new IllegalStateException("运行已经有未关闭的等待：" + runId);
                }
            }
        }
        String update = "UPDATE " + waitTable + " SET signal_keys = ?, deadline = ?, checkpoint = ?, reason = ?,"
                + " status = ?, created_at = ?, closed_at = NULL WHERE run_id = ? AND closed_at IS NOT NULL";
        int updated;
        try (PreparedStatement statement = connection.prepareStatement(update)) {
            statement.setString(1, encodeSignalKeys(wait.signalKeys()));
            statement.setObject(2, wait.deadline() == null ? null : local(wait.deadline()));
            statement.setString(3, wait.checkpoint());
            statement.setString(4, wait.reason());
            statement.setString(5, wait.status());
            statement.setObject(6, local(wait.createdAt()));
            statement.setLong(7, id);
            updated = statement.executeUpdate();
        }
        if (updated == 0) {
            String insert = "INSERT INTO " + waitTable
                    + " (run_id, signal_keys, deadline, checkpoint, reason, status, created_at)"
                    + " VALUES (?, ?, ?, ?, ?, ?, ?)";
            try (PreparedStatement statement = connection.prepareStatement(insert)) {
                statement.setLong(1, id);
                statement.setString(2, encodeSignalKeys(wait.signalKeys()));
                statement.setObject(3, wait.deadline() == null ? null : local(wait.deadline()));
                statement.setString(4, wait.checkpoint());
                statement.setString(5, wait.reason());
                statement.setString(6, wait.status());
                statement.setObject(7, local(wait.createdAt()));
                statement.executeUpdate();
            }
        }
        Instant earliest = consumeEarlySignals(connection, id, wait);
        if (earliest != null) {
            try (PreparedStatement statement = connection.prepareStatement(
                    "UPDATE " + waitTable + " SET status = ? WHERE run_id = ? AND closed_at IS NULL")) {
                statement.setString(1, "SIGNALED");
                statement.setLong(2, id);
                statement.executeUpdate();
            }
        }
        Instant wakeAt = earliest == null ? wait.deadline() : earliest(wait.deadline(), earliest);
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE " + runTable + " SET wake_at = ? WHERE id = ?")) {
            statement.setObject(1, wakeAt == null ? null : local(wakeAt));
            statement.setLong(2, id);
            statement.executeUpdate();
        }
    }

    /**
     * 消费等待信号键集合里已经提前到达的信号，返回最早到达时间。
     *
     * @param connection 提交用的连接
     * @param runId      运行主键
     * @param wait       等待记录
     * @return 最早到达时间，没有提前信号时为空
     * @throws SQLException 执行失败
     */
    private Instant consumeEarlySignals(Connection connection, long runId, RunWaitRecord wait) throws SQLException {
        String select = "SELECT signal_key, delivered_at FROM " + signalTable
                + " WHERE run_id = ? AND consumed_at IS NULL FOR UPDATE";
        List<String> matched = new ArrayList<>(wait.signalKeys().size());
        Instant earliest = null;
        try (PreparedStatement statement = connection.prepareStatement(select)) {
            statement.setLong(1, runId);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    String key = result.getString("signal_key");
                    if (!wait.signalKeys().contains(key)) {
                        continue;
                    }
                    matched.add(key);
                    Instant deliveredAt = instant(result, "delivered_at");
                    if (earliest == null || deliveredAt.isBefore(earliest)) {
                        earliest = deliveredAt;
                    }
                }
            }
        }
        if (matched.isEmpty()) {
            return null;
        }
        String consume = "UPDATE " + signalTable + " SET consumed_at = ?"
                + " WHERE run_id = ? AND signal_key = ? AND consumed_at IS NULL";
        try (PreparedStatement statement = connection.prepareStatement(consume)) {
            for (String key : matched) {
                statement.setObject(1, local(wait.createdAt()));
                statement.setLong(2, runId);
                statement.setString(3, key);
                statement.executeUpdate();
            }
        }
        return earliest;
    }

    /**
     * 取两个时间里较早的一个，其中一个为空时取另一个。
     *
     * @param first  第一个时间，可空
     * @param second 第二个时间，可空
     * @return 较早的时间，两个都为空时为空
     */
    private static Instant earliest(Instant first, Instant second) {
        if (first == null) {
            return second;
        }
        if (second == null) {
            return first;
        }
        return first.isBefore(second) ? first : second;
    }

    /**
     * 关闭本次运行的等待，清除唤醒时间，并把还没消费的信号标记为已消费。
     *
     * @param connection 提交用的连接
     * @param runId      提交者的运行
     * @param status     关闭后的等待状态
     * @param closedAt   关闭时间
     * @throws SQLException 执行失败
     */
    private void closeRunWait(Connection connection, RunId runId, String status, Instant closedAt)
            throws SQLException {
        lockRun(connection, requiredId(runId));
        String update = "UPDATE " + waitTable + " SET status = ?, closed_at = ?"
                + " WHERE run_id = ? AND closed_at IS NULL";
        try (PreparedStatement statement = connection.prepareStatement(update)) {
            statement.setString(1, status);
            statement.setObject(2, local(closedAt));
            statement.setLong(3, requiredId(runId));
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("关闭等待失败：运行没有未关闭的等待，整批回滚");
            }
        }
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE " + runTable + " SET wake_at = NULL WHERE id = ?")) {
            statement.setLong(1, requiredId(runId));
            statement.executeUpdate();
        }
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE " + signalTable + " SET consumed_at = ? WHERE run_id = ? AND consumed_at IS NULL")) {
            statement.setObject(1, local(closedAt));
            statement.setLong(2, requiredId(runId));
            statement.executeUpdate();
        }
    }

    /**
     * 追加一条待确认的审批。
     *
     * @param connection 提交用的连接
     * @param runId      提交者的运行
     * @param approval   审批记录
     * @throws SQLException 执行失败
     */
    private void appendApproval(Connection connection, RunId runId, ApprovalRecord approval) throws SQLException {
        if (!approval.runId().equals(runId)) {
            throw new IllegalArgumentException("审批记录不属于本次提交的运行");
        }
        String sql = "INSERT INTO " + approvalTable
                + " (run_id, call_id, tool_name, parameters, suggestion, risk_level, status, approver_ref,"
                + " decided_at, decision_reason, deadline, scope_ref, created_at)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(runId));
            statement.setString(2, approval.callId());
            statement.setString(3, approval.toolName());
            statement.setString(4, approval.parameters());
            statement.setString(5, approval.suggestion());
            statement.setString(6, approval.riskLevel().name());
            statement.setString(7, approval.status());
            statement.setString(8, approval.approverRef());
            statement.setObject(9, approval.decidedAt() == null ? null : local(approval.decidedAt()));
            statement.setString(10, approval.decisionReason());
            statement.setObject(11, approval.deadline() == null ? null : local(approval.deadline()));
            statement.setString(12, approval.scopeRef());
            statement.setObject(13, local(approval.createdAt()));
            statement.executeUpdate();
        }
    }

    /**
     * 记录审批决定：只能从待确认流转一次。
     *
     * @param connection 提交用的连接
     * @param runId      提交者的运行
     * @param decide     决定内容
     * @throws SQLException 执行失败
     */
    private void decideApproval(Connection connection, RunId runId, DecideApproval decide) throws SQLException {
        String sql = "UPDATE " + approvalTable
                + " SET status = ?, approver_ref = ?, decision_reason = ?, decided_at = ?"
                + " WHERE run_id = ? AND call_id = ? AND status = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, decide.status());
            statement.setString(2, decide.approverRef());
            statement.setString(3, decide.reason() == null ? "" : decide.reason());
            statement.setObject(4, local(decide.decidedAt()));
            statement.setLong(5, requiredId(runId));
            statement.setString(6, decide.callId());
            statement.setString(7, ApprovalStatus.PENDING.code());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("记录审批决定失败：审批不存在或已经决定，整批回滚");
            }
        }
    }

    /**
     * 追加一条运行尝试。
     *
     * @param connection 提交用的连接
     * @param runId      提交者的运行
     * @param attempt    尝试记录
     * @throws SQLException 执行失败
     */
    private void appendRunAttempt(Connection connection, RunId runId, RunAttemptRecord attempt) throws SQLException {
        if (!attempt.runId().equals(runId)) {
            throw new IllegalArgumentException("尝试记录不属于本次提交的运行");
        }
        String sql = "INSERT INTO " + attemptTable
                + " (run_id, attempt_no, model, error_category, token_in, token_out, config_hash, skill_hash,"
                + " started_at, finished_at, result_ref, output, output_truncated)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(runId));
            statement.setInt(2, attempt.attemptNo());
            statement.setString(3, attempt.model());
            statement.setString(4, attempt.errorCategory());
            statement.setInt(5, attempt.usage().inputTokens());
            statement.setInt(6, attempt.usage().outputTokens());
            statement.setString(7, attempt.configHash());
            statement.setString(8, attempt.skillHash());
            statement.setObject(9, local(attempt.startedAt()));
            statement.setObject(10, attempt.finishedAt() == null ? null : local(attempt.finishedAt()));
            statement.setString(11, attempt.resultRef());
            statement.setString(12, attempt.output());
            statement.setBoolean(13, attempt.outputTruncated());
            statement.executeUpdate();
        }
    }

    /**
     * 从结果集读任务。
     *
     * @param result 结果集，当前行是任务
     * @return 任务记录
     * @throws SQLException 读取失败
     */
    private static TaskRecord task(ResultSet result) throws SQLException {
        return new TaskRecord(Long.toString(result.getLong("task_id")),
                new SessionId(Long.toString(result.getLong("session_id"))), result.getString("agent_key"),
                result.getString("caller_ref"), result.getString("scope_ref"), result.getString("goal"),
                result.getString("acceptance"), instant(result, "created_at"), instant(result, "closed_at"));
    }

    /**
     * 从结果集读等待记录。
     *
     * @param result 结果集，当前行是等待
     * @return 等待记录
     * @throws SQLException 读取失败
     */
    private RunWaitRecord wait(ResultSet result) throws SQLException {
        return new RunWaitRecord(new RunId(Long.toString(result.getLong("run_id"))),
                decodeSignalKeys(result.getString("signal_keys")), instant(result, "deadline"),
                result.getString("checkpoint"), result.getString("reason"), result.getString("status"),
                instant(result, "created_at"), instant(result, "closed_at"));
    }

    /**
     * 对账记录的列清单。
     *
     * @return 逗号分隔的列名
     */
    private static String reconciliationColumns() {
        return "run_id, call_id, tool_name, parameters, idempotency_key, decision, decided_by, decision_reason,"
                + " scope_ref, decided_at";
    }

    /**
     * 从结果集读一条对账记录。
     *
     * @param result 结果集，当前行是对账记录
     * @return 对账记录
     * @throws SQLException 读取失败
     */
    private static ReconciliationRecord reconciliation(ResultSet result) throws SQLException {
        return new ReconciliationRecord(new RunId(Long.toString(result.getLong("run_id"))),
                result.getString("call_id"), result.getString("tool_name"), result.getString("parameters"),
                result.getString("idempotency_key"),
                ReconciliationDecision.fromCode(result.getString("decision")), result.getString("decided_by"),
                result.getString("decision_reason"), result.getString("scope_ref"), instant(result, "decided_at"));
    }

    /**
     * 从结果集读审批。
     *
     * @param result 结果集，当前行是审批
     * @return 审批记录
     * @throws SQLException 读取失败
     */
    private static ApprovalRecord approval(ResultSet result) throws SQLException {
        return new ApprovalRecord(new RunId(Long.toString(result.getLong("run_id"))), result.getString("call_id"),
                result.getString("tool_name"), result.getString("parameters"), result.getString("suggestion"),
                RiskLevel.valueOf(result.getString("risk_level")), result.getString("status"),
                result.getString("approver_ref"), instant(result, "decided_at"), result.getString("decision_reason"),
                instant(result, "deadline"), result.getString("scope_ref"), instant(result, "created_at"));
    }

    /**
     * 从结果集读运行尝试。
     *
     * @param result 结果集，当前行是尝试
     * @return 尝试记录
     * @throws SQLException 读取失败
     */
    private static RunAttemptRecord attempt(ResultSet result) throws SQLException {
        return new RunAttemptRecord(new RunId(Long.toString(result.getLong("run_id"))),
                result.getInt("attempt_no"), result.getString("model"), result.getString("error_category"),
                new Usage(result.getInt("token_in"), result.getInt("token_out")), result.getString("config_hash"),
                result.getString("skill_hash"), instant(result, "started_at"), instant(result, "finished_at"),
                result.getString("result_ref"), result.getString("output"), result.getBoolean("output_truncated"));
    }

    /**
     * 从结果集读配额用量。
     *
     * @param result 结果集，当前行是配额用量
     * @return 配额用量
     * @throws SQLException 读取失败
     */
    private static QuotaUsage quotaUsage(ResultSet result) throws SQLException {
        return new QuotaUsage(result.getString("scope_ref"), result.getString("caller_ref"),
                instant(result, "period_start"), result.getInt("runs"), result.getLong("tokens"),
                instant(result, "updated_at"));
    }

    /**
     * 从结果集读大对象。
     *
     * @param result 结果集，当前行是大对象
     * @return 大对象记录
     * @throws SQLException 读取失败
     */
    private static BlobRecord blob(ResultSet result) throws SQLException {
        return new BlobRecord(result.getString("sha256"), result.getString("content_type"),
                result.getLong("size_bytes"), result.getString("content"), result.getString("storage_ref"),
                instant(result, "created_at"));
    }

    /**
     * 把信号键编码成 JSON 文本。
     *
     * @param keys 信号键
     * @return JSON 文本
     */
    private String encodeSignalKeys(List<String> keys) {
        return codec.encode(Map.of("keys", keys));
    }

    /**
     * 从 JSON 文本还原信号键。
     *
     * @param json JSON 文本
     * @return 信号键列表
     */
    private List<String> decodeSignalKeys(String json) {
        if (json == null || json.isBlank()) {
            return List.of();
        }
        Map<?, ?> decoded = codec.decode(json, Map.class);
        Object value = decoded.get("keys");
        if (!(value instanceof List<?> items)) {
            throw new IllegalStateException("等待记录里的信号键不是数组");
        }
        List<String> keys = new ArrayList<>(items.size());
        for (Object item : items) {
            if (!(item instanceof String key)) {
                throw new IllegalStateException("等待记录里的信号键不是字符串");
            }
            keys.add(key);
        }
        return keys;
    }

    /**
     * 任务表的列清单。
     *
     * @return 逗号分隔的列名
     */
    private static String taskColumns() {
        return "task_id, session_id, agent_key, caller_ref, scope_ref, goal, acceptance, created_at, closed_at";
    }

    /**
     * 等待表的列清单。
     *
     * @return 逗号分隔的列名
     */
    private static String waitColumns() {
        return "run_id, signal_keys, deadline, checkpoint, reason, status, created_at, closed_at";
    }

    /**
     * 审批表的列清单。
     *
     * @return 逗号分隔的列名
     */
    private static String approvalColumns() {
        return "run_id, call_id, tool_name, parameters, suggestion, risk_level, status, approver_ref, decided_at,"
                + " decision_reason, deadline, scope_ref, created_at";
    }

    /**
     * 运行尝试表的列清单。
     *
     * @return 逗号分隔的列名
     */
    private static String attemptColumns() {
        return "run_id, attempt_no, model, error_category, token_in, token_out, config_hash, skill_hash,"
                + " started_at, finished_at, result_ref, output, output_truncated";
    }

    /**
     * 配额用量表的列清单。
     *
     * @return 逗号分隔的列名
     */
    private static String quotaColumns() {
        return "scope_ref, caller_ref, period_start, runs, tokens, updated_at";
    }

    /**
     * 大对象表的列清单。
     *
     * @return 逗号分隔的列名
     */
    private static String blobColumns() {
        return "sha256, content_type, size_bytes, content, storage_ref, created_at";
    }

    /**
     * 配额用量的原子累加语句。MySQL 与 PostgreSQL 的冲突处理写法不同。
     *
     * @return 带占位符的 SQL
     */
    private String quotaUpsert() {
        String insert = "INSERT INTO " + quotaTable
                + " (scope_ref, caller_ref, period_start, runs, tokens, updated_at) VALUES (?, ?, ?, ?, ?, ?)";
        if (dialect == SqlDialect.MYSQL) {
            return insert + " ON DUPLICATE KEY UPDATE runs = runs + VALUES(runs),"
                    + " tokens = tokens + VALUES(tokens), caller_ref = VALUES(caller_ref),"
                    + " updated_at = VALUES(updated_at)";
        }
        return insert + " ON CONFLICT (scope_ref, period_start) DO UPDATE SET runs = " + quotaTable + ".runs"
                + " + EXCLUDED.runs, tokens = " + quotaTable + ".tokens + EXCLUDED.tokens,"
                + " caller_ref = EXCLUDED.caller_ref, updated_at = EXCLUDED.updated_at";
    }

    /**
     * 释放执行权：清掉会话行上的当前运行、持有者令牌与租约。
     *
     * @param connection 提交用的连接
     * @param sessionId  会话标识
     * @param runId      提交者的运行
     * @param token      持有者令牌
     * @throws SQLException 执行失败
     */
    private void release(Connection connection, SessionId sessionId, RunId runId, HolderToken token)
            throws SQLException {
        String sql = "UPDATE " + sessionTable + " SET active_run_id = NULL, owner_token = NULL, lease_until = NULL"
                + " WHERE id = ? AND active_run_id = ? AND owner_token = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(sessionId));
            statement.setLong(2, requiredId(runId));
            statement.setString(3, token.value());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("释放执行权失败：持有者条件不匹配，整批回滚");
            }
        }
    }

    /**
     * 从结果集读会话。
     *
     * @param result 结果集，当前行是会话
     * @return 会话记录
     * @throws SQLException 读取失败
     */
    private static SessionRecord session(ResultSet result) throws SQLException {
        return new SessionRecord(new SessionId(Long.toString(result.getLong("id"))), result.getString("agent_key"),
                result.getString("owner_ref"), instant(result, "created_at"));
    }

    /**
     * 从结果集读运行。
     *
     * @param result 结果集，当前行是运行
     * @return 运行记录
     * @throws SQLException 读取失败
     */
    private static RunRecord run(ResultSet result) throws SQLException {
        String cause = result.getString("finish_cause");
        long resumeFrom = result.getLong("resume_from_run_id");
        RunId resumeFromRunId = result.wasNull() ? null : new RunId(Long.toString(resumeFrom));
        long resumeSeq = result.getLong("resume_seq");
        if (result.wasNull()) {
            resumeSeq = 0L;
        }
        String quotaBinding = result.getString("quota_bind_state");
        return new RunRecord(new RunId(Long.toString(result.getLong("id"))),
                new SessionId(Long.toString(result.getLong("session_id"))),
                RunStatus.valueOf(result.getString("status")), result.getString("caller_ref"),
                result.getString("request_id"), new ConfigSnapshotHash(result.getString("config_hash")),
                result.getString("input_text"), cause == null ? null : FinishCause.valueOf(cause),
                result.getInt("turn_count"), result.getInt("interruptions"),
                new Usage(result.getInt("token_in"), result.getInt("token_out")),
                instant(result, "created_at"), instant(result, "finished_at"), result.getString("scope_ref"),
                resumeFromRunId, resumeSeq, result.getString("quota_reservation_id"),
                quotaBinding == null ? QuotaBindingState.NONE : QuotaBindingState.valueOf(quotaBinding));
    }

    /**
     * 从结果集读条目，内容经 JSON 端口还原。
     *
     * @param result 结果集，当前行是条目
     * @return 条目
     * @throws SQLException 读取失败
     */
    private Entry entry(ResultSet result) throws SQLException {
        EntryType type = EntryType.fromCode(result.getString("type"));
        EntryPayload payload = codec.decode(result.getString("payload"), payloadType(type));
        return new Entry(new SessionId(Long.toString(result.getLong("session_id"))),
                new RunId(Long.toString(result.getLong("run_id"))), result.getLong("seq"), result.getInt("turn_no"),
                result.getString("node_id"), payload);
    }

    /**
     * 运行记录的列清单。
     *
     * @return 逗号分隔的列名
     */
    private static String runColumns() {
        return "id, session_id, status, caller_ref, request_id, config_hash, input_text, finish_cause, turn_count,"
                + " interruptions, token_in, token_out, created_at, finished_at, scope_ref, resume_from_run_id,"
                + " resume_seq, quota_reservation_id, quota_bind_state";
    }

    /**
     * 条目类型对应的内容类型。
     *
     * @param type 条目类型
     * @return 内容类型
     */
    private static Class<? extends EntryPayload> payloadType(EntryType type) {
        return switch (type) {
            case SESSION_CREATED -> EntryPayload.SessionCreated.class;
            case RUN_STARTED -> EntryPayload.RunStarted.class;
            case RUN_RESUMED -> EntryPayload.RunResumed.class;
            case ROUTE_DECIDED -> EntryPayload.RouteDecided.class;
            case SKILL_LOADED -> EntryPayload.SkillLoaded.class;
            case SKILL_UNLOADED -> EntryPayload.SkillUnloaded.class;
            case MESSAGE_USER -> EntryPayload.UserMessage.class;
            case MESSAGE_ASSISTANT -> EntryPayload.AssistantMessage.class;
            case TOOL_CALL -> EntryPayload.ToolCallRequest.class;
            case TOOL_RESULT -> EntryPayload.ToolResult.class;
            case RUN_FINISHED -> EntryPayload.RunFinished.class;
            case SUMMARY_COMPACTION -> EntryPayload.SummaryCompaction.class;
            case APPROVAL_REQUESTED -> EntryPayload.ApprovalRequested.class;
            case APPROVAL_DECIDED -> EntryPayload.ApprovalDecided.class;
            case RECONCILIATION_DECIDED -> EntryPayload.ReconciliationDecided.class;
            case STAGE_STARTED -> EntryPayload.StageStarted.class;
            case STAGE_FINISHED -> EntryPayload.StageFinished.class;
            case NODE_STARTED -> EntryPayload.NodeStarted.class;
            case NODE_FINISHED -> EntryPayload.NodeFinished.class;
            default -> throw new IllegalArgumentException("没有这个条目类型：" + type);
        };
    }

    /**
     * 取一条自己管理事务的连接，并显式打开自动提交。宿主数据源即使默认关闭自动提交，单条写入也会立即提交。
     *
     * @return 连接
     * @throws SQLException 建连或设置失败
     */
    private Connection openForWrite() throws SQLException {
        Connection connection = openConnection();
        connection.setAutoCommit(true);
        return connection;
    }

    /**
     * 取一条连接：连接获取超时或连接池暂时耗尽时按背压做有限重试，仍失败才把异常交给调用方升级为存储失败。
     * 连接池耗尽时每个调用各等一小段再试，不会让正在提交的运行在同一时刻集体停手。
     *
     * @return 连接
     * @throws SQLException 重试之后仍然取不到连接
     */
    private Connection openConnection() throws SQLException {
        SQLException last = null;
        for (int attempt = 1; attempt <= RETRY_ATTEMPTS; attempt++) {
            try {
                return dataSource.getConnection();
            } catch (SQLException exception) {
                last = exception;
                if (!transientError(exception) || attempt == RETRY_ATTEMPTS) {
                    throw exception;
                }
                pause(attempt);
            }
        }
        throw last;
    }

    /**
     * 判断一个错误是不是可以按背压重试的瞬时错误：连接暂不可用、锁等待超时、死锁或序列化冲突。
     *
     * @param exception SQL 异常
     * @return 可以重试时为 true
     */
    private static boolean transientError(SQLException exception) {
        if (exception instanceof SQLTransientException) {
            return true;
        }
        String state = exception.getSQLState();
        if (state != null && (state.startsWith("08") || state.startsWith("40") || "55P03".equals(state))) {
            return true;
        }
        return exception.getErrorCode() == MYSQL_LOCK_WAIT_TIMEOUT
                || exception.getErrorCode() == MYSQL_DEADLOCK;
    }

    /**
     * 第 n 次重试之前等待一小段时间，给连接池或持锁方腾出空间；加入抖动，避免所有调用方在同一刻集体重试。
     *
     * @param attempt 第几次尝试
     */
    private static void pause(int attempt) {
        try {
            long base = RETRY_BACKOFF_MILLIS * attempt;
            Thread.sleep(base + ThreadLocalRandom.current().nextLong(RETRY_BACKOFF_MILLIS));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new StorageException(RETRY_INTERRUPTED, exception);
        }
    }

    /**
     * 执行一段可能抛出瞬时 SQL 错误的操作，按背压做有限重试；重试用尽或非瞬时错误时升级为存储失败。
     *
     * @param failureMessage 存储失败的说明
     * @param call           操作
     * @param <T>            返回类型
     * @return 操作结果
     * @throws StorageException 存储错误
     */
    private <T> T withTransientRetry(String failureMessage, SqlCall<T> call) {
        for (int attempt = 1; ; attempt++) {
            try {
                return call.run();
            } catch (SQLException exception) {
                if (!transientError(exception) || attempt == RETRY_ATTEMPTS) {
                    throw new StorageException(failureMessage, exception);
                }
                pause(attempt);
            }
        }
    }

    /**
     * 一段可能抛出 SQL 异常的操作。
     *
     * @param <T> 返回类型
     */
    @FunctionalInterface
    private interface SqlCall<T> {

        /**
         * 执行操作。
         *
         * @return 操作结果
         * @throws SQLException 执行失败
         */
        T run() throws SQLException;
    }

    /**
     * 提交完成后恢复自动提交。连接随后关闭，恢复失败不改变已经提交的结果。
     *
     * @param connection 提交用的连接
     */
    private static void restoreAutoCommit(Connection connection) {
        try {
            connection.setAutoCommit(true);
        } catch (SQLException exception) {
            // 连接随后关闭，恢复失败不改变已经提交的结果。
        }
    }

    /**
     * 回滚并保留原始异常。
     *
     * @param connection 提交用的连接
     * @param original   原始异常
     */
    private static void rollback(Connection connection, Exception original) {
        try {
            connection.rollback();
        } catch (SQLException exception) {
            original.addSuppressed(new IllegalStateException(ROLLBACK_FAILED, exception));
        }
    }

    /**
     * 识别数据库方言。
     *
     * @param dataSource 数据源
     * @return 方言
     */
    private static SqlDialect detectDialect(DataSource dataSource) {
        try (Connection connection = dataSource.getConnection()) {
            return SqlDialect.detect(connection.getMetaData().getDatabaseProductName());
        } catch (SQLException exception) {
            throw new IllegalStateException(CONNECTION_FAILED, exception);
        }
    }

    /**
     * 把标识文本转成数字，不是数字时返回空。
     *
     * @param value 标识文本
     * @return 数字，不是数字时为空
     */
    private static Long numeric(String value) {
        try {
            return Long.valueOf(value);
        } catch (NumberFormatException exception) {
            return null;
        }
    }

    /**
     * 标识转数据库主键。
     *
     * @param id 标识
     * @return 主键数字
     */
    private static long requiredId(Object id) {
        String value;
        if (id instanceof SessionId sessionId) {
            value = sessionId.value();
        } else if (id instanceof RunId runId) {
            value = runId.value();
        } else {
            throw new IllegalArgumentException("不认识的标识类型：" + id.getClass().getName());
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("标识不是数据库分配的数字：" + value, exception);
        }
    }

    /**
     * 从结果集读时间列并转成瞬时。
     *
     * @param result 结果集
     * @param column 列名
     * @return 瞬时，为空时为空
     * @throws SQLException 读取失败
     */
    private static Instant instant(ResultSet result, String column) throws SQLException {
        LocalDateTime value = result.getObject(column, LocalDateTime.class);
        return value == null ? null : value.atZone(ZoneId.systemDefault()).toInstant();
    }

    /**
     * 瞬时转数据库时间。
     *
     * @param instant 瞬时
     * @return 数据库时间
     */
    private static LocalDateTime local(Instant instant) {
        return LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
    }

    /**
     * 时长转微秒。
     *
     * @param duration 时长
     * @return 微秒数
     */
    private static long micros(Duration duration) {
        return duration.toNanos() / NANOS_PER_MICRO;
    }
}
