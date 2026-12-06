package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.AdmissionResult;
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
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunInputRecord;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.StorageException;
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
                + " WHERE status = ? ORDER BY created_at, id LIMIT ?";
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, RunStatus.QUEUED.name());
            statement.setInt(2, limit);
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
     * 幂等键命中时比较受理内容：用户输入必须一致。一次性运行每次建私有会话，会话不参与比较。
     *
     * @param existing 已有的运行
     * @param draft    这次受理的内容
     * @return 内容一致时为 true
     */
    private static boolean sameContent(RunRecord existing, RunDraft draft) {
        return existing.input().equals(draft.input());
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
                + " token_out, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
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
            statement.executeUpdate();
            try (ResultSet keys = statement.getGeneratedKeys()) {
                if (!keys.next()) {
                    throw new IllegalStateException(ADMIT_FAILED + "：数据库没有返回标识");
                }
                return new RunRecord(new RunId(Long.toString(keys.getLong(1))), sessionId, RunStatus.QUEUED,
                        draft.callerRef(), draft.requestId(), draft.configHash(), draft.input(), null, NO_TURNS,
                        NO_TURNS, Usage.NONE, draft.createdAt(), null);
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
                + " AND id < ?)";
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
                + " WHERE session_id = ? AND status = ? ORDER BY created_at, id LIMIT 1";
        Long id = numeric(sessionId.value());
        if (id == null) {
            return Optional.empty();
        }
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, id);
            statement.setString(2, RunStatus.QUEUED.name());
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
        String sql = "SELECT session_id, run_id, seq, turn_no, type, payload FROM " + entryTable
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
                + " (session_id, run_id, seq, turn_no, schema_version, type, payload, call_id, created_at)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, " + dialect.now() + ")";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, requiredId(entry.sessionId()));
            statement.setLong(2, requiredId(entry.runId()));
            statement.setLong(3, entry.seq());
            statement.setInt(4, entry.turnNo());
            statement.setInt(5, ENTRY_SCHEMA_VERSION);
            statement.setString(6, entry.type().code());
            statement.setString(7, codec.encode(entry.payload()));
            statement.setString(8, callId(entry.payload()));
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
        return new RunRecord(new RunId(Long.toString(result.getLong("id"))),
                new SessionId(Long.toString(result.getLong("session_id"))),
                RunStatus.valueOf(result.getString("status")), result.getString("caller_ref"),
                result.getString("request_id"), new ConfigSnapshotHash(result.getString("config_hash")),
                result.getString("input_text"), cause == null ? null : FinishCause.valueOf(cause),
                result.getInt("turn_count"), result.getInt("interruptions"),
                new Usage(result.getInt("token_in"), result.getInt("token_out")),
                instant(result, "created_at"), instant(result, "finished_at"));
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
                payload);
    }

    /**
     * 运行记录的列清单。
     *
     * @return 逗号分隔的列名
     */
    private static String runColumns() {
        return "id, session_id, status, caller_ref, request_id, config_hash, input_text, finish_cause, turn_count,"
                + " interruptions, token_in, token_out, created_at, finished_at";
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
            case MESSAGE_USER -> EntryPayload.UserMessage.class;
            case MESSAGE_ASSISTANT -> EntryPayload.AssistantMessage.class;
            case TOOL_CALL -> EntryPayload.ToolCallRequest.class;
            case TOOL_RESULT -> EntryPayload.ToolResult.class;
            case RUN_FINISHED -> EntryPayload.RunFinished.class;
            case SUMMARY_COMPACTION -> EntryPayload.SummaryCompaction.class;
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
