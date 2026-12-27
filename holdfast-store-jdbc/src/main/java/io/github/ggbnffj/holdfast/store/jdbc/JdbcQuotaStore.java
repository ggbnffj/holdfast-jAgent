package io.github.ggbnffj.holdfast.store.jdbc;

import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.StorageException;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * 配额的 JDBC 适配器：以事务与行锁完成原子预占、结算与释放。
 *
 * 职责说明：
 * 使用 agent_quota_usage 记录周期内的运行次数与 token，使用 agent_quota_lease 记录每次运行的预占凭据与并发占用。
 * 预占时先锁定用量行，再统计未结算的凭据数，检查运行次数、token 与并发上限，通过后写入凭据并累加计数。
 * 结算与释放按凭据删除，因此重复调用幂等。数据库错误统一抛出 StorageException，由受理方按故障姿态处理。
 *
 * 约束说明：
 * 表名由表前缀加固定后缀组成，前缀在构造时校验。所有写操作在同一个连接的事务里完成；并发插入用量行时
 * 依靠唯一键冲突触发有限次重试，不做先查后写。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class JdbcQuotaStore implements QuotaStore {

    /** 用量表后缀。 */
    private static final String USAGE_SUFFIX = "_quota_usage";

    /** 预占凭据表后缀。 */
    private static final String LEASE_SUFFIX = "_quota_lease";

    /** 并发插入冲突时的最大重试次数。 */
    private static final int MAX_RETRIES = 3;

    /** 默认表前缀。 */
    private static final String DEFAULT_PREFIX = "agent";

    /** 数据源。 */
    private final DataSource dataSource;

    /** 用量表名。 */
    private final String usageTable;

    /** 预占凭据表名。 */
    private final String leaseTable;

    /**
     * 用数据源与表前缀构造。
     *
     * @param dataSource 数据源
     * @param tablePrefix 表前缀，空白时取默认的 agent
     */
    public JdbcQuotaStore(DataSource dataSource, String tablePrefix) {
        this.dataSource = Objects.requireNonNull(dataSource, "数据源不能为空");
        String prefix = tablePrefix == null || tablePrefix.isBlank() ? DEFAULT_PREFIX : tablePrefix.strip();
        this.usageTable = prefix + USAGE_SUFFIX;
        this.leaseTable = prefix + LEASE_SUFFIX;
    }

    /**
     * 检查并原子预占一次运行。
     *
     * @param request 预占请求
     * @return 预占结论
     * @throws StorageException 数据库读写失败
     */
    @Override
    public Decision reserve(Request request) {
        Objects.requireNonNull(request, "预占请求不能为空");
        for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
            try {
                return reserveOnce(request);
            } catch (SQLException exception) {
                if (!duplicateKey(exception) || attempt == MAX_RETRIES - 1) {
                    throw new StorageException("预占配额失败", exception);
                }
            }
        }
        throw new StorageException("预占配额失败：并发插入用量行重试超限");
    }

    /**
     * 把临时预占凭据重命名为运行标识，在一个事务里完成。
     *
     * @param reservationId 临时预占凭据
     * @param runId         运行标识
     * @throws StorageException 凭据不存在、运行标识已被占用或数据库读写失败
     */
    @Override
    public void bind(String reservationId, String runId) {
        Objects.requireNonNull(reservationId, "预占凭据不能为空");
        Objects.requireNonNull(runId, "运行标识不能为空");
        if (reservationId.equals(runId)) {
            return;
        }
        if (!renameReservation(reservationId, runId)) {
            throw new StorageException("预占凭据不存在，无法绑定到运行：" + reservationId);
        }
    }

    /**
     * 把仍然有效的临时预占凭据绑定到运行标识，并把凭据失效与存储故障区分开。
     * 与 bind 同一条带条件的更新：旧凭据存在时改名为运行标识并转为非临时；旧凭据不存在但运行标识已经存在时
     * 视为已经绑定；两者都不在时返回 false。与条件释放在同一行上互斥，所以并发时只可能出现有效绑定或一次退还。
     *
     * @param reservationId 临时预占凭据
     * @param runId         运行标识
     * @return 绑定成功或已经绑定为 true，凭据已经失效为 false
     * @throws StorageException 数据库读写失败，或运行标识已被另一条预占占用
     */
    @Override
    public boolean bindIfPresent(String reservationId, String runId) {
        Objects.requireNonNull(reservationId, "预占凭据不能为空");
        Objects.requireNonNull(runId, "运行标识不能为空");
        if (reservationId.equals(runId)) {
            return leaseExists(runId);
        }
        return renameReservation(reservationId, runId);
    }

    /**
     * JDBC 适配器具备临时预占过期回收能力。
     *
     * @return 总是为 true
     */
    @Override
    public boolean supportsTemporaryExpiry() {
        return true;
    }

    /**
     * 在一个事务里把临时预占凭据改名为运行标识，并标记为非临时、清掉到期时刻。
     *
     * @param reservationId 临时预占凭据
     * @param runId         运行标识
     * @return 本次改名或已经绑定为 true，两者都不存在为 false
     * @throws StorageException 数据库读写失败，或运行标识已被另一条预占占用
     */
    private boolean renameReservation(String reservationId, String runId) {
        boolean duplicate = false;
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                int updated = renameLease(connection, reservationId, runId);
                if (updated == 0 && !leaseExists(connection, runId)) {
                    connection.rollback();
                    return false;
                }
                connection.commit();
                return true;
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            }
        } catch (SQLException exception) {
            if (!duplicateKey(exception)) {
                throw new StorageException("绑定配额预占失败", exception);
            }
            duplicate = true;
        }
        if (duplicate && leaseExists(runId)) {
            return true;
        }
        throw new StorageException("绑定配额预占失败：运行标识已被占用：" + runId);
    }

    /**
     * 按运行结算实际 token 并释放并发名额。
     *
     * @param reservationId 预占凭据
     * @param scopeRef      作用域引用
     * @param periodStart   周期起点
     * @param actualTokens  实际消耗的 token 数
     * @return 结算后的用量，没有记录时为空
     * @throws StorageException 数据库读写失败
     */
    @Override
    public Optional<QuotaUsage> settle(String reservationId, String scopeRef, Instant periodStart,
            long actualTokens) {
        Objects.requireNonNull(reservationId, "预占凭据不能为空");
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        Objects.requireNonNull(periodStart, "周期起点不能为空");
        if (actualTokens < 0L) {
            throw new IllegalArgumentException("实际 token 数不能为负数");
        }
        Optional<QuotaUsage> result;
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                Settled settled = consumeLease(connection, reservationId);
                if (settled == null) {
                    connection.commit();
                    result = usage(scopeRef, periodStart);
                } else {
                    adjustUsage(connection, settled.scopeRef(), settled.periodStart(), 0,
                            actualTokens - settled.reservedTokens());
                    connection.commit();
                    result = usage(settled.scopeRef(), settled.periodStart());
                }
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            }
        } catch (SQLException exception) {
            throw new StorageException("结算配额失败", exception);
        }
        return result;
    }

    /**
     * 释放一次没有真正开始的预占。
     *
     * @param reservationId 预占凭据
     * @param scopeRef      作用域引用
     * @param periodStart   周期起点
     * @throws StorageException 数据库读写失败
     */
    @Override
    public void release(String reservationId, String scopeRef, Instant periodStart) {
        Objects.requireNonNull(reservationId, "预占凭据不能为空");
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        Objects.requireNonNull(periodStart, "周期起点不能为空");
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                Settled settled = consumeLease(connection, reservationId);
                if (settled != null) {
                    adjustUsage(connection, settled.scopeRef(), settled.periodStart(), -1, -settled.reservedTokens());
                }
                connection.commit();
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            }
        } catch (SQLException exception) {
            throw new StorageException("释放配额预占失败", exception);
        }
    }

    /**
     * 列出已经到期、仍为临时状态的预占凭据，按到期时刻升序，最多 limit 条。
     *
     * @param now   当前时刻
     * @param limit 最多取几条
     * @return 已到期的临时凭据
     * @throws StorageException 数据库读写失败
     */
    @Override
    public List<String> expiredTemporaryReservations(Instant now, int limit) {
        Objects.requireNonNull(now, "当前时刻不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        String sql = "SELECT reservation_id FROM " + leaseTable
                + " WHERE is_temporary = TRUE AND expires_at IS NOT NULL AND expires_at <= ?"
                + " ORDER BY expires_at, reservation_id LIMIT ?";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, local(now));
            statement.setInt(2, limit);
            try (ResultSet result = statement.executeQuery()) {
                List<String> expired = new ArrayList<>(Math.min(limit, 16));
                while (result.next()) {
                    expired.add(result.getString("reservation_id"));
                }
                return expired;
            }
        } catch (SQLException exception) {
            throw new StorageException("读取过期配额预占失败", exception);
        }
    }

    /**
     * 条件释放一条已经到期的临时预占：同一个事务里确认它仍为临时凭据且已经到期，删除它并按它自己保存的
     * 作用域与原周期回退运行次数、估算 token 与并发名额。重复或并发调用至多退还一次。
     *
     * @param reservationId 临时预占凭据
     * @param now           当前时刻
     * @return 本次实际退还时为 true
     * @throws StorageException 数据库读写失败
     */
    @Override
    public boolean releaseExpiredTemporary(String reservationId, Instant now) {
        Objects.requireNonNull(reservationId, "预占凭据不能为空");
        Objects.requireNonNull(now, "当前时刻不能为空");
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                Settled settled = lockExpiredTemporary(connection, reservationId, now);
                if (settled == null) {
                    connection.rollback();
                    return false;
                }
                String delete = "DELETE FROM " + leaseTable
                        + " WHERE reservation_id = ? AND is_temporary = TRUE AND expires_at IS NOT NULL"
                        + " AND expires_at <= ?";
                try (PreparedStatement statement = connection.prepareStatement(delete)) {
                    statement.setString(1, reservationId);
                    statement.setObject(2, local(now));
                    if (statement.executeUpdate() != 1) {
                        connection.rollback();
                        return false;
                    }
                }
                adjustUsage(connection, settled.scopeRef(), settled.periodStart(), -1, -settled.reservedTokens());
                connection.commit();
                return true;
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            }
        } catch (SQLException exception) {
            throw new StorageException("释放过期配额预占失败", exception);
        }
    }

    /**
     * 列出已经绑定到运行标识、还没有结算或释放的凭据，按创建时刻与凭据升序，最多 limit 条。
     * 终态对账用它找出运行已经进入终态、结算应答未确认的凭据；临时凭据与已经结算或释放的凭据不在结果里。
     *
     * @param limit 最多取几条，必须是正数
     * @return 已经绑定、尚未结算或释放的凭据
     * @throws StorageException 数据库读写失败
     */
    @Override
    public List<String> unsettledBoundLeases(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        String sql = "SELECT reservation_id FROM " + leaseTable
                + " WHERE is_temporary = FALSE ORDER BY created_at, reservation_id LIMIT ?";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, limit);
            try (ResultSet result = statement.executeQuery()) {
                List<String> leases = new ArrayList<>(Math.min(limit, 16));
                while (result.next()) {
                    leases.add(result.getString("reservation_id"));
                }
                return leases;
            }
        } catch (SQLException exception) {
            throw new StorageException("读取待结算配额凭据失败", exception);
        }
    }

    /**
     * 读一个作用域在某个周期的配额用量。
     *
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @return 配额用量，没有记录时为空
     * @throws StorageException 数据库读写失败
     */
    @Override
    public Optional<QuotaUsage> usage(String scopeRef, Instant periodStart) {
        String sql = "SELECT scope_ref, caller_ref, period_start, runs, tokens, updated_at FROM " + usageTable
                + " WHERE scope_ref = ? AND period_start = ?";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, scopeRef);
            statement.setObject(2, local(periodStart));
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(readUsage(result)) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException("读取配额用量失败", exception);
        }
    }

    /**
     * 删除旧周期的历史配额用量，返回删除行数。未结算的凭据事实与仍有凭据的用量都保留，
     * 所以历史清理不会删掉待处理或未结算的配额事实。
     *
     * @param cutoff 截止时刻
     * @return 删除行数
     * @throws StorageException 数据库读写失败
     */
    @Override
    public int deleteUsageBefore(Instant cutoff) {
        Objects.requireNonNull(cutoff, "截止时刻不能为空");
        String usages = "DELETE FROM " + usageTable + " WHERE updated_at < ? AND NOT EXISTS (SELECT 1 FROM "
                + leaseTable + " WHERE " + leaseTable + ".scope_ref = " + usageTable + ".scope_ref AND "
                + leaseTable + ".period_start = " + usageTable + ".period_start)";
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                int deleted;
                try (PreparedStatement statement = connection.prepareStatement(usages)) {
                    statement.setObject(1, local(cutoff));
                    deleted = statement.executeUpdate();
                }
                connection.commit();
                return deleted;
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            }
        } catch (SQLException exception) {
            throw new StorageException("清理配额数据失败", exception);
        }
    }

    /**
     * 一次预占尝试，在独立事务里完成检查与写入。
     *
     * @param request 预占请求
     * @return 预占结论
     * @throws SQLException 数据库读写失败或用量行并发插入冲突
     */
    private Decision reserveOnce(Request request) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                ensureUsageRow(connection, request);
                Counters counters = lockUsage(connection, request.scopeRef(), request.periodStart());
                int active = activeLeases(connection, request.scopeRef(), request.periodStart());
                Optional<Rejection> rejection = check(request, counters, active);
                if (rejection.isPresent()) {
                    QuotaUsage current = usageUncommitted(connection, request);
                    connection.rollback();
                    return Decision.rejected(rejection.get(), current);
                }
                insertLease(connection, request);
                updateUsage(connection, request.scopeRef(), request.periodStart(), request.callerRef(), 1,
                        request.estimatedTokens());
                connection.commit();
            } catch (SQLException exception) {
                rollback(connection, exception);
                throw exception;
            }
            QuotaUsage current = usage(request.scopeRef(), request.periodStart())
                    .orElseThrow(() -> new StorageException("预占之后读不到配额用量"));
            Reservation reservation = new Reservation(request.reservationId(), request.scopeRef(),
                    request.callerRef(), request.periodStart(), request.estimatedTokens());
            return Decision.granted(reservation, current);
        }
    }

    /**
     * 保证用量行存在；不存在时插入一条零计数的记录。
     *
     * @param connection 连接
     * @param request    预占请求
     * @throws SQLException 插入失败或唯一键冲突
     */
    private void ensureUsageRow(Connection connection, Request request) throws SQLException {
        String select = "SELECT 1 FROM " + usageTable + " WHERE scope_ref = ? AND period_start = ?";
        try (PreparedStatement statement = connection.prepareStatement(select)) {
            statement.setString(1, request.scopeRef());
            statement.setObject(2, local(request.periodStart()));
            try (ResultSet result = statement.executeQuery()) {
                if (result.next()) {
                    return;
                }
            }
        }
        String sql = "INSERT INTO " + usageTable
                + " (scope_ref, caller_ref, period_start, runs, tokens, updated_at) VALUES (?, ?, ?, 0, 0, ?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, request.scopeRef());
            statement.setString(2, request.callerRef());
            statement.setObject(3, local(request.periodStart()));
            statement.setObject(4, local(request.periodStart()));
            statement.executeUpdate();
        }
    }

    /**
     * 锁定并读取用量行。
     *
     * @param connection  连接
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @return 计数
     * @throws SQLException 读取失败
     */
    private Counters lockUsage(Connection connection, String scopeRef, Instant periodStart) throws SQLException {
        String sql = "SELECT runs, tokens FROM " + usageTable
                + " WHERE scope_ref = ? AND period_start = ? FOR UPDATE";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, scopeRef);
            statement.setObject(2, local(periodStart));
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new StorageException("配额用量行在锁定之后仍然不存在");
                }
                return new Counters(result.getInt("runs"), result.getLong("tokens"));
            }
        }
    }

    /**
     * 统计一个作用域在一个周期里未结算的凭据数，作为并发占用。
     *
     * @param connection  连接
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @return 未结算凭据数
     * @throws SQLException 统计失败
     */
    private int activeLeases(Connection connection, String scopeRef, Instant periodStart) throws SQLException {
        String sql = "SELECT COUNT(*) FROM " + leaseTable + " WHERE scope_ref = ? AND period_start = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, scopeRef);
            statement.setObject(2, local(periodStart));
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getInt(1) : 0;
            }
        }
    }

    /**
     * 按请求检查三个维度，返回拒绝原因。
     *
     * @param request  预占请求
     * @param counters 当前计数
     * @param active   当前并发占用
     * @return 拒绝原因，全部通过时为空
     */
    private static Optional<Rejection> check(Request request, Counters counters, int active) {
        if (request.maxRuns() > 0 && counters.runs + 1 > request.maxRuns()) {
            return Optional.of(Rejection.BUDGET_EXHAUSTED);
        }
        if (request.maxTokens() > 0 && counters.tokens + request.estimatedTokens() > request.maxTokens()) {
            return Optional.of(Rejection.BUDGET_EXHAUSTED);
        }
        if (request.maxConcurrency() > 0 && active + 1 > request.maxConcurrency()) {
            return Optional.of(Rejection.RATE_LIMITED);
        }
        return Optional.empty();
    }

    /**
     * 写入一条预占凭据。
     *
     * @param connection 连接
     * @param request    预占请求
     * @throws SQLException 写入失败
     */
    private void insertLease(Connection connection, Request request) throws SQLException {
        String sql = "INSERT INTO " + leaseTable
                + " (reservation_id, scope_ref, caller_ref, period_start, reserved_tokens, created_at, is_temporary,"
                + " expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, request.reservationId());
            statement.setString(2, request.scopeRef());
            statement.setString(3, request.callerRef());
            statement.setObject(4, local(request.periodStart()));
            statement.setLong(5, request.estimatedTokens());
            statement.setObject(6, LocalDateTime.now());
            statement.setBoolean(7, true);
            statement.setObject(8, request.expiresAt() == null ? null : local(request.expiresAt()));
            statement.executeUpdate();
        }
    }

    /**
     * 把一条预占凭据改名为运行标识，并标记为非临时、清掉到期时刻。
     *
     * @param connection    连接
     * @param reservationId 临时预占凭据
     * @param runId         运行标识
     * @return 受影响行数
     * @throws SQLException 更新失败或运行标识已存在
     */
    private int renameLease(Connection connection, String reservationId, String runId) throws SQLException {
        String sql = "UPDATE " + leaseTable
                + " SET reservation_id = ?, is_temporary = FALSE, expires_at = NULL WHERE reservation_id = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, runId);
            statement.setString(2, reservationId);
            return statement.executeUpdate();
        }
    }

    /**
     * 锁定一条仍为临时状态且已经到期的预占凭据并读出它的原始账目。
     *
     * @param connection    连接
     * @param reservationId 临时预占凭据
     * @param now           当前时刻
     * @return 已到期的凭据，不存在、已绑定或尚未到期时为空
     * @throws SQLException 读写失败
     */
    private Settled lockExpiredTemporary(Connection connection, String reservationId, Instant now)
            throws SQLException {
        String sql = "SELECT scope_ref, period_start, reserved_tokens FROM " + leaseTable
                + " WHERE reservation_id = ? AND is_temporary = TRUE AND expires_at IS NOT NULL AND expires_at <= ?"
                + " FOR UPDATE";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, reservationId);
            statement.setObject(2, local(now));
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return null;
                }
                return new Settled(result.getString("scope_ref"), localInstant(result, "period_start"),
                        result.getLong("reserved_tokens"));
            }
        }
    }

    /**
     * 判断一条预占凭据是否存在。
     *
     * @param connection    连接
     * @param reservationId 预占凭据
     * @return 存在时为 true
     * @throws SQLException 读取失败
     */
    private boolean leaseExists(Connection connection, String reservationId) throws SQLException {
        String sql = "SELECT 1 FROM " + leaseTable + " WHERE reservation_id = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, reservationId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next();
            }
        }
    }

    /**
     * 用独立连接判断一条预占凭据是否存在。
     *
     * @param reservationId 预占凭据
     * @return 存在时为 true
     * @throws StorageException 数据库读写失败
     */
    private boolean leaseExists(String reservationId) {
        try (Connection connection = dataSource.getConnection()) {
            return leaseExists(connection, reservationId);
        } catch (SQLException exception) {
            throw new StorageException("读取配额预占失败", exception);
        }
    }

    /**
     * 删除一条凭据并读出它的预占 token。
     *
     * @param connection    连接
     * @param reservationId 预占凭据
     * @return 已经删除的凭据，原本不存在时为空
     * @throws SQLException 读写失败
     */
    private Settled consumeLease(Connection connection, String reservationId) throws SQLException {
        String select = "SELECT scope_ref, period_start, reserved_tokens FROM " + leaseTable
                + " WHERE reservation_id = ? FOR UPDATE";
        String delete = "DELETE FROM " + leaseTable + " WHERE reservation_id = ?";
        try (PreparedStatement statement = connection.prepareStatement(select)) {
            statement.setString(1, reservationId);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return null;
                }
                Settled settled = new Settled(result.getString("scope_ref"),
                        localInstant(result, "period_start"), result.getLong("reserved_tokens"));
                try (PreparedStatement remove = connection.prepareStatement(delete)) {
                    remove.setString(1, reservationId);
                    remove.executeUpdate();
                }
                return settled;
            }
        }
    }

    /**
     * 调整用量计数。
     *
     * @param connection  连接
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @param runsDelta   运行次数增量
     * @param tokensDelta token 增量
     * @throws SQLException 更新失败
     */
    private void adjustUsage(Connection connection, String scopeRef, Instant periodStart, int runsDelta,
            long tokensDelta) throws SQLException {
        String sql = "UPDATE " + usageTable + " SET runs = runs + ?, tokens = tokens + ?, updated_at = ?"
                + " WHERE scope_ref = ? AND period_start = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, runsDelta);
            statement.setLong(2, tokensDelta);
            statement.setObject(3, LocalDateTime.now());
            statement.setString(4, scopeRef);
            statement.setObject(5, local(periodStart));
            statement.executeUpdate();
        }
    }

    /**
     * 更新用量计数并记录调用者。
     *
     * @param connection  连接
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @param callerRef   调用者标识
     * @param runsDelta   运行次数增量
     * @param tokensDelta token 增量
     * @throws SQLException 更新失败
     */
    private void updateUsage(Connection connection, String scopeRef, Instant periodStart, String callerRef,
            int runsDelta, long tokensDelta) throws SQLException {
        String sql = "UPDATE " + usageTable
                + " SET runs = runs + ?, tokens = tokens + ?, caller_ref = ?, updated_at = ?"
                + " WHERE scope_ref = ? AND period_start = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, runsDelta);
            statement.setLong(2, tokensDelta);
            statement.setString(3, callerRef);
            statement.setObject(4, LocalDateTime.now());
            statement.setString(5, scopeRef);
            statement.setObject(6, local(periodStart));
            statement.executeUpdate();
        }
    }

    /**
     * 在拒绝时读一次尚未提交的用量，用于返回给调用方。
     *
     * @param connection 连接
     * @param request    预占请求
     * @return 当前用量
     * @throws SQLException 读取失败
     */
    private QuotaUsage usageUncommitted(Connection connection, Request request) throws SQLException {
        String sql = "SELECT scope_ref, caller_ref, period_start, runs, tokens, updated_at FROM " + usageTable
                + " WHERE scope_ref = ? AND period_start = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, request.scopeRef());
            statement.setObject(2, local(request.periodStart()));
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? readUsage(result) : null;
            }
        }
    }

    /**
     * 从结果集读用量。
     *
     * @param result 结果集
     * @return 用量
     * @throws SQLException 读取失败
     */
    private static QuotaUsage readUsage(ResultSet result) throws SQLException {
        return new QuotaUsage(result.getString("scope_ref"), result.getString("caller_ref"),
                localInstant(result, "period_start"), result.getInt("runs"), result.getLong("tokens"),
                localInstant(result, "updated_at"));
    }

    /**
     * 回滚事务，尽量保留原始异常。
     *
     * @param connection 连接
     * @param original   原始异常
     */
    private static void rollback(Connection connection, SQLException original) {
        try {
            connection.rollback();
        } catch (SQLException rollbackFailure) {
            original.addSuppressed(rollbackFailure);
        }
    }

    /**
     * 判断异常是否是唯一键冲突。
     *
     * @param exception 异常
     * @return 是唯一键冲突时为 true
     */
    private static boolean duplicateKey(SQLException exception) {
        String state = exception.getSQLState();
        return state != null && state.startsWith("23");
    }

    /**
     * 把时刻转成数据库使用的时间。
     *
     * @param instant 时刻
     * @return 本地时间
     */
    private static LocalDateTime local(Instant instant) {
        return LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
    }

    /**
     * 从结果集读时刻。
     *
     * @param result  结果集
     * @param column  列名
     * @return 时刻
     * @throws SQLException 读取失败
     */
    private static Instant localInstant(ResultSet result, String column) throws SQLException {
        LocalDateTime value = result.getObject(column, LocalDateTime.class);
        return value == null ? null : value.atZone(ZoneId.systemDefault()).toInstant();
    }

    /**
     * 用量计数。
     *
     * @param runs   运行次数
     * @param tokens token 数
     */
    private record Counters(int runs, long tokens) {
    }

    /**
     * 已经消费的凭据。
     *
     * @param scopeRef       作用域引用
     * @param periodStart    周期起点
     * @param reservedTokens 预占 token
     */
    private record Settled(String scopeRef, Instant periodStart, long reservedTokens) {
    }
}
