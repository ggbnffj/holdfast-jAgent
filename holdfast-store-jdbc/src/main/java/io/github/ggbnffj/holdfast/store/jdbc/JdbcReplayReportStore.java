package io.github.ggbnffj.holdfast.store.jdbc;

import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.replay.ReplayReportStore;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.Objects;
import java.util.Optional;

/**
 * 回放报告的 JDBC 适配器：把报告编码成 JSON 文本，保存在 agent_replay_report 表。
 *
 * 职责说明：
 * 带幂等键保存时先尝试插入；唯一键冲突说明别的实例已经写入同一键，读取并返回先写入的报告。
 * 不带幂等键时按回放运行标识更新或插入，不触碰已有的幂等键，所以键赢家不会被后来的无键写入覆盖。
 * 读取按回放运行标识或幂等键解码报告，空结果返回空。
 *
 * 约束说明：
 * 只依赖核心端口与 JDK，不引 JSON 库；报告文本由宿主提供的 JsonCodec 生成。
 * 表名由表前缀加固定后缀组成，前缀在构造时校验。适配器不加入调用线程上由宿主事务管理器开启的事务。
 *
 * @author liushuo
 * @date 2026/12/10
 */
public final class JdbcReplayReportStore implements ReplayReportStore {

    /** 表后缀。 */
    private static final String TABLE_SUFFIX = "_replay_report";

    /** 默认表前缀。 */
    private static final String DEFAULT_PREFIX = "agent";

    /** 数据源。 */
    private final DataSource dataSource;

    /** 表名。 */
    private final String table;

    /** JSON 编解码端口。 */
    private final JsonCodec codec;

    /**
     * 用数据源、表前缀与 JSON 编解码端口构造。
     *
     * @param dataSource  数据源
     * @param tablePrefix 表前缀，空白时取默认的 agent
     * @param codec       JSON 编解码端口
     */
    public JdbcReplayReportStore(DataSource dataSource, String tablePrefix, JsonCodec codec) {
        this.dataSource = Objects.requireNonNull(dataSource, "数据源不能为空");
        this.codec = Objects.requireNonNull(codec, "JSON 编解码器不能为空");
        String prefix = tablePrefix == null || tablePrefix.isBlank() ? DEFAULT_PREFIX : tablePrefix.strip();
        this.table = prefix + TABLE_SUFFIX;
    }

    /**
     * 保存一份回放报告。
     *
     * @param report         回放报告，回放运行标识不能为空
     * @param idempotencyKey 幂等键，空白或为空时按回放运行标识覆盖写入
     * @return 保存后的报告；幂等键已经存在时是先写入的那份报告
     * @throws IllegalArgumentException 回放运行标识为空
     * @throws StorageException 数据库读写失败
     */
    @Override
    public ReplayReport save(ReplayReport report, String idempotencyKey) {
        Objects.requireNonNull(report, "回放报告不能为空");
        if (report.replayRunId() == null) {
            throw new IllegalArgumentException("回放运行标识不能为空，预检失败的报告不持久化");
        }
        String json = codec.encode(report);
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            upsertByRun(report.replayRunId(), report.originalRunId(), json);
            return report;
        }
        try {
            insert(report.replayRunId(), report.originalRunId(), idempotencyKey, json);
            return report;
        } catch (SQLException exception) {
            if (!duplicateKey(exception)) {
                throw new StorageException("保存回放报告失败", exception);
            }
        }
        Optional<ReplayReport> winner = findByIdempotencyKey(idempotencyKey);
        if (winner.isPresent()) {
            return winner.get();
        }
        Optional<ReplayReport> sameRun = findByReplayRunId(report.replayRunId());
        if (sameRun.isPresent()) {
            return sameRun.get();
        }
        throw new StorageException("保存回放报告失败：幂等键冲突但读不到先写入的报告");
    }

    /**
     * 按回放运行标识读取报告。
     *
     * @param replayRunId 回放运行标识
     * @return 报告，不存在时为空
     * @throws StorageException 数据库读写失败
     */
    @Override
    public Optional<ReplayReport> findByReplayRunId(RunId replayRunId) {
        Objects.requireNonNull(replayRunId, "回放运行标识不能为空");
        String sql = "SELECT report_json FROM " + table + " WHERE replay_run_id = ?";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, replayRunId.value());
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(decode(result.getString(1))) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException("读取回放报告失败", exception);
        }
    }

    /**
     * 按幂等键读取报告。
     *
     * @param idempotencyKey 幂等键
     * @return 报告，不存在时为空
     * @throws StorageException 数据库读写失败
     */
    @Override
    public Optional<ReplayReport> findByIdempotencyKey(String idempotencyKey) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return Optional.empty();
        }
        String sql = "SELECT report_json FROM " + table + " WHERE idempotency_key = ?";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, idempotencyKey);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(decode(result.getString(1))) : Optional.empty();
            }
        } catch (SQLException exception) {
            throw new StorageException("读取回放报告失败", exception);
        }
    }

    /**
     * 按回放运行标识更新或插入，不改写已有的幂等键。
     *
     * @param replayRunId   回放运行标识
     * @param originalRunId 原运行标识
     * @param json          报告文本
     * @throws StorageException 数据库读写失败
     */
    private void upsertByRun(RunId replayRunId, RunId originalRunId, String json) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            if (updateRun(connection, replayRunId, originalRunId, json) > 0) {
                return;
            }
            try {
                insert(connection, replayRunId, originalRunId, null, json);
            } catch (SQLException exception) {
                if (!duplicateKey(exception)) {
                    throw exception;
                }
                if (updateRun(connection, replayRunId, originalRunId, json) == 0) {
                    throw new StorageException("保存回放报告失败：回放运行标识冲突但读不到已有报告", exception);
                }
            }
        } catch (SQLException exception) {
            throw new StorageException("保存回放报告失败", exception);
        }
    }

    /**
     * 按回放运行标识更新报告内容。
     *
     * @param connection    连接
     * @param replayRunId   回放运行标识
     * @param originalRunId 原运行标识
     * @param json          报告文本
     * @return 受影响行数
     * @throws SQLException 更新失败
     */
    private int updateRun(Connection connection, RunId replayRunId, RunId originalRunId, String json)
            throws SQLException {
        String sql = "UPDATE " + table + " SET original_run_id = ?, report_json = ?, created_at = ?"
                + " WHERE replay_run_id = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, originalRunId.value());
            statement.setString(2, json);
            statement.setObject(3, LocalDateTime.now());
            statement.setString(4, replayRunId.value());
            return statement.executeUpdate();
        }
    }

    /**
     * 用一个新连接插入报告。
     *
     * @param replayRunId   回放运行标识
     * @param originalRunId 原运行标识
     * @param idempotencyKey 幂等键，可以为空
     * @param json          报告文本
     * @throws SQLException 插入失败或唯一键冲突
     */
    private void insert(RunId replayRunId, RunId originalRunId, String idempotencyKey, String json)
            throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            insert(connection, replayRunId, originalRunId, idempotencyKey, json);
        }
    }

    /**
     * 在给定连接上插入报告。
     *
     * @param connection     连接
     * @param replayRunId    回放运行标识
     * @param originalRunId  原运行标识
     * @param idempotencyKey 幂等键，可以为空
     * @param json           报告文本
     * @throws SQLException 插入失败或唯一键冲突
     */
    private void insert(Connection connection, RunId replayRunId, RunId originalRunId, String idempotencyKey,
            String json) throws SQLException {
        String sql = "INSERT INTO " + table
                + " (replay_run_id, original_run_id, idempotency_key, report_json, created_at)"
                + " VALUES (?, ?, ?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, replayRunId.value());
            statement.setString(2, originalRunId.value());
            statement.setString(3, idempotencyKey);
            statement.setString(4, json);
            statement.setObject(5, LocalDateTime.now());
            statement.executeUpdate();
        }
    }

    /**
     * 把报告文本解码成报告。
     *
     * @param json 报告文本
     * @return 回放报告
     * @throws IllegalArgumentException 文本不合法或编解码器不支持
     */
    private ReplayReport decode(String json) {
        return codec.decode(json, ReplayReport.class);
    }

    /**
     * 判断异常是否是唯一键冲突。
     *
     * @param exception 异常
     * @return 是唯一键或主键冲突时为 true
     */
    private static boolean duplicateKey(SQLException exception) {
        String state = exception.getSQLState();
        return state != null && state.startsWith("23");
    }
}
