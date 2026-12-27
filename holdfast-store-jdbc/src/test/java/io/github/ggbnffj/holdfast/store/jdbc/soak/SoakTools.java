package io.github.ggbnffj.holdfast.store.jdbc.soak;

import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.port.RiskLevel;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.Objects;

/**
 * 长稳场景的业务工具：只读查询与写业务备注，写工具把结果落到隔离库里的业务表。
 *
 * 职责说明：
 * 只读工具返回确定性文本；写工具在同一事务里写一条尝试记录与一条业务备注，备注按工具幂等键唯一。
 * 同一幂等键重复执行时只追加一条重复尝试记录并返回成功，供对账阶段统计重复写。
 *
 * 约束说明：
 * 只访问调用方传入的隔离数据源与前缀表；存储故障时抛出运行时异常，由内核按工具失败处理。
 *
 * @author liushuo
 * @date 2026/12/27
 */
final class SoakTools {

    /** 隔离数据源。 */
    private final DataSource dataSource;

    /** 表前缀。 */
    private final String prefix;

    /** 计数。 */
    private final SoakMetrics metrics;

    /**
     * 用数据源、表前缀与计数构造。
     *
     * @param dataSource 隔离数据源
     * @param prefix     表前缀
     * @param metrics    计数
     */
    SoakTools(DataSource dataSource, String prefix, SoakMetrics metrics) {
        this.dataSource = Objects.requireNonNull(dataSource, "数据源不能为空");
        this.prefix = Objects.requireNonNull(prefix, "表前缀不能为空");
        this.metrics = Objects.requireNonNull(metrics, "计数不能为空");
    }

    /**
     * 只读查询：按编号返回确定性文本。
     *
     * @param id 查询编号
     * @return 查询结果
     */
    @AgentTool(name = SoakScenario.TOOL_LOOKUP, description = "按编号查询合成记录", riskLevel = RiskLevel.READ_ONLY)
    public String lookup(@ToolParam(value = "编号", name = "id") String id) {
        metrics.lookupCalled();
        return "lookup:" + id;
    }

    /**
     * 写业务备注：尝试记录与备注同事务落库，幂等键重复时只记录重复尝试。
     *
     * @param content 备注内容
     * @param context 内核注入的调用上下文
     * @return 写入结果
     */
    @AgentTool(name = SoakScenario.TOOL_WRITE, description = "写入一条合成业务备注", riskLevel = RiskLevel.WRITE)
    public String writeNote(@ToolParam(value = "内容", name = "content") String content, ToolContext context) {
        metrics.writeAttempted();
        String noteKey = context.idempotencyKey().value();
        String runId = context.runId().value();
        String callId = context.callId();
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                insertAttempt(connection, runId, callId, noteKey, false);
                insertNote(connection, noteKey, runId, callId, content);
                connection.commit();
                metrics.writeSucceeded();
                return "noted:" + noteKey;
            } catch (SQLException exception) {
                rollbackQuietly(connection, exception);
                if (!duplicateKey(exception)) {
                    throw new IllegalStateException("写业务备注失败", exception);
                }
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("写业务备注失败", exception);
        }
        recordDuplicate(runId, callId, noteKey);
        metrics.writeDuplicated();
        return "noted-duplicate:" + noteKey;
    }

    /**
     * 追加一条重复尝试记录。
     *
     * @param runId   运行标识
     * @param callId  调用标识
     * @param noteKey 备注键
     */
    private void recordDuplicate(String runId, String callId, String noteKey) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            insertAttempt(connection, runId, callId, noteKey, true);
        } catch (SQLException exception) {
            throw new IllegalStateException("记录重复写尝试失败", exception);
        }
    }

    /**
     * 写一条尝试记录。
     *
     * @param connection 连接
     * @param runId      运行标识
     * @param callId     调用标识
     * @param noteKey    备注键
     * @param duplicated 是否重复尝试
     * @throws SQLException 写入失败
     */
    private void insertAttempt(Connection connection, String runId, String callId, String noteKey,
            boolean duplicated) throws SQLException {
        String sql = "INSERT INTO " + prefix + SoakScenario.WRITE_ATTEMPT_SUFFIX
                + " (run_id, call_id, note_key, duplicated, created_at) VALUES (?, ?, ?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, Long.parseLong(runId));
            statement.setString(2, callId);
            statement.setString(3, noteKey);
            statement.setBoolean(4, duplicated);
            statement.setObject(5, LocalDateTime.now());
            statement.executeUpdate();
        }
    }

    /**
     * 写一条业务备注。
     *
     * @param connection 连接
     * @param noteKey    备注键
     * @param runId      运行标识
     * @param callId     调用标识
     * @param content    备注内容
     * @throws SQLException 写入失败或唯一键冲突
     */
    private void insertNote(Connection connection, String noteKey, String runId, String callId, String content)
            throws SQLException {
        String sql = "INSERT INTO " + prefix + SoakScenario.NOTE_SUFFIX
                + " (note_key, run_id, call_id, content, created_at) VALUES (?, ?, ?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, noteKey);
            statement.setLong(2, Long.parseLong(runId));
            statement.setString(3, callId);
            statement.setString(4, content);
            statement.setObject(5, LocalDateTime.now());
            statement.executeUpdate();
        }
    }

    /**
     * 判断异常是否唯一键冲突。
     *
     * @param exception 异常
     * @return 唯一键冲突时为 true
     */
    private static boolean duplicateKey(SQLException exception) {
        String state = exception.getSQLState();
        return state != null && state.startsWith("23");
    }

    /**
     * 回滚事务并保留原始异常。
     *
     * @param connection 连接
     * @param original   原始异常
     */
    private static void rollbackQuietly(Connection connection, SQLException original) {
        try {
            connection.rollback();
        } catch (SQLException rollbackFailure) {
            original.addSuppressed(rollbackFailure);
        }
    }
}
