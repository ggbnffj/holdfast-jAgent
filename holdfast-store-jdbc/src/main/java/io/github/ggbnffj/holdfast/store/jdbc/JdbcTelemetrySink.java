package io.github.ggbnffj.holdfast.store.jdbc;

import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.TelemetrySink;
import io.github.ggbnffj.holdfast.port.TraceContext;
import io.github.ggbnffj.holdfast.port.Usage;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 遥测 sink 的 JDBC 实现：把事件元数据写进 agent_telemetry 表。
 *
 * 职责说明：
 * 只保存运行标识、事件种类、终态、结束原因、渠道、工具名、耗时、token、追踪标识与尝试序号，不保存任何正文。
 * 每处理若干条事件顺带清理一次超过保留期的行。写入失败累加失败计数并抛出运行时异常，由遥测调度器隔离，
 * 不影响主流程。
 *
 * 约束说明：
 * 默认关闭，由 starter 在 holdfast.sink.enabled 打开时装配。表由二期模式脚本创建；使用方不能依赖它做业务审计，
 * 审批与对账的审计事实仍在条目与专用表里。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class JdbcTelemetrySink implements TelemetrySink {

    /** 表后缀。 */
    private static final String TABLE_SUFFIX = "_telemetry";

    /** 默认表前缀。 */
    private static final String DEFAULT_PREFIX = "agent";

    /** 默认保留期。 */
    private static final Duration DEFAULT_RETENTION = Duration.ofDays(7);

    /** 每处理多少条事件清理一次。 */
    private static final long PURGE_EVERY = 1024L;

    /** 数据源。 */
    private final DataSource dataSource;

    /** 表名。 */
    private final String table;

    /** 保留期。 */
    private final Duration retention;

    /** 已经写入的事件数。 */
    private final AtomicLong written = new AtomicLong();

    /** 写入或清理失败的事件数，供宿主转成 sink 丢弃计数。 */
    private final AtomicLong failed = new AtomicLong();

    /**
     * 用数据源与表前缀构造，保留期取默认的七天。
     *
     * @param dataSource  数据源
     * @param tablePrefix 表前缀，空白时取默认的 agent
     */
    public JdbcTelemetrySink(DataSource dataSource, String tablePrefix) {
        this(dataSource, tablePrefix, DEFAULT_RETENTION);
    }

    /**
     * 用数据源、表前缀与保留期构造。
     *
     * @param dataSource  数据源
     * @param tablePrefix 表前缀，空白时取默认的 agent
     * @param retention   保留期，空或非正数时取默认的七天
     */
    public JdbcTelemetrySink(DataSource dataSource, String tablePrefix, Duration retention) {
        this.dataSource = Objects.requireNonNull(dataSource, "数据源不能为空");
        String prefix = tablePrefix == null || tablePrefix.isBlank() ? DEFAULT_PREFIX : tablePrefix.strip();
        this.table = prefix + TABLE_SUFFIX;
        this.retention = retention == null || retention.isZero() || retention.isNegative()
                ? DEFAULT_RETENTION : retention;
    }

    /**
     * 处理一个遥测事件：抽取元数据后写入一行。
     *
     * @param event 遥测事件
     */
    @Override
    public void onEvent(TelemetryEvent event) {
        if (event == null) {
            return;
        }
        try {
            Metadata metadata = metadata(event);
            insert(metadata);
            if (written.incrementAndGet() % PURGE_EVERY == 0L) {
                purge();
            }
        } catch (RuntimeException exception) {
            failed.incrementAndGet();
            throw exception;
        }
    }

    /**
     * 已经失败的写入与清理次数。异常仍抛给遥测调度器隔离，这个计数只用于观测 sink 丢弃量。
     *
     * @return 失败次数
     */
    public long failedCount() {
        return failed.get();
    }

    /**
     * 清理超过保留期的行。
     */
    private void purge() {
        String sql = "DELETE FROM " + table + " WHERE occurred_at < ?";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, LocalDateTime.ofInstant(Instant.now().minus(retention),
                    ZoneId.systemDefault()));
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new IllegalStateException("清理遥测 sink 旧行失败", exception);
        }
    }

    /**
     * 写入一行元数据。
     *
     * @param metadata 元数据
     */
    private void insert(Metadata metadata) {
        String sql = "INSERT INTO " + table + " (run_id, kind, trace_id, span_id, attempt_no, status, cause,"
                + " channel, tool_name, duration_ms, input_tokens, output_tokens, occurred_at)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, metadata.runId());
            statement.setString(2, metadata.kind());
            statement.setString(3, metadata.traceId());
            statement.setString(4, metadata.spanId());
            statement.setInt(5, metadata.attemptNo());
            statement.setString(6, metadata.status());
            statement.setString(7, metadata.cause());
            statement.setString(8, metadata.channel());
            statement.setString(9, metadata.toolName());
            statement.setLong(10, metadata.durationMillis());
            statement.setInt(11, metadata.inputTokens());
            statement.setInt(12, metadata.outputTokens());
            statement.setObject(13, LocalDateTime.now());
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new IllegalStateException("写入遥测 sink 失败", exception);
        }
    }

    /**
     * 从事件里抽取元数据。
     *
     * @param event 事件
     * @return 元数据
     */
    private static Metadata metadata(TelemetryEvent event) {
        String kind = event.getClass().getSimpleName();
        if (event instanceof TelemetryEvent.RunFinished finished) {
            return new Metadata(finished.runId().value(), kind, finished.trace(), 0, finished.status().name(),
                    finished.cause().name(), null, null, finished.responseMillis(), finished.usage());
        }
        if (event instanceof TelemetryEvent.ModelAttempt attempt) {
            return new Metadata(attempt.runId().value(), kind, attempt.trace(), attempt.attemptNo(), attempt.status(),
                    attempt.failure(), attempt.channel(), null, attempt.elapsedMillis(), attempt.usage());
        }
        if (event instanceof TelemetryEvent.ToolCall call) {
            return new Metadata(call.runId().value(), kind, call.trace(), 0, call.status().name(), null, null,
                    call.toolName(), call.durationMillis(), Usage.NONE);
        }
        if (event instanceof TelemetryEvent.RunStarted started) {
            return new Metadata(started.runId().value(), kind, started.trace(), 0, null, null, null, null,
                    started.queueWaitMillis(), Usage.NONE);
        }
        if (event instanceof TelemetryEvent.RunSuspended suspended) {
            return new Metadata(suspended.runId().value(), kind, suspended.trace(), 0, null, suspended.reason(), null,
                    null, 0L, Usage.NONE);
        }
        if (event instanceof TelemetryEvent.RunResumed resumed) {
            return new Metadata(resumed.runId().value(), kind, resumed.trace(), 0, null, resumed.cause(), null, null,
                    resumed.waitMillis(), Usage.NONE);
        }
        if (event instanceof TelemetryEvent.ReplayFinished finished) {
            return new Metadata(finished.replayRunId() == null ? null : finished.replayRunId().value(), kind,
                    finished.trace(), 0, finished.status().name(), finished.cause().name(), null, null,
                    finished.elapsedMillis(), finished.usage());
        }
        return new Metadata(runIdOf(event), kind, TraceContext.NONE, 0, null, null, null, null, 0L, Usage.NONE);
    }

    /**
     * 取事件里的运行标识，没有运行标识的事件返回空。
     *
     * @param event 事件
     * @return 运行标识
     */
    private static String runIdOf(TelemetryEvent event) {
        if (event instanceof TelemetryEvent.RunQueued queued) {
            return queued.runId().value();
        }
        if (event instanceof TelemetryEvent.RunWaitTimedOut timedOut) {
            return timedOut.runId().value();
        }
        if (event instanceof TelemetryEvent.RunFinishing finishing) {
            return finishing.runId().value();
        }
        if (event instanceof TelemetryEvent.RunAttemptTruncated truncated) {
            return truncated.runId().value();
        }
        if (event instanceof TelemetryEvent.RunTakenOver takenOver) {
            return takenOver.runId().value();
        }
        if (event instanceof TelemetryEvent.RestartLimitReached limit) {
            return limit.runId().value();
        }
        if (event instanceof TelemetryEvent.ToolLeftBehind left) {
            return left.runId().value();
        }
        if (event instanceof TelemetryEvent.BudgetExhausted budget) {
            return budget.runId().value();
        }
        if (event instanceof TelemetryEvent.NoProgress progress) {
            return progress.runId().value();
        }
        if (event instanceof TelemetryEvent.CancelAccepted accepted) {
            return accepted.runId().value();
        }
        if (event instanceof TelemetryEvent.OutputStopped stopped) {
            return stopped.runId().value();
        }
        if (event instanceof TelemetryEvent.CleanupCompleted cleanup) {
            return cleanup.runId().value();
        }
        if (event instanceof TelemetryEvent.LeaseRenewalFailed failed) {
            return failed.runId().value();
        }
        if (event instanceof TelemetryEvent.ReplayStarted started) {
            return started.replayRunId().value();
        }
        if (event instanceof TelemetryEvent.ReconciliationDecided decided) {
            return decided.originalRunId().value();
        }
        return null;
    }

    /**
     * 一行元数据。
     *
     * @param runId          运行标识，可空
     * @param kind           事件种类
     * @param trace          追踪上下文
     * @param attemptNo      尝试序号
     * @param status         状态，可空
     * @param cause          原因，可空
     * @param channel        渠道，可空
     * @param toolName       工具名，可空
     * @param durationMillis 耗时毫秒数
     * @param usage          用量
     */
    private record Metadata(String runId, String kind, TraceContext trace, int attemptNo, String status, String cause,
            String channel, String toolName, long durationMillis, Usage usage) {

        /**
         * 把用量拆成输入与输出 token。
         */
        private Metadata {
            usage = usage == null ? Usage.NONE : usage;
            trace = trace == null ? TraceContext.NONE : trace;
        }

        /**
         * 追踪标识。
         *
         * @return 追踪标识
         */
        private String traceId() {
            return trace.traceId();
        }

        /**
         * 跨度标识。
         *
         * @return 跨度标识
         */
        private String spanId() {
            return trace.spanId();
        }

        /**
         * 输入 token。
         *
         * @return 输入 token
         */
        private int inputTokens() {
            return usage.inputTokens();
        }

        /**
         * 输出 token。
         *
         * @return 输出 token
         */
        private int outputTokens() {
            return usage.outputTokens();
        }
    }
}
