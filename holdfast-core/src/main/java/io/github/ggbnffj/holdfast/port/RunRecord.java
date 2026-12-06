package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * 运行记录：一次运行在存储里的状态行。
 *
 * 职责说明：
 * 记录运行的状态、计数与结束信息。用户输入在受理时先存在这里，持有者获权之后才落成用户条目。
 * 回合数与用量是物化结果，事实在条目里；被打断次数由接管者累加，成功提交一次新状态后清零。
 * 接管时以条目为准重建回合与用量，被打断次数直接沿用这一行。
 *
 * 约束说明：
 * 结束原因与结束时间在进入终态之前为空，进入终态之后结束原因必须存在。状态与计数的流转规则在内核里，
 * 由运行聚合负责，这里只是数据的载体。
 *
 * @param runId       运行标识
 * @param sessionId   所属会话
 * @param status      运行状态
 * @param callerRef   调用者标识，幂等键的一半
 * @param requestId   请求标识，幂等键的另一半；不带时为空，等于不去重
 * @param configHash  钉住的配置快照哈希
 * @param input       受理的用户输入
 * @param finishCause   结束原因，未结束为空
 * @param turnCount     已执行的回合数
 * @param interruptions 被崩溃打断的次数，成功提交一次新状态后清零
 * @param usage         累计用量
 * @param createdAt     受理时间
 * @param finishedAt    结束时间，未结束为空
 * @author liushuo
 * @date 2026/12/05
 */
public record RunRecord(RunId runId, SessionId sessionId, RunStatus status, String callerRef, String requestId,
        ConfigSnapshotHash configHash, String input, FinishCause finishCause, int turnCount, int interruptions,
        Usage usage, Instant createdAt, Instant finishedAt) {

    /** 回合数的最小值，还没跑过回合的运行是 0。 */
    private static final int NO_TURNS = 0;

    /** 回合数为负数时报告的原因。 */
    private static final String NEGATIVE_TURNS = "回合数不能为负数，实际是 ";

    /** 被打断次数为负数时报告的原因。 */
    private static final String NEGATIVE_INTERRUPTIONS = "被打断次数不能为负数，实际是 ";

    /** 未结束的运行带结束原因时报告的原因。 */
    private static final String CAUSE_BEFORE_END = "未结束的运行不能带结束原因，实际是 ";

    /** 已结束的运行缺结束原因时报告的原因。 */
    private static final String CAUSE_MISSING = "已结束的运行必须带结束原因";

    /**
     * 校验各组成部分存在，并且结束原因恰好在终态上出现：未结束时为空，结束后必须存在。
     */
    public RunRecord {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        Objects.requireNonNull(status, "运行状态不能为空");
        Objects.requireNonNull(callerRef, "调用者标识不能为空");
        Objects.requireNonNull(configHash, "配置快照哈希不能为空");
        Objects.requireNonNull(input, "用户输入不能为空");
        Objects.requireNonNull(usage, "用量不能为空");
        Objects.requireNonNull(createdAt, "受理时间不能为空");
        if (turnCount < NO_TURNS) {
            throw new IllegalArgumentException(NEGATIVE_TURNS + turnCount);
        }
        if (interruptions < NO_TURNS) {
            throw new IllegalArgumentException(NEGATIVE_INTERRUPTIONS + interruptions);
        }
        if (!status.terminal() && finishCause != null) {
            throw new IllegalArgumentException(CAUSE_BEFORE_END + finishCause);
        }
        if (status.terminal() && finishCause == null) {
            throw new IllegalArgumentException(CAUSE_MISSING);
        }
    }

    /**
     * 调用方带了请求标识时，返回由调用者与请求标识组成的幂等键；不带等于不去重。
     *
     * @return 幂等键，没有请求标识时为空
     */
    public Optional<IdempotencyKey> idempotencyKey() {
        if (requestId == null) {
            return Optional.empty();
        }
        return Optional.of(IdempotencyKey.of(callerRef, requestId));
    }
}
