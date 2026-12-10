package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.port.ExecutionStore;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * 回放材料的保留期清理：按开始时间删除过期的运行尝试，不删除条目。
 *
 * 职责说明：
 * 保留期默认 30 天，由宿主配置覆盖。巡检按固定间隔调用它；尝试记录是回放材料的组成部分，
 * 清理不触碰会话事实、台账与运行状态。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。清理失败只记日志，不影响排队推进、接管或唤醒。
 *
 * @author liushuo
 * @date 2026/12/08
 */
final class ReplayRetention {

    /** 默认保留期，30 天。 */
    static final Duration DEFAULT_RETENTION = Duration.ofDays(30);

    /** 清理间隔，每小时最多一次。 */
    static final Duration SWEEP_INTERVAL = Duration.ofHours(1);

    /** 单批删除的行数。 */
    static final int CLEANUP_BATCH = 200;

    /** 单次清理最多删除的行数，避免一次压满数据库。 */
    static final int MAX_DELETED_PER_CLEANUP = 1000;

    /** 执行存储。 */
    private final ExecutionStore store;

    /** 内核时钟。 */
    private final Clock clock;

    /** 保留期。 */
    private final Duration retention;

    /** 上次清理时间，还没清理过时为空。 */
    private Instant lastSweep;

    /**
     * 用执行存储、时钟与保留期构造。
     *
     * @param store     执行存储
     * @param clock     内核时钟
     * @param retention 保留期
     */
    ReplayRetention(ExecutionStore store, Clock clock, Duration retention) {
        this.store = Objects.requireNonNull(store, "执行存储不能为空");
        this.clock = Objects.requireNonNull(clock, "时钟不能为空");
        this.retention = Objects.requireNonNull(retention, "保留期不能为空");
        if (retention.isZero() || retention.isNegative()) {
            throw new IllegalArgumentException("回放材料保留期必须是正数");
        }
    }

    /**
     * 到了清理间隔才清理一次。
     *
     * @return 本次删除的尝试记录数；没到间隔时为 0
     */
    synchronized int sweep() {
        Instant now = clock.now();
        if (lastSweep != null && now.isBefore(lastSweep.plus(SWEEP_INTERVAL))) {
            return 0;
        }
        lastSweep = now;
        return cleanupBatch(now);
    }

    /**
     * 立即清理一次，测试与运维入口用它。可重入且有上限：分批删除，单次最多删固定行数，余下的留给下一次。
     *
     * @return 删除的尝试记录数
     */
    synchronized int cleanup() {
        return cleanupBatch(clock.now());
    }

    /**
     * 分批删除截止时刻之前的尝试记录，直到本批不足一批或达到单次上限。
     *
     * @param now 当前时间
     * @return 删除的尝试记录数
     */
    private int cleanupBatch(Instant now) {
        Instant cutoff = now.minus(retention);
        int deleted = 0;
        while (deleted < MAX_DELETED_PER_CLEANUP) {
            int limit = Math.min(CLEANUP_BATCH, MAX_DELETED_PER_CLEANUP - deleted);
            int removed = store.deleteRunAttemptsBefore(cutoff, limit);
            deleted += removed;
            if (removed < limit) {
                break;
            }
        }
        return deleted;
    }

    /**
     * 当前保留期。
     *
     * @return 保留期
     */
    Duration retention() {
        return retention;
    }
}
