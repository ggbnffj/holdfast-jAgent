package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.StorageException;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * 配额的测试内存适配器：与 JDBC 适配器同契约，用同步块完成原子检查与更新。
 *
 * 职责说明：
 * 按作用域与周期保存累计运行次数与 token，另按预占凭据保存未结算的并发占用。预占、结算与释放都在同一把锁里完成；
 * 可以把存储置为故障状态，用来验证受理方的失败关闭与失败放行。
 *
 * 约束说明：
 * 只用于测试，不在公开面上。结算与释放按凭据幂等；故障状态只影响读写，不影响已经保存的记录。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class InMemoryQuotaStore implements QuotaStore {

    /** 用量记录，按作用域与周期索引。 */
    private final Map<Key, MutableUsage> usages = new LinkedHashMap<>();

    /** 未结算的预占凭据。 */
    private final Map<String, Reservation> leases = new LinkedHashMap<>();

    /** 是否模拟存储故障。 */
    private boolean failing;

    /**
     * 让后续读写抛出存储异常，或恢复正常。
     *
     * @param fail 是否故障
     */
    public synchronized void failing(boolean fail) {
        this.failing = fail;
    }

    /**
     * 检查并原子预占一次运行。
     *
     * @param request 预占请求
     * @return 预占结论
     */
    @Override
    public synchronized Decision reserve(Request request) {
        Objects.requireNonNull(request, "预占请求不能为空");
        failIfNeeded();
        MutableUsage usage = usages.computeIfAbsent(new Key(request.scopeRef(), request.periodStart()),
                ignored -> new MutableUsage(request.scopeRef(), request.callerRef(), request.periodStart()));
        int active = activeLeases(request.scopeRef(), request.periodStart());
        if (request.maxRuns() > 0 && usage.runs + 1 > request.maxRuns()) {
            return Decision.rejected(Rejection.BUDGET_EXHAUSTED, usage.snapshot());
        }
        if (request.maxTokens() > 0 && usage.tokens + request.estimatedTokens() > request.maxTokens()) {
            return Decision.rejected(Rejection.BUDGET_EXHAUSTED, usage.snapshot());
        }
        if (request.maxConcurrency() > 0 && active + 1 > request.maxConcurrency()) {
            return Decision.rejected(Rejection.RATE_LIMITED, usage.snapshot());
        }
        Reservation reservation = new Reservation(request.reservationId(), request.scopeRef(),
                request.callerRef(), request.periodStart(), request.estimatedTokens());
        leases.put(request.reservationId(), reservation);
        usage.runs++;
        usage.tokens += request.estimatedTokens();
        usage.callerRef = request.callerRef();
        usage.updatedAt = request.periodStart();
        return Decision.granted(reservation, usage.snapshot());
    }

    /**
     * 把临时预占凭据重命名为运行标识。
     *
     * @param reservationId 临时预占凭据
     * @param runId         运行标识
     */
    @Override
    public synchronized void bind(String reservationId, String runId) {
        Objects.requireNonNull(reservationId, "预占凭据不能为空");
        Objects.requireNonNull(runId, "运行标识不能为空");
        failIfNeeded();
        if (reservationId.equals(runId)) {
            return;
        }
        Reservation reservation = leases.get(reservationId);
        if (reservation == null) {
            if (leases.containsKey(runId)) {
                return;
            }
            throw new StorageException("预占凭据不存在，无法绑定到运行：" + reservationId);
        }
        if (leases.containsKey(runId)) {
            throw new StorageException("运行标识已被另一条预占占用，无法绑定：" + runId);
        }
        leases.remove(reservationId);
        leases.put(runId, new Reservation(runId, reservation.scopeRef(), reservation.callerRef(),
                reservation.periodStart(), reservation.reservedTokens()));
    }

    /**
     * 按预占凭据结算实际 token。
     *
     * @param reservationId 预占凭据
     * @param scopeRef      作用域引用
     * @param periodStart   周期起点
     * @param actualTokens  实际 token
     * @return 结算后的用量
     */
    @Override
    public synchronized Optional<QuotaUsage> settle(String reservationId, String scopeRef, Instant periodStart,
            long actualTokens) {
        failIfNeeded();
        Reservation reservation = leases.remove(reservationId);
        MutableUsage usage = usages.get(new Key(scopeRef, periodStart));
        if (reservation == null || usage == null) {
            return Optional.ofNullable(usage == null ? null : usage.snapshot());
        }
        usage.tokens = Math.max(0L, usage.tokens - reservation.reservedTokens() + actualTokens);
        return Optional.of(usage.snapshot());
    }

    /**
     * 释放一次没有真正开始的预占。
     *
     * @param reservationId 预占凭据
     * @param scopeRef      作用域引用
     * @param periodStart   周期起点
     */
    @Override
    public synchronized void release(String reservationId, String scopeRef, Instant periodStart) {
        failIfNeeded();
        Reservation reservation = leases.remove(reservationId);
        MutableUsage usage = usages.get(new Key(scopeRef, periodStart));
        if (reservation == null || usage == null) {
            return;
        }
        usage.runs = Math.max(0, usage.runs - 1);
        usage.tokens = Math.max(0L, usage.tokens - reservation.reservedTokens());
    }

    /**
     * 读一个作用域在一个周期的用量。
     *
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @return 用量
     */
    @Override
    public synchronized Optional<QuotaUsage> usage(String scopeRef, Instant periodStart) {
        failIfNeeded();
        MutableUsage usage = usages.get(new Key(scopeRef, periodStart));
        return usage == null ? Optional.empty() : Optional.of(usage.snapshot());
    }

    /**
     * 删除旧配额数据。
     *
     * @param cutoff 截止时刻
     * @return 删除行数
     */
    @Override
    public synchronized int deleteUsageBefore(Instant cutoff) {
        failIfNeeded();
        int before = usages.size() + leases.size();
        usages.entrySet().removeIf(entry -> entry.getKey().periodStart().isBefore(cutoff));
        leases.entrySet().removeIf(entry -> entry.getValue().periodStart().isBefore(cutoff));
        return before - usages.size() - leases.size();
    }

    /**
     * 统计一个作用域在一个周期里的未结算凭据数。
     *
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @return 未结算凭据数
     */
    private int activeLeases(String scopeRef, Instant periodStart) {
        int active = 0;
        for (Reservation reservation : leases.values()) {
            if (reservation.scopeRef().equals(scopeRef) && reservation.periodStart().equals(periodStart)) {
                active++;
            }
        }
        return active;
    }

    /**
     * 故障状态时抛出存储异常。
     */
    private void failIfNeeded() {
        if (failing) {
            throw new StorageException("模拟的配额存储故障");
        }
    }

    /**
     * 用量索引键。
     *
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     */
    private record Key(String scopeRef, Instant periodStart) {
    }

    /**
     * 可变的用量记录。
     */
    private static final class MutableUsage {

        /** 作用域引用。 */
        private final String scopeRef;

        /** 调用者标识。 */
        private String callerRef;

        /** 周期起点。 */
        private final Instant periodStart;

        /** 运行次数。 */
        private int runs;

        /** token 数。 */
        private long tokens;

        /** 更新时间。 */
        private Instant updatedAt;

        /**
         * 用作用域、调用者与周期构造。
         *
         * @param scopeRef    作用域引用
         * @param callerRef   调用者标识
         * @param periodStart 周期起点
         */
        private MutableUsage(String scopeRef, String callerRef, Instant periodStart) {
            this.scopeRef = scopeRef;
            this.callerRef = callerRef;
            this.periodStart = periodStart;
            this.updatedAt = periodStart;
        }

        /**
         * 生成不可变快照。
         *
         * @return 用量
         */
        private QuotaUsage snapshot() {
            return new QuotaUsage(scopeRef, callerRef, periodStart, runs, tokens, updatedAt);
        }
    }
}
