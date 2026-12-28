package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.StorageException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * 配额的测试内存适配器：与 JDBC 适配器同契约，用同步块完成原子检查与更新。
 *
 * 职责说明：
 * 按作用域与周期保存累计运行次数与 token，另按预占凭据保存未结算的并发占用。临时凭据记录到期时刻，
 * 绑定后转为非临时；过期回收只删除仍为临时且已到期的凭据，并按凭据自己保存的原作用域与原周期回退。
 * 预占、绑定、结算、释放与过期回收都在同一把锁里完成；可以把存储置为故障状态，用来验证受理方的失败关闭与失败放行。
 *
 * 约束说明：
 * 只用于测试，不在公开面上。结算与释放按凭据幂等；历史清理不删除任何未结算凭据，也不删除仍有凭据的用量；
 * 故障状态只影响读写，不影响已经保存的记录。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class InMemoryQuotaStore implements QuotaStore {

    /** 用量记录，按作用域与周期索引。 */
    private final Map<Key, MutableUsage> usages = new LinkedHashMap<>();

    /** 未结算的预占凭据，含临时标记与到期时刻。 */
    private final Map<String, LeaseRow> leases = new LinkedHashMap<>();

    /** 下一条预占凭据的创建序号，用来保持与 JDBC 适配器一致的创建顺序。 */
    private long nextLeaseSequence;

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
        leases.put(request.reservationId(), new LeaseRow(reservation, true, request.expiresAt(),
                nextLeaseSequence++));
        usage.runs++;
        usage.tokens += request.estimatedTokens();
        usage.callerRef = request.callerRef();
        usage.updatedAt = request.periodStart();
        return Decision.granted(reservation, usage.snapshot());
    }

    /**
     * 把临时预占凭据重命名为运行标识，并标记为已绑定。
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
        LeaseRow row = leases.get(reservationId);
        if (row == null) {
            if (leases.containsKey(runId)) {
                return;
            }
            throw new StorageException("预占凭据不存在，无法绑定到运行：" + reservationId);
        }
        if (leases.containsKey(runId)) {
            throw new StorageException("运行标识已被另一条预占占用，无法绑定：" + runId);
        }
        leases.remove(reservationId);
        Reservation reservation = row.reservation();
        leases.put(runId, new LeaseRow(new Reservation(runId, reservation.scopeRef(), reservation.callerRef(),
                reservation.periodStart(), reservation.reservedTokens()), false, null, row.sequence()));
    }

    /**
     * 把仍然有效的临时预占凭据绑定到运行标识，凭据已经失效时返回 false。接口说明见配额存储端口。
     *
     * @param reservationId 临时预占凭据
     * @param runId         运行标识
     * @return 绑定成功或已经绑定为 true，凭据已失效为 false
     */
    @Override
    public synchronized boolean bindIfPresent(String reservationId, String runId) {
        Objects.requireNonNull(reservationId, "预占凭据不能为空");
        Objects.requireNonNull(runId, "运行标识不能为空");
        failIfNeeded();
        if (reservationId.equals(runId)) {
            return leases.containsKey(runId);
        }
        if (!leases.containsKey(reservationId)) {
            return leases.containsKey(runId);
        }
        bind(reservationId, runId);
        return true;
    }

    /**
     * 内存适配器具备临时预占过期回收能力。接口说明见配额存储端口。
     *
     * @return 总是为 true
     */
    @Override
    public synchronized boolean supportsTemporaryExpiry() {
        return true;
    }

    /**
     * 按预占凭据结算实际 token，按凭据自己保存的作用域与周期调整。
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
        LeaseRow row = leases.remove(reservationId);
        if (row == null) {
            return usage(scopeRef, periodStart);
        }
        Reservation reservation = row.reservation();
        MutableUsage usage = usages.get(new Key(reservation.scopeRef(), reservation.periodStart()));
        if (usage == null) {
            return Optional.empty();
        }
        usage.tokens = Math.max(0L, usage.tokens - reservation.reservedTokens() + actualTokens);
        return Optional.of(usage.snapshot());
    }

    /**
     * 释放一次没有真正开始的预占，按凭据自己保存的作用域与周期回退。
     *
     * @param reservationId 预占凭据
     * @param scopeRef      作用域引用
     * @param periodStart   周期起点
     */
    @Override
    public synchronized void release(String reservationId, String scopeRef, Instant periodStart) {
        failIfNeeded();
        LeaseRow row = leases.remove(reservationId);
        if (row == null) {
            return;
        }
        Reservation reservation = row.reservation();
        MutableUsage usage = usages.get(new Key(reservation.scopeRef(), reservation.periodStart()));
        if (usage == null) {
            return;
        }
        usage.runs = Math.max(0, usage.runs - 1);
        usage.tokens = Math.max(0L, usage.tokens - reservation.reservedTokens());
    }

    /**
     * 列出已到期的临时预占凭据，按到期时刻升序，最多 limit 条。
     *
     * @param now   当前时刻
     * @param limit 最多取几条
     * @return 已到期的临时凭据
     */
    @Override
    public synchronized List<String> expiredTemporaryReservations(Instant now, int limit) {
        Objects.requireNonNull(now, "当前时刻不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        failIfNeeded();
        List<Map.Entry<String, LeaseRow>> due = new ArrayList<>();
        for (Map.Entry<String, LeaseRow> entry : leases.entrySet()) {
            LeaseRow row = entry.getValue();
            if (row.temporary() && row.expiresAt() != null && !row.expiresAt().isAfter(now)) {
                due.add(entry);
            }
        }
        due.sort(Comparator.comparing((Map.Entry<String, LeaseRow> entry) -> entry.getValue().expiresAt())
                .thenComparing(Map.Entry::getKey));
        List<String> ids = new ArrayList<>(Math.min(limit, due.size()));
        for (int index = 0; index < due.size() && index < limit; index++) {
            ids.add(due.get(index).getKey());
        }
        return ids;
    }

    /**
     * 条件释放一条已到期的临时预占，重复或并发调用至多退还一次。
     *
     * @param reservationId 临时预占凭据
     * @param now           当前时刻
     * @return 本次实际退还时为 true
     */
    @Override
    public synchronized boolean releaseExpiredTemporary(String reservationId, Instant now) {
        Objects.requireNonNull(reservationId, "预占凭据不能为空");
        Objects.requireNonNull(now, "当前时刻不能为空");
        failIfNeeded();
        LeaseRow row = leases.get(reservationId);
        if (row == null || !row.temporary() || row.expiresAt() == null || row.expiresAt().isAfter(now)) {
            return false;
        }
        leases.remove(reservationId);
        Reservation reservation = row.reservation();
        MutableUsage usage = usages.get(new Key(reservation.scopeRef(), reservation.periodStart()));
        if (usage != null) {
            usage.runs = Math.max(0, usage.runs - 1);
            usage.tokens = Math.max(0L, usage.tokens - reservation.reservedTokens());
        }
        return true;
    }

    /**
     * 列出已经绑定到运行标识、还没有结算或释放的凭据，按创建序号升序，最多 limit 条。
     *
     * @param limit 最多取几条，必须是正数
     * @return 已经绑定、尚未结算或释放的凭据
     */
    @Override
    public synchronized List<String> unsettledBoundLeases(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        failIfNeeded();
        List<Map.Entry<String, LeaseRow>> bound = new ArrayList<>();
        for (Map.Entry<String, LeaseRow> entry : leases.entrySet()) {
            if (!entry.getValue().temporary()) {
                bound.add(entry);
            }
        }
        bound.sort(Comparator.comparingLong((Map.Entry<String, LeaseRow> entry) -> entry.getValue().sequence())
                .thenComparing(Map.Entry::getKey));
        List<String> ids = new ArrayList<>(Math.min(limit, bound.size()));
        for (int index = 0; index < bound.size() && index < limit; index++) {
            ids.add(bound.get(index).getKey());
        }
        return ids;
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
     * 删除旧周期的历史用量，保留未结算凭据与仍有凭据的用量。
     *
     * @param cutoff 截止时刻
     * @return 删除行数
     */
    @Override
    public synchronized int deleteUsageBefore(Instant cutoff) {
        Objects.requireNonNull(cutoff, "截止时刻不能为空");
        failIfNeeded();
        int deleted = 0;
        Iterator<Map.Entry<Key, MutableUsage>> iterator = usages.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Key, MutableUsage> entry = iterator.next();
            Key key = entry.getKey();
            if (key.periodStart().isBefore(cutoff) && !hasLease(key.scopeRef(), key.periodStart())) {
                iterator.remove();
                deleted++;
            }
        }
        return deleted;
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
        for (LeaseRow row : leases.values()) {
            Reservation reservation = row.reservation();
            if (reservation.scopeRef().equals(scopeRef) && reservation.periodStart().equals(periodStart)) {
                active++;
            }
        }
        return active;
    }

    /**
     * 这个作用域与周期是否还有未结算凭据。
     *
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @return 有凭据时为 true
     */
    private boolean hasLease(String scopeRef, Instant periodStart) {
        for (LeaseRow row : leases.values()) {
            Reservation reservation = row.reservation();
            if (reservation.scopeRef().equals(scopeRef) && reservation.periodStart().equals(periodStart)) {
                return true;
            }
        }
        return false;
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
     * 一条预占凭据：临时标记、到期时刻与创建序号。
     *
     * @param reservation 预占内容
     * @param temporary   是否仍为临时凭据
     * @param expiresAt   到期时刻，空表示不自动过期
     * @param sequence    创建序号，绑定后保持不变
     */
    private record LeaseRow(Reservation reservation, boolean temporary, Instant expiresAt, long sequence) {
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
