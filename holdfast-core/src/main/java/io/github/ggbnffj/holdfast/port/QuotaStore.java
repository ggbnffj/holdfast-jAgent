package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * 配额存储端口：按作用域与周期原子预占、结算与释放。
 *
 * 职责说明：
 * 受理写库前用一次原子操作检查并预占一次运行与估算 token，写库后把临时凭据绑定到运行标识；运行结束时按实际用量
 * 结算并释放并发名额。预占、结算与释放都以凭据作为唯一标识，重复结算幂等。周期由策略折算后传入，
 * 内核不解释周期语义。临时预占带独立的到期时刻：到期只赋予核对资格，内核先在运行存储确认没有运行，
 * 再用条件释放按凭据自己保存的原作用域与原周期退回；绑定与条件释放都是存储侧的单条条件变更，互相互斥。
 *
 * 约束说明：
 * 适配器必须在存储内完成检查与更新，不能先查后写。无法完成读写时抛出 StorageException，由受理方按
 * 故障姿态决定拒绝还是放行；凭据不存在不是故障，必须用返回值与故障区分开，让调用方在两种故障姿态下
 * 都拒绝已失效的凭据。回放运行不经过这里。过期回收与可区分失效的绑定是加法式的能力，旧适配器默认不具备，
 * 由 supportsTemporaryExpiry 报告；历史保留期只用于历史数据清理，不是预占超时。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public interface QuotaStore {

    /**
     * 检查并原子预占一次运行。
     *
     * @param request 预占请求
     * @return 预占结论
     */
    Decision reserve(Request request);

    /**
     * 把一次临时预占凭据原子重命名为运行标识。绑定之后用运行标识结算或释放，临时凭据不再有效。
     *
     * 语义说明：
     * 旧凭据存在时把它改名为运行标识；旧凭据不存在但运行标识已经存在时视为已经绑定，重复绑定到同一个运行是幂等的；
     * 两者都不存在或运行标识已被另一条预占占用时抛出 StorageException。这是二期的既有契约，保留不变；
     * 需要把“凭据已失效”与“存储不可用”区分开时用 bindIfPresent。
     *
     * @param reservationId 临时预占凭据
     * @param runId         运行标识
     */
    void bind(String reservationId, String runId);

    /**
     * 把仍然有效的临时预占凭据绑定到运行标识，并把凭据失效与存储故障区分开。
     *
     * 语义说明：
     * 与 bind 相同的条件变更：旧凭据存在时改名为运行标识并返回 true；旧凭据不存在但运行标识已经存在时视为已经绑定，
     * 返回 true；两者都不存在时返回 false，说明凭据已经被过期回收或释放，调用方不得让关联的运行获得派发资格。
     * 只有存储读写失败或运行标识已被另一条预占占用时才抛出 StorageException。它与条件释放在存储侧互斥，
     * 所以并发时只可能出现有效绑定或一次退还。
     * 默认实现委托给 bind 后返回 true，供旧适配器保持二进制兼容；旧适配器因此无法报告凭据失效，
     * 由 supportsTemporaryExpiry 报告为不具备这项能力。
     *
     * @param reservationId 临时预占凭据
     * @param runId         运行标识
     * @return 本次绑定成功或已经绑定为 true，凭据已经失效为 false
     */
    default boolean bindIfPresent(String reservationId, String runId) {
        bind(reservationId, runId);
        return true;
    }

    /**
     * 是否具备临时预占过期回收能力：能列出到期的临时凭据、按条件至多退还一次，并在绑定时报告凭据已经失效。
     * 下面两个过期方法与 bindIfPresent 跟这个能力一起出现。
     *
     * 约束说明：
     * 这是加法式的默认方法，旧适配器不用改源码就能加载，默认为不具备。配额启用时内核要求它为 true，
     * 否则在受理写库前明确拒绝并说明差距，不会退回到临时预占永不回收的旧行为；配额关闭时不受影响。
     *
     * @return 具备临时预占过期回收能力时为 true
     */
    default boolean supportsTemporaryExpiry() {
        return false;
    }

    /**
     * 按运行结算实际 token 并释放并发名额。预占记录不存在时不做任何事，返回当前用量。
     * 账目按预占记录自己保存的原作用域与原周期调整，参数里的作用域与周期只在没有记录时用于返回当前用量。
     *
     * @param reservationId 预占凭据，受理前是临时凭据，绑定之后是运行标识
     * @param scopeRef      作用域引用
     * @param periodStart   周期起点
     * @param actualTokens  实际消耗的 token 数
     * @return 结算后的配额用量，没有记录时为空
     */
    Optional<QuotaUsage> settle(String reservationId, String scopeRef, Instant periodStart, long actualTokens);

    /**
     * 释放一次没有真正开始的预占：归还运行次数、token 与并发名额。预占记录不存在时不做任何事。
     * 账目按预占记录自己保存的原作用域与原周期调整，不会改到其他周期或其他作用域。
     *
     * @param reservationId 预占凭据
     * @param scopeRef      作用域引用
     * @param periodStart   周期起点
     */
    void release(String reservationId, String scopeRef, Instant periodStart);

    /**
     * 列出已经到期、仍为临时状态的预占凭据，按到期时刻升序，最多 limit 条。过期只赋予核对资格：
     * 调用方先在运行存储确认凭据没有形成运行，再用 releaseExpiredTemporary 条件释放。不具备过期回收能力的
     * 旧适配器返回空列表，不做任何回收。
     *
     * @param now   当前时刻，由调用方的可控时钟给出
     * @param limit 最多取几条，必须是正数
     * @return 已到期的临时预占凭据
     */
    default List<String> expiredTemporaryReservations(Instant now, int limit) {
        return List.of();
    }

    /**
     * 条件释放一条已到期的临时预占：在同一个事务里确认它仍为临时凭据且已经到期，删除它并按它自己保存的
     * 作用域与原周期回退运行次数、估算 token 与并发名额。已经绑定、已经释放或尚未到期时不做任何事并返回 false，
     * 所以重复或并发扫描至多退还一次；它与 bindIfPresent 在存储侧互斥。不具备过期回收能力的旧适配器返回 false。
     *
     * @param reservationId 临时预占凭据
     * @param now           当前时刻，由调用方的可控时钟给出
     * @return 本次调用实际退还了一次预占时为 true
     */
    default boolean releaseExpiredTemporary(String reservationId, Instant now) {
        return false;
    }

    /**
     * 列出已经绑定到运行标识、还没有结算或释放的预占凭据，按创建时刻升序，同一时刻按凭据升序，最多 limit 条。
     * 终态对账用它找出运行已经进入终态、结算应答未确认的凭据；未绑定的临时凭据与已经结算或释放的凭据
     * 不在结果里。不具备能力的旧适配器返回空列表，不做任何终态补结。
     *
     * @param limit 最多取几条，必须是正数
     * @return 已经绑定、尚未结算或释放的凭据
     */
    default List<String> unsettledBoundLeases(int limit) {
        return List.of();
    }

    /**
     * 读一个作用域在某个周期的配额用量。
     *
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @return 配额用量，没有记录时为空
     */
    Optional<QuotaUsage> usage(String scopeRef, Instant periodStart);

    /**
     * 删除更新时间早于截止时刻的历史配额用量，返回删除行数。清理任务按保留期调用。
     * 仍关联未结算或待核对预占凭据的用量，以及凭据事实本身，都不删除；历史保留期只用于历史清理，
     * 不是预占超时。
     *
     * @param cutoff 截止时刻
     * @return 删除行数
     */
    int deleteUsageBefore(Instant cutoff);

    /**
     * 一次预占请求。
     *
     * @param reservationId 预占凭据，受理前是临时凭据，绑定之后是运行标识
     * @param scopeRef      作用域引用
     * @param callerRef     调用者标识
     * @param periodStart   周期起点
     * @param estimatedTokens 预占的 token 估算
     * @param maxRuns       每周期运行次数上限，零表示不限制
     * @param maxTokens     每周期 token 上限，零表示不限制
     * @param maxConcurrency 并发运行上限，零表示不限制
     * @param expiresAt     临时预占的到期时刻，为空表示不自动过期（兼容旧调用方）
     */
    record Request(String reservationId, String scopeRef, String callerRef, Instant periodStart, long estimatedTokens,
            int maxRuns, long maxTokens, int maxConcurrency, Instant expiresAt) {

        /**
         * 校验凭据、作用域、调用者与周期存在，数值非负。
         */
        public Request {
            Objects.requireNonNull(reservationId, "预占凭据不能为空");
            Objects.requireNonNull(scopeRef, "作用域引用不能为空");
            Objects.requireNonNull(callerRef, "调用者标识不能为空");
            Objects.requireNonNull(periodStart, "周期起点不能为空");
            if (estimatedTokens < 0L || maxRuns < 0 || maxTokens < 0L || maxConcurrency < 0) {
                throw new IllegalArgumentException("预占数值不能为负数");
            }
        }

        /**
         * 不带临时有效期的预占请求，兼容旧调用方与旧适配器。
         *
         * @param reservationId 预占凭据
         * @param scopeRef      作用域引用
         * @param callerRef     调用者标识
         * @param periodStart   周期起点
         * @param estimatedTokens 预占的 token 估算
         * @param maxRuns       每周期运行次数上限
         * @param maxTokens     每周期 token 上限
         * @param maxConcurrency 并发运行上限
         */
        public Request(String reservationId, String scopeRef, String callerRef, Instant periodStart,
                long estimatedTokens, int maxRuns, long maxTokens, int maxConcurrency) {
            this(reservationId, scopeRef, callerRef, periodStart, estimatedTokens, maxRuns, maxTokens, maxConcurrency,
                    null);
        }
    }

    /**
     * 预占结论：允许时带凭据，拒绝时带原因。
     *
     * @param granted     是否允许
     * @param rejection   拒绝原因，允许时为空
     * @param reservation 预占凭据，拒绝时为空
     * @param usage       预占后的用量，没有记录时为空
     */
    record Decision(boolean granted, Rejection rejection, Reservation reservation, QuotaUsage usage) {

        /**
         * 一次允许的预占。
         *
         * @param reservation 预占凭据
         * @param usage       预占后的用量
         * @return 结论
         */
        public static Decision granted(Reservation reservation, QuotaUsage usage) {
            return new Decision(true, null, Objects.requireNonNull(reservation, "预占凭据不能为空"), usage);
        }

        /**
         * 一次拒绝的预占。
         *
         * @param rejection 拒绝原因
         * @param usage     当前用量，没有记录时为空
         * @return 结论
         */
        public static Decision rejected(Rejection rejection, QuotaUsage usage) {
            return new Decision(false, Objects.requireNonNull(rejection, "拒绝原因不能为空"), null, usage);
        }
    }

    /**
     * 一次预占的凭据。
     *
     * @param reservationId 预占凭据
     * @param scopeRef      作用域引用
     * @param callerRef     调用者标识
     * @param periodStart   周期起点
     * @param reservedTokens 预占的 token 数
     */
    record Reservation(String reservationId, String scopeRef, String callerRef, Instant periodStart,
            long reservedTokens) {

        /**
         * 校验凭据、作用域、调用者与周期存在，token 非负。
         */
        public Reservation {
            Objects.requireNonNull(reservationId, "预占凭据不能为空");
            Objects.requireNonNull(scopeRef, "作用域引用不能为空");
            Objects.requireNonNull(callerRef, "调用者标识不能为空");
            Objects.requireNonNull(periodStart, "周期起点不能为空");
            if (reservedTokens < 0L) {
                throw new IllegalArgumentException("预占 token 不能为负数");
            }
        }
    }

    /**
     * 拒绝原因。
     */
    enum Rejection {

        /** 并发运行超过上限，按速率拒绝。 */
        RATE_LIMITED,

        /** 周期内的运行次数或 token 已经耗尽。 */
        BUDGET_EXHAUSTED
    }
}
