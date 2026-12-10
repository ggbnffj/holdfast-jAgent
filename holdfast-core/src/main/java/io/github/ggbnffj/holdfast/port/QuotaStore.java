package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * 配额存储端口：按作用域与周期原子预占、结算与释放。
 *
 * 职责说明：
 * 受理写库前用一次原子操作检查并预占一次运行与估算 token，写库后把临时凭据绑定到运行标识；运行结束时按实际用量
 * 结算并释放并发名额。预占、结算与释放都以凭据作为唯一标识，重复结算幂等。周期由策略折算后传入，
 * 内核不解释周期语义。
 *
 * 约束说明：
 * 适配器必须在存储内完成检查与更新，不能先查后写。无法完成读写时抛出 StorageException，由受理方按
 * 故障姿态决定拒绝还是放行。回放运行不经过这里。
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
     * 两者都不存在或运行标识已被另一条预占占用时抛出 StorageException。
     *
     * @param reservationId 临时预占凭据
     * @param runId         运行标识
     */
    void bind(String reservationId, String runId);

    /**
     * 按运行结算实际 token 并释放并发名额。预占记录不存在时不做任何事，返回当前用量。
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
     *
     * @param reservationId 预占凭据
     * @param scopeRef      作用域引用
     * @param periodStart   周期起点
     */
    void release(String reservationId, String scopeRef, Instant periodStart);

    /**
     * 读一个作用域在某个周期的配额用量。
     *
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @return 配额用量，没有记录时为空
     */
    Optional<QuotaUsage> usage(String scopeRef, Instant periodStart);

    /**
     * 删除更新时间早于截止时刻的配额数据，返回删除行数。清理任务按保留期调用。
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
     */
    record Request(String reservationId, String scopeRef, String callerRef, Instant periodStart, long estimatedTokens,
            int maxRuns, long maxTokens, int maxConcurrency) {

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
