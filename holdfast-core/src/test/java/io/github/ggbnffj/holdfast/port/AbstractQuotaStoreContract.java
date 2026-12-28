package io.github.ggbnffj.holdfast.port;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 配额存储的契约测试：预占、结算、释放、三个维度与周期隔离，以及临时预占的过期回收。
 *
 * 测试接缝说明：
 * 子类只提供一个空的配额存储；内存与 JDBC 适配器跑同一套断言。预占凭据用运行标识模拟。
 * 过期回收部分验证：到期只赋予核对资格，条件释放至多退还一次并按凭据自己的作用域与周期回退；
 * 绑定与条件释放在存储侧互斥，并发时只可能有效绑定或一次退还；已失效的凭据不能绑定。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public abstract class AbstractQuotaStoreContract {

    /** 周期起点。 */
    protected static final Instant PERIOD = Instant.parse("2026-12-09T00:00:00Z");

    /** 作用域。 */
    protected static final String SCOPE = "tenant-a";

    /** 调用者。 */
    protected static final String CALLER = "alice";

    /**
     * 提供一个空的配额存储。
     *
     * @return 配额存储
     */
    protected abstract QuotaStore store();

    @Test
    void shouldReserveAndSettleWithActualTokens() {
        QuotaStore store = store();
        QuotaStore.Decision decision = store.reserve(request("r1", 100L, 10, 1000L, 5));

        assertThat(decision.granted()).isTrue();
        assertThat(decision.usage().runs()).isEqualTo(1);
        assertThat(decision.usage().tokens()).isEqualTo(100L);

        store.settle("r1", SCOPE, PERIOD, 30L);

        QuotaUsage usage = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isEqualTo(1);
        assertThat(usage.tokens()).isEqualTo(30L);
    }

    @Test
    void shouldReleaseAReservationThatNeverStarted() {
        QuotaStore store = store();
        store.reserve(request("r1", 100L, 10, 1000L, 5));

        store.release("r1", SCOPE, PERIOD);

        QuotaUsage usage = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isZero();
        assertThat(usage.tokens()).isZero();
    }

    @Test
    void shouldRejectWhenRunsAreExhausted() {
        QuotaStore store = store();
        assertThat(store.reserve(request("r1", 0L, 1, 1000L, 5)).granted()).isTrue();

        QuotaStore.Decision rejected = store.reserve(request("r2", 0L, 1, 1000L, 5));

        assertThat(rejected.granted()).isFalse();
        assertThat(rejected.rejection()).isEqualTo(QuotaStore.Rejection.BUDGET_EXHAUSTED);
    }

    @Test
    void shouldRejectWhenTokensAreExhausted() {
        QuotaStore store = store();
        assertThat(store.reserve(request("r1", 900L, 10, 1000L, 5)).granted()).isTrue();

        QuotaStore.Decision rejected = store.reserve(request("r2", 200L, 10, 1000L, 5));

        assertThat(rejected.granted()).isFalse();
        assertThat(rejected.rejection()).isEqualTo(QuotaStore.Rejection.BUDGET_EXHAUSTED);
    }

    @Test
    void shouldRejectWhenConcurrencyIsExceeded() {
        QuotaStore store = store();
        assertThat(store.reserve(request("r1", 0L, 10, 1000L, 1)).granted()).isTrue();

        QuotaStore.Decision rejected = store.reserve(request("r2", 0L, 10, 1000L, 1));

        assertThat(rejected.granted()).isFalse();
        assertThat(rejected.rejection()).isEqualTo(QuotaStore.Rejection.RATE_LIMITED);
    }

    @Test
    void shouldBindATemporaryReservationToARunIdBeforeSettle() {
        QuotaStore store = store();
        store.reserve(request("temp-1", 100L, 10, 1000L, 5));

        store.bind("temp-1", "run-1");
        store.settle("run-1", SCOPE, PERIOD, 30L);

        QuotaUsage usage = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isEqualTo(1);
        assertThat(usage.tokens()).isEqualTo(30L);
    }

    @Test
    void shouldBindATemporaryReservationToARunIdBeforeRelease() {
        QuotaStore store = store();
        store.reserve(request("temp-2", 100L, 10, 1000L, 5));

        store.bind("temp-2", "run-2");
        store.release("run-2", SCOPE, PERIOD);

        QuotaUsage usage = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isZero();
        assertThat(usage.tokens()).isZero();
    }

    @Test
    void shouldTreatRepeatedBindToTheSameRunAsIdempotent() {
        QuotaStore store = store();
        store.reserve(request("temp-3", 100L, 10, 1000L, 5));

        store.bind("temp-3", "run-3");
        store.bind("temp-3", "run-3");

        QuotaUsage bound = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(bound.runs()).isEqualTo(1);
        assertThat(bound.tokens()).isEqualTo(100L);
        store.release("run-3", SCOPE, PERIOD);
        assertThat(store.usage(SCOPE, PERIOD).orElseThrow().runs()).isZero();
    }

    @Test
    void shouldRejectBindWhenNeitherTheTemporaryNorTheRunReservationExists() {
        QuotaStore store = store();

        assertThatThrownBy(() -> store.bind("missing", "run-x")).isInstanceOf(StorageException.class);
    }

    @Test
    void shouldStartANewPeriodFromZero() {
        QuotaStore store = store();
        Instant next = PERIOD.plusSeconds(86_400L);
        store.reserve(request("r1", 100L, 1, 1000L, 5));

        QuotaStore.Decision decision = store.reserve(new QuotaStore.Request("r2", SCOPE, CALLER, next, 100L, 1,
                1000L, 5));

        assertThat(decision.granted()).isTrue();
        assertThat(store.usage(SCOPE, next).orElseThrow().runs()).isEqualTo(1);
        assertThat(store.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);
    }

    @Test
    void shouldSettleOnlyOnce() {
        QuotaStore store = store();
        store.reserve(request("r1", 100L, 10, 1000L, 5));
        store.settle("r1", SCOPE, PERIOD, 30L);

        store.settle("r1", SCOPE, PERIOD, 500L);

        assertThat(store.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(30L);
    }

    @Test
    void shouldDeleteOldPeriodsAfterTheirLeasesAreSettledOrReleased() {
        QuotaStore store = store();
        store.reserve(request("r1", 0L, 10, 1000L, 5));
        store.release("r1", SCOPE, PERIOD);

        int deleted = store.deleteUsageBefore(PERIOD.plusSeconds(365L * 86_400L));

        assertThat(deleted).isGreaterThanOrEqualTo(1);
        assertThat(store.usage(SCOPE, PERIOD)).isEmpty();
    }

    @Test
    void shouldKeepPendingAndBoundLeasesAndTheirUsageWhenCleaningHistory() {
        QuotaStore store = store();
        Instant farFuture = Instant.parse("2100-01-01T00:00:00Z");
        store.reserve(request("temp-pending", 100L, 10, 1000L, 5));

        assertThat(store.deleteUsageBefore(farFuture)).isZero();
        assertThat(store.usage(SCOPE, PERIOD)).isPresent();
        store.release("temp-pending", SCOPE, PERIOD);
        assertThat(store.usage(SCOPE, PERIOD).orElseThrow().runs()).isZero();

        store.reserve(request("temp-bound", 100L, 10, 1000L, 5));
        store.bind("temp-bound", "run-bound");
        assertThat(store.deleteUsageBefore(farFuture)).isZero();
        store.settle("run-bound", SCOPE, PERIOD, 20L);
        assertThat(store.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(20L);

        int deleted = store.deleteUsageBefore(farFuture);
        assertThat(deleted).isGreaterThanOrEqualTo(1);
        assertThat(store.usage(SCOPE, PERIOD)).isEmpty();
    }

    @Test
    void shouldListOnlyExpiredTemporaryLeasesAndRefundThemAtMostOnce() {
        QuotaStore store = store();
        Instant expires = PERIOD.plusSeconds(120);
        assertThat(store.reserve(request("temp-exp", 100L, 10, 1000L, 5, expires)).granted()).isTrue();
        assertThat(store.reserve(request("temp-future", 50L, 10, 1000L, 5, expires.plusSeconds(60))).granted())
                .isTrue();

        assertThat(store.expiredTemporaryReservations(expires.minusSeconds(1), 10)).isEmpty();
        assertThat(store.expiredTemporaryReservations(expires, 10)).containsExactly("temp-exp");
        assertThat(store.releaseExpiredTemporary("temp-exp", expires.minusSeconds(1))).isFalse();
        assertThat(store.releaseExpiredTemporary("temp-exp", expires)).isTrue();
        assertThat(store.releaseExpiredTemporary("temp-exp", expires)).isFalse();
        assertThat(store.expiredTemporaryReservations(expires, 10)).isEmpty();

        QuotaUsage usage = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isEqualTo(1);
        assertThat(usage.tokens()).isEqualTo(50L);
    }

    @Test
    void shouldNotReleaseABoundLeaseAsExpiredTemporary() {
        QuotaStore store = store();
        Instant expires = PERIOD.plusSeconds(120);
        store.reserve(request("temp-bound", 100L, 10, 1000L, 5, expires));
        store.bind("temp-bound", "run-bound");

        Instant after = expires.plusSeconds(1);
        assertThat(store.expiredTemporaryReservations(after, 10)).isEmpty();
        assertThat(store.releaseExpiredTemporary("temp-bound", after)).isFalse();
        QuotaUsage usage = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isEqualTo(1);
        assertThat(usage.tokens()).isEqualTo(100L);

        store.release("run-bound", SCOPE, PERIOD);
        assertThat(store.usage(SCOPE, PERIOD).orElseThrow().runs()).isZero();
    }

    @Test
    void shouldRefundAnExpiredLeaseToItsOwnScopeAndPeriod() {
        QuotaStore store = store();
        Instant day2 = PERIOD.plusSeconds(86_400L);
        store.reserve(new QuotaStore.Request("temp-day1", SCOPE, CALLER, PERIOD, 100L, 10, 1000L, 5,
                PERIOD.plusSeconds(10)));
        store.reserve(new QuotaStore.Request("temp-day2", SCOPE, CALLER, day2, 50L, 10, 1000L, 5,
                day2.plusSeconds(10)));
        store.reserve(new QuotaStore.Request("temp-other", "tenant-b", "bob", PERIOD, 40L, 10, 1000L, 5,
                PERIOD.plusSeconds(10)));

        Instant after = PERIOD.plusSeconds(11);
        assertThat(store.releaseExpiredTemporary("temp-day1", after)).isTrue();

        QuotaUsage day1 = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(day1.runs()).isZero();
        assertThat(day1.tokens()).isZero();
        QuotaUsage next = store.usage(SCOPE, day2).orElseThrow();
        assertThat(next.runs()).isEqualTo(1);
        assertThat(next.tokens()).isEqualTo(50L);
        QuotaUsage other = store.usage("tenant-b", PERIOD).orElseThrow();
        assertThat(other.runs()).isEqualTo(1);
        assertThat(other.tokens()).isEqualTo(40L);
    }

    @Test
    void shouldUseTheLeaseOwnScopeAndPeriodWhenReleasedOrSettled() {
        QuotaStore store = store();
        Instant day2 = PERIOD.plusSeconds(86_400L);
        store.reserve(request("temp-own-release", 100L, 10, 1000L, 5));
        store.release("temp-own-release", "tenant-wrong", day2);
        QuotaUsage afterRelease = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(afterRelease.runs()).isZero();
        assertThat(afterRelease.tokens()).isZero();

        store.reserve(request("temp-own-settle", 100L, 10, 1000L, 5));
        store.settle("temp-own-settle", "tenant-wrong", day2, 30L);
        QuotaUsage afterSettle = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(afterSettle.runs()).isEqualTo(1);
        assertThat(afterSettle.tokens()).isEqualTo(30L);
        assertThat(store.usage("tenant-wrong", day2)).isEmpty();
    }

    @Test
    void shouldListOnlyUnsettledBoundLeasesAndForgetThemAfterSettleOrRelease() {
        QuotaStore store = store();
        Instant expires = PERIOD.plusSeconds(120);
        store.reserve(request("temp-unsettled", 100L, 10, 1000L, 5, expires));
        assertThat(store.unsettledBoundLeases(10)).as("临时凭据不在待补结列表里").isEmpty();

        store.bind("temp-unsettled", "run-unsettled-1");
        assertThat(store.unsettledBoundLeases(10)).containsExactly("run-unsettled-1");
        store.settle("run-unsettled-1", SCOPE, PERIOD, 30L);
        assertThat(store.unsettledBoundLeases(10)).as("结算后不再出现").isEmpty();

        store.reserve(request("temp-unsettled-2", 50L, 10, 1000L, 5, expires));
        store.bind("temp-unsettled-2", "run-unsettled-2");
        assertThat(store.unsettledBoundLeases(10)).containsExactly("run-unsettled-2");
        store.release("run-unsettled-2", SCOPE, PERIOD);
        assertThat(store.unsettledBoundLeases(10)).as("释放后不再出现").isEmpty();
    }

    @Test
    void shouldBoundUnsettledBoundLeasesAndRejectANonPositiveLimit() {
        QuotaStore store = store();
        Instant expires = PERIOD.plusSeconds(120);
        for (int index = 0; index < 3; index++) {
            store.reserve(request("temp-order-" + index, 10L, 10, 1000L, 5, expires));
            store.bind("temp-order-" + index, "run-order-" + index);
        }

        assertThat(store.unsettledBoundLeases(2)).hasSize(2);
        assertThat(store.unsettledBoundLeases(10))
                .containsExactlyInAnyOrder("run-order-0", "run-order-1", "run-order-2");
        assertThatThrownBy(() -> store.unsettledBoundLeases(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldBindOnlyWhileTheTemporaryReservationIsStillValid() {
        QuotaStore store = store();
        store.reserve(request("temp-valid", 100L, 10, 1000L, 5));

        assertThat(store.bindIfPresent("temp-valid", "run-valid")).isTrue();
        assertThat(store.bindIfPresent("temp-valid", "run-valid")).as("重复绑定视为已经绑定").isTrue();
        assertThat(store.bindIfPresent("temp-unknown", "run-unknown")).as("两者都不在时报失效").isFalse();

        QuotaUsage usage = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isEqualTo(1);
        assertThat(usage.tokens()).isEqualTo(100L);
    }

    @Test
    void shouldRefuseToBindAReservationThatWasAlreadyRefundedAsExpired() {
        QuotaStore store = store();
        Instant expires = PERIOD.plusSeconds(120);
        store.reserve(request("temp-late", 100L, 10, 1000L, 5, expires));
        assertThat(store.releaseExpiredTemporary("temp-late", expires)).isTrue();

        assertThat(store.bindIfPresent("temp-late", "run-late")).isFalse();
        assertThatThrownBy(() -> store.bind("temp-late", "run-late")).isInstanceOf(StorageException.class);
        QuotaUsage usage = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isZero();
        assertThat(usage.tokens()).isZero();
    }

    @Test
    void shouldNeverTreatALeaseWithoutAnExpiryAsExpired() {
        QuotaStore store = store();
        Instant farFuture = Instant.parse("2100-01-01T00:00:00Z");
        store.reserve(request("temp-legacy", 100L, 10, 1000L, 5));

        assertThat(store.expiredTemporaryReservations(farFuture, 10)).isEmpty();
        assertThat(store.releaseExpiredTemporary("temp-legacy", farFuture)).isFalse();
        assertThat(store.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);
    }

    @Test
    void shouldEndUpWithEitherAValidBindingOrASingleRefundWhenTheyRace() throws Exception {
        QuotaStore store = store();
        Instant expires = PERIOD.plusSeconds(120);
        store.reserve(request("temp-race", 100L, 10, 1000L, 5, expires));

        List<Boolean> outcomes = race(() -> store.bindIfPresent("temp-race", "run-race"),
                () -> store.releaseExpiredTemporary("temp-race", expires));

        assertThat(outcomes.get(0) ^ outcomes.get(1)).as("绑定与退还恰好一个成立：%s", outcomes).isTrue();
        QuotaUsage usage = store.usage(SCOPE, PERIOD).orElseThrow();
        if (outcomes.get(0)) {
            assertThat(usage.runs()).isEqualTo(1);
            assertThat(usage.tokens()).isEqualTo(100L);
            store.settle("run-race", SCOPE, PERIOD, 30L);
            assertThat(store.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(30L);
        } else {
            assertThat(usage.runs()).isZero();
            assertThat(usage.tokens()).isZero();
        }
    }

    @Test
    void shouldRefundAtMostOnceWhenTwoScannersReleaseTheSameExpiredLease() throws Exception {
        QuotaStore store = store();
        Instant expires = PERIOD.plusSeconds(120);
        store.reserve(request("temp-twice", 100L, 10, 1000L, 5, expires));

        List<Boolean> outcomes = race(() -> store.releaseExpiredTemporary("temp-twice", expires),
                () -> store.releaseExpiredTemporary("temp-twice", expires));

        assertThat(outcomes.stream().filter(Boolean::booleanValue).count()).isEqualTo(1L);
        QuotaUsage usage = store.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isZero();
        assertThat(usage.tokens()).isZero();
    }

    /**
     * 让两个操作在同一时刻起跑，返回它们的结果。
     *
     * @param left  第一个操作
     * @param right 第二个操作
     * @return 两个操作的结果，按下标对应
     * @throws Exception 线程池等待失败
     */
    private static List<Boolean> race(Callable<Boolean> left, Callable<Boolean> right) throws Exception {
        ThreadPoolExecutor pool = new ThreadPoolExecutor(2, 2, 0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(), runnable -> {
                    Thread thread = new Thread(runnable, "holdfast-quota-race");
                    thread.setDaemon(true);
                    return thread;
                });
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<Boolean> first = pool.submit(() -> {
                start.await();
                return left.call();
            });
            Future<Boolean> second = pool.submit(() -> {
                start.await();
                return right.call();
            });
            start.countDown();
            return List.of(first.get(30L, TimeUnit.SECONDS), second.get(30L, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldGrantExactlyOneOfManyConcurrentReservations() throws Exception {
        QuotaStore store = store();
        int threads = 4;
        ThreadPoolExecutor pool = new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(), runnable -> {
                    Thread thread = new Thread(runnable, "holdfast-quota-contract");
                    thread.setDaemon(true);
                    return thread;
                });
        CountDownLatch start = new CountDownLatch(1);
        List<Future<QuotaStore.Decision>> futures = new ArrayList<>(threads);
        try {
            for (int index = 0; index < threads; index++) {
                String reservationId = "concurrent-" + index;
                futures.add(pool.submit(() -> {
                    start.await();
                    return store.reserve(request(reservationId, 0L, 1, 1000L, 0));
                }));
            }
            start.countDown();
            int granted = 0;
            for (Future<QuotaStore.Decision> future : futures) {
                if (future.get(30L, TimeUnit.SECONDS).granted()) {
                    granted++;
                }
            }
            assertThat(granted).isEqualTo(1);
            assertThat(store.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * 构造一个预占请求。
     *
     * @param reservationId 凭据
     * @param tokens        估算 token
     * @param maxRuns       运行上限
     * @param maxTokens     token 上限
     * @param concurrency   并发上限
     * @return 预占请求
     */
    protected static QuotaStore.Request request(String reservationId, long tokens, int maxRuns, long maxTokens,
            int concurrency) {
        return new QuotaStore.Request(reservationId, SCOPE, CALLER, PERIOD, tokens, maxRuns, maxTokens, concurrency);
    }

    /**
     * 构造一个带临时有效期的预占请求。
     *
     * @param reservationId 凭据
     * @param tokens        估算 token
     * @param maxRuns       运行上限
     * @param maxTokens     token 上限
     * @param concurrency   并发上限
     * @param expiresAt     临时预占到期时刻
     * @return 预占请求
     */
    protected static QuotaStore.Request request(String reservationId, long tokens, int maxRuns, long maxTokens,
            int concurrency, Instant expiresAt) {
        return new QuotaStore.Request(reservationId, SCOPE, CALLER, PERIOD, tokens, maxRuns, maxTokens, concurrency,
                expiresAt);
    }
}
