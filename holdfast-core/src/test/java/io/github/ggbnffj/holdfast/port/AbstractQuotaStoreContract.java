package io.github.ggbnffj.holdfast.port;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 配额存储的契约测试：预占、结算、释放、三个维度与周期隔离。
 *
 * 测试接缝说明：
 * 子类只提供一个空的配额存储；内存与 JDBC 适配器跑同一套断言。预占凭据用运行标识模拟。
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
    void shouldDeleteOldPeriods() {
        QuotaStore store = store();
        store.reserve(request("r1", 0L, 10, 1000L, 5));

        int deleted = store.deleteUsageBefore(PERIOD.plusSeconds(365L * 86_400L));

        assertThat(deleted).isGreaterThanOrEqualTo(1);
        assertThat(store.usage(SCOPE, PERIOD)).isEmpty();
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
}
