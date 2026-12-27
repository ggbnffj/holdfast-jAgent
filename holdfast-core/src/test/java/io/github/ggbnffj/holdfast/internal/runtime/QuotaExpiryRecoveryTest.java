package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.InMemoryQuotaStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.QuotaBindingState;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 临时配额预占过期回收的端到端契约：独立有效期与扫描间隔、持久关联、调度保护、竞态与故障姿态。
 *
 * 测试接缝说明：
 * 用虚拟时钟拨动 T 与 S，用手动执行器掌握调度时机，用脚本化假模型与假工具统计实际派发次数。
 * 在存储端口两侧用代理注入中断、延迟与故障，断言只看配额用量、运行状态、模型请求与工具调用次数。
 *
 * @author liushuo
 * @date 2026/12/26
 */
@Timeout(30)
class QuotaExpiryRecoveryTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String SCOPE = "tenant-a";
    private static final String QUESTION = "你好";
    private static final String ANSWER = "你好！";
    private static final Usage USAGE = new Usage(3, 5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Instant PERIOD = Instant.parse("2026-01-01T00:00:00Z");
    private static final Duration TTL = Duration.ofSeconds(10);
    private static final Duration SCAN = Duration.ofSeconds(3);
    private static final long ESTIMATE = 100L;
    private static final int NO_LIMIT = 0;
    private static final Object UNHANDLED = new Object();

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor executor = new ManualExecutor();
    private final ScriptedFakeModel model = new ScriptedFakeModel();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final InMemoryQuotaStore quota = new InMemoryQuotaStore();

    @Test
    void shouldUseIndependentPositiveDefaultsForTemporaryTtlAndScanInterval() {
        assertThat(QuotaPolicy.disabled().temporaryTtl()).isEqualTo(Duration.ofSeconds(120));
        assertThat(QuotaPolicy.disabled().expiryScanInterval()).isEqualTo(Duration.ofSeconds(30));

        QuotaPolicy legacy = new QuotaPolicy(true, Duration.ofDays(1), 1, 1000L, 1, ESTIMATE,
                Duration.ofDays(90), false);
        assertThat(legacy.temporaryTtl()).isEqualTo(QuotaPolicy.DEFAULT_TEMPORARY_TTL);
        assertThat(legacy.expiryScanInterval()).isEqualTo(QuotaPolicy.DEFAULT_SCAN_INTERVAL);

        assertThatThrownBy(() -> new QuotaPolicy(true, Duration.ofDays(1), 1, 1000L, 1, ESTIMATE,
                Duration.ofDays(90), false, Duration.ZERO, Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new QuotaPolicy(true, Duration.ofDays(1), 1, 1000L, 1, ESTIMATE,
                Duration.ofDays(90), false, Duration.ofSeconds(-1), Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new QuotaPolicy(true, Duration.ofDays(1), 1, 1000L, 1, ESTIMATE,
                Duration.ofDays(90), false, Duration.ofSeconds(1), Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new QuotaPolicy(true, Duration.ofDays(1), 1, 1000L, 1, ESTIMATE,
                Duration.ofDays(90), false, Duration.ofSeconds(1), Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldReturnRunsTokensAndConcurrencyWithinTPlusSForAnOrphanReservation() {
        Kernel kernel = kernel(defaultPolicy(), quota, store);
        reserveOrphan(quota, "quota-orphan", SCOPE, CALLER, PERIOD, ESTIMATE, 10, 1000L, 1,
                PERIOD.plus(TTL));
        kernel.sweepQueuedRuns();

        clock.advance(TTL.minusSeconds(1));
        kernel.sweepQueuedRuns();
        AgentSession blocked = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        assertThatThrownBy(() -> send(kernel, blocked, QUESTION, null))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected ->
                        assertThat(rejected.reason()).isEqualTo(AdmissionRejectedException.Reason.RATE_LIMITED));

        clock.advance(Duration.ofSeconds(1));
        kernel.sweepQueuedRuns();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);

        clock.advance(SCAN);
        kernel.sweepQueuedRuns();
        QuotaUsage refunded = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(refunded.runs()).isZero();
        assertThat(refunded.tokens()).isZero();
        assertThat(model.requests()).isEmpty();

        model.willReply(ANSWER, USAGE);
        AgentSession next = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = send(kernel, next, QUESTION, null);
        executor.runAll();
        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
    }

    @Test
    void shouldRefundOnlyTheOriginalScopeAndPeriodAcrossPeriodBoundary() {
        Kernel kernel = kernel(defaultPolicy(), quota, store);
        Instant day2 = PERIOD.plusSeconds(86_400L);
        reserveOrphan(quota, "quota-day1", SCOPE, CALLER, PERIOD, ESTIMATE, 10, 1000L, 5,
                PERIOD.plus(TTL));
        reserveOrphan(quota, "quota-day2", SCOPE, CALLER, day2, 50L, 10, 1000L, 5, day2.plus(TTL));
        reserveOrphan(quota, "quota-other", "tenant-b", "bob", day2, 40L, 10, 1000L, 5,
                day2.plus(TTL));

        clock.advance(Duration.ofSeconds(86_400L).plusSeconds(1));
        kernel.sweepExpiredQuotaReservations();

        QuotaUsage day1 = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(day1.runs()).isZero();
        assertThat(day1.tokens()).isZero();
        QuotaUsage next = quota.usage(SCOPE, day2).orElseThrow();
        assertThat(next.runs()).isEqualTo(1);
        assertThat(next.tokens()).isEqualTo(50L);
        QuotaUsage other = quota.usage("tenant-b", day2).orElseThrow();
        assertThat(other.runs()).isEqualTo(1);
        assertThat(other.tokens()).isEqualTo(40L);
    }

    @Test
    void shouldNotReclaimAReservationThatAlreadyHasARunEvenWithoutRequestId() {
        ExecutionStore crashing = wrap(ExecutionStore.class, store, (method, args) -> {
            if ("admitRun".equals(method.getName())) {
                delegate(store, method, args);
                throw new SimulatedCrash();
            }
            return UNHANDLED;
        });
        AtomicBoolean markFailing = new AtomicBoolean(true);
        ExecutionStore guarded = wrap(ExecutionStore.class, crashing, (method, args) -> {
            if ("markQuotaBound".equals(method.getName()) && markFailing.get()) {
                throw new StorageException("模拟确认绑定失败");
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(defaultPolicy(), quota, guarded);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, null)).isInstanceOf(SimulatedCrash.class);

        List<RunRecord> runs = store.runsBySession(session.sessionId(), 10);
        assertThat(runs).hasSize(1);
        RunRecord pending = runs.get(0);
        assertThat(pending.requestId()).isNull();
        assertThat(pending.quotaBinding()).isEqualTo(QuotaBindingState.PENDING);
        assertThat(pending.quotaReservationId()).isNotNull();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);

        assertThat(store.queuedRuns(10)).isEmpty();
        assertThat(store.nextQueuedRun(session.sessionId())).isEmpty();
        assertThat(store.acquire(session.sessionId(), pending.runId(), HolderToken.issue(), LEASE)).isFalse();
        kernel.sweepQueuedRuns();
        executor.runAll();
        assertThat(model.requests()).as("绑定未确认前不派发").isEmpty();
        assertThat(store.run(pending.runId()).orElseThrow().quotaBinding()).isEqualTo(QuotaBindingState.PENDING);

        clock.advance(TTL.plus(SCAN));
        kernel.sweepQueuedRuns();
        QuotaUsage kept = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(kept.runs()).isEqualTo(1);
        assertThat(kept.tokens()).isEqualTo(ESTIMATE);
        assertThat(model.requests()).isEmpty();

        markFailing.set(false);
        kernel.sweepQueuedRuns();
        executor.runAll();
        assertThat(model.requests()).hasSize(1);
        assertThat(store.run(pending.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(store.run(pending.runId()).orElseThrow().quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(8L);
    }

    @Test
    void shouldNotReserveExtraQuotaForDuplicateOrConflictingAdmissions() {
        Kernel kernel = kernel(defaultPolicy(), quota, store);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle first = send(kernel, session, QUESTION, "req-1");
        RunHandle duplicate = send(kernel, session, QUESTION, "req-1");
        assertThat(duplicate.runId()).isEqualTo(first.runId());
        QuotaUsage afterDuplicate = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(afterDuplicate.runs()).isEqualTo(1);
        assertThat(afterDuplicate.tokens()).isEqualTo(ESTIMATE);

        assertThatThrownBy(() -> send(kernel, session, "不同内容", "req-1"))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected -> assertThat(rejected.reason())
                        .isEqualTo(AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT));
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);

        executor.runAll();
        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
    }

    @Test
    void shouldNotReclaimBoundRunsAcrossTWhileQueued() {
        Kernel kernel = kernel(defaultPolicy(), quota, store);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = send(kernel, session, QUESTION, null);
        assertThat(store.run(handle.runId()).orElseThrow().quotaBinding()).isEqualTo(QuotaBindingState.BOUND);

        clock.advance(TTL.plus(SCAN));
        kernel.sweepQueuedRuns();
        QuotaUsage kept = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(kept.runs()).isEqualTo(1);
        assertThat(kept.tokens()).isEqualTo(ESTIMATE);

        executor.runAll();
        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(8L);
    }

    @Test
    void shouldNotReclaimARunWaitingForApprovalAcrossT() {
        FakeTools tools = new FakeTools();
        Kernel kernel = kernel(defaultPolicy(), quota, store, tools);
        model.willCallTools(List.of(new ToolCall("c1", "write", "{\"text\":\"你好\"}")), USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = send(kernel, session, "执行写操作", null);
        executor.runAll();

        RunRecord waiting = store.run(handle.runId()).orElseThrow();
        assertThat(waiting.status()).isEqualTo(RunStatus.WAITING);
        assertThat(waiting.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(tools.calls()).isZero();

        clock.advance(TTL.plus(SCAN));
        kernel.sweepQueuedRuns();
        QuotaUsage kept = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(kept.runs()).isEqualTo(1);
        assertThat(kept.tokens()).isEqualTo(ESTIMATE);
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);
        assertThat(tools.calls()).isZero();
    }

    @Test
    void shouldRefundExactlyOnceWhenTwoScannersRace() throws Exception {
        Kernel first = kernel(defaultPolicy(), quota, store);
        Kernel second = kernel(defaultPolicy(), quota, store);
        reserveOrphan(quota, "quota-race", SCOPE, CALLER, PERIOD, ESTIMATE, 10, 1000L, 5,
                PERIOD.plus(TTL));
        clock.advance(TTL);

        ExecutorService pool = new ThreadPoolExecutor(2, 2, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread thread = new Thread(runnable, "holdfast-quota-expiry-scanner");
                    thread.setDaemon(true);
                    return thread;
                });
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<Integer> left = pool.submit(() -> {
                start.await();
                return first.sweepExpiredQuotaReservations();
            });
            Future<Integer> right = pool.submit(() -> {
                start.await();
                return second.sweepExpiredQuotaReservations();
            });
            start.countDown();
            int released = left.get(30L, TimeUnit.SECONDS) + right.get(30L, TimeUnit.SECONDS);
            assertThat(released).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
        QuotaUsage usage = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isZero();
        assertThat(usage.tokens()).isZero();

        assertThat(first.sweepExpiredQuotaReservations()).isZero();
        assertThat(second.sweepExpiredQuotaReservations()).isZero();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isZero();
    }

    @Test
    void shouldKeepAValidBindingWhenALateAdmissionRacesWithReclaim() {
        Instant expires = PERIOD.plus(TTL);
        reserveOrphan(quota, "quota-late-bind", SCOPE, CALLER, PERIOD, ESTIMATE, 10, 1000L, 5, expires);
        clock.advance(TTL);
        AtomicBoolean bound = new AtomicBoolean();
        QuotaStore racing = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("reserve".equals(method.getName()) && bound.compareAndSet(false, true)) {
                QuotaStore.Request request = (QuotaStore.Request) args[0];
                return QuotaStore.Decision.granted(new QuotaStore.Reservation("quota-late-bind",
                        request.scopeRef(), request.callerRef(), request.periodStart(), request.estimatedTokens()),
                        quota.usage(request.scopeRef(), request.periodStart()).orElse(null));
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(defaultPolicy(), racing, store);
        model.willReply(ANSWER, USAGE);
        AtomicBoolean admittedInHook = new AtomicBoolean();
        QuotaStore hooking = wrap(QuotaStore.class, racing, (method, args) -> {
            if ("releaseExpiredTemporary".equals(method.getName()) && admittedInHook.compareAndSet(false, true)) {
                AgentSession late = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
                send(kernel, late, QUESTION, null);
            }
            return UNHANDLED;
        });
        Kernel scanner = kernel(defaultPolicy(), hooking, store);

        assertThat(scanner.sweepExpiredQuotaReservations()).isZero();

        List<RunRecord> runs = store.queuedRuns(10);
        assertThat(runs).hasSize(1);
        RunRecord run = runs.get(0);
        assertThat(run.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        QuotaUsage usage = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isEqualTo(1);
        assertThat(usage.tokens()).isEqualTo(ESTIMATE);
        assertThat(model.requests()).isEmpty();

        executor.runAll();
        assertThat(store.run(run.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(8L);
    }

    @Test
    void shouldRefundOnceAndNeverDispatchWhenReclaimWinsAgainstALateAdmission() {
        Instant expires = PERIOD.plus(TTL);
        reserveOrphan(quota, "quota-late-refund", SCOPE, CALLER, PERIOD, ESTIMATE, 10, 1000L, 5, expires);
        clock.advance(TTL);
        FakeTools tools = new FakeTools();
        AtomicBoolean fixed = new AtomicBoolean();
        QuotaStore late = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("reserve".equals(method.getName()) && fixed.compareAndSet(false, true)) {
                QuotaStore.Request request = (QuotaStore.Request) args[0];
                return QuotaStore.Decision.granted(new QuotaStore.Reservation("quota-late-refund",
                        request.scopeRef(), request.callerRef(), request.periodStart(), request.estimatedTokens()),
                        quota.usage(request.scopeRef(), request.periodStart()).orElse(null));
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(defaultPolicy(), late, store, tools);
        model.willCallTools(List.of(new ToolCall("c1", "echo", "{\"text\":\"你好\"}")), USAGE);

        assertThat(kernel.sweepExpiredQuotaReservations()).isEqualTo(1);
        QuotaUsage refunded = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(refunded.runs()).isZero();
        assertThat(refunded.tokens()).isZero();

        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        assertThatThrownBy(() -> send(kernel, session, QUESTION, null))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected -> assertThat(rejected.reason())
                        .isEqualTo(AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE));

        QuotaUsage afterLate = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(afterLate.runs()).isZero();
        assertThat(afterLate.tokens()).isZero();
        assertThat(store.runsBySession(session.sessionId(), 10)).isEmpty();
        assertThat(store.queuedRuns(10)).isEmpty();
        executor.runAll();
        assertThat(model.requests()).isEmpty();
        assertThat(tools.calls()).isZero();
    }

    @Test
    void shouldRetryFailedItemsWithoutBlockingOthersAndKeepUndeterminedOnes() {
        Instant expires = PERIOD.plus(TTL);
        reserveOrphan(quota, "quota-bad-release", SCOPE, CALLER, PERIOD, 10L, 10, 1000L, 5, expires);
        reserveOrphan(quota, "quota-bad-lookup", SCOPE, CALLER, PERIOD, 20L, 10, 1000L, 5, expires);
        reserveOrphan(quota, "quota-good", SCOPE, CALLER, PERIOD, 30L, 10, 1000L, 5, expires);
        clock.advance(TTL);
        AtomicBoolean quotaFailing = new AtomicBoolean(true);
        AtomicBoolean lookupFailing = new AtomicBoolean(true);
        QuotaStore flakyQuota = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("releaseExpiredTemporary".equals(method.getName()) && quotaFailing.get()
                    && "quota-bad-release".equals(args[0])) {
                throw new StorageException("模拟释放失败");
            }
            return UNHANDLED;
        });
        ExecutionStore flakyStore = wrap(ExecutionStore.class, store, (method, args) -> {
            if ("runByQuotaReservation".equals(method.getName()) && lookupFailing.get()
                    && "quota-bad-lookup".equals(args[0])) {
                throw new StorageException("模拟查询失败");
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(defaultPolicy(), flakyQuota, flakyStore);

        assertThat(kernel.sweepExpiredQuotaReservations()).isEqualTo(1);
        QuotaUsage partial = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(partial.runs()).isEqualTo(2);
        assertThat(partial.tokens()).isEqualTo(30L);

        quotaFailing.set(false);
        lookupFailing.set(false);
        assertThat(kernel.sweepExpiredQuotaReservations()).isEqualTo(2);
        QuotaUsage healed = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(healed.runs()).isZero();
        assertThat(healed.tokens()).isZero();
    }

    @Test
    void shouldKeepTheLeaseWhenTheExecutionStoreCannotAnswerTheAssociation() {
        reserveOrphan(quota, "quota-unknown", SCOPE, CALLER, PERIOD, ESTIMATE, 10, 1000L, 5,
                PERIOD.plus(TTL));
        clock.advance(TTL);
        ExecutionStore oldAdapter = wrap(ExecutionStore.class, store, (method, args) -> {
            if ("runByQuotaReservation".equals(method.getName())) {
                throw new UnsupportedOperationException("旧适配器不支持按预占凭据查运行");
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(defaultPolicy(), quota, oldAdapter);

        assertThat(kernel.sweepExpiredQuotaReservations()).isZero();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);
    }

    @Test
    void shouldDrainABacklogOfExpiredReservationsInBoundedBatches() {
        QuotaPolicy unbounded = new QuotaPolicy(true, Duration.ofDays(1), NO_LIMIT, 0L, NO_LIMIT, 1L,
                Duration.ofDays(90), false, TTL, SCAN);
        List<Integer> limits = new ArrayList<>();
        Kernel kernel = kernel(unbounded, countingScans(quota, limits), store);
        int total = 150;
        for (int index = 0; index < total; index++) {
            reserveOrphan(quota, "quota-backlog-" + index, SCOPE, CALLER, PERIOD, 1L, NO_LIMIT, 0L,
                    NO_LIMIT, PERIOD.plus(TTL));
        }
        clock.advance(TTL);

        assertThat(kernel.sweepExpiredQuotaReservations()).isEqualTo(100);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(50);
        assertThat(kernel.sweepExpiredQuotaReservations()).isEqualTo(50);
        QuotaUsage drained = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(drained.runs()).isZero();
        assertThat(drained.tokens()).isZero();
        assertThat(limits).isNotEmpty().containsOnly(Kernel.QUOTA_EXPIRY_BATCH);
    }

    @Test
    void shouldGateTheExpiryScanByTheScanInterval() {
        reserveOrphan(quota, "quota-gated", SCOPE, CALLER, PERIOD, ESTIMATE, 10, 1000L, 5, PERIOD.plus(TTL));
        List<Integer> scans = new ArrayList<>();
        Kernel kernel = kernel(defaultPolicy(), countingScans(quota, scans), store);

        kernel.sweepQueuedRuns();
        assertThat(scans).as("第一次巡检总是扫描").hasSize(1);

        clock.advance(SCAN.minusMillis(1));
        kernel.sweepQueuedRuns();
        assertThat(scans).as("距上次扫描差 1 毫秒到 S，不扫描").hasSize(1);

        clock.advance(Duration.ofMillis(1));
        kernel.sweepQueuedRuns();
        kernel.sweepQueuedRuns();
        assertThat(scans).as("到 S 扫描一次，紧接着的巡检不再扫描").hasSize(2);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).as("尚未到 T，不回收").isEqualTo(1);

        clock.advance(TTL);
        kernel.sweepQueuedRuns();
        assertThat(scans).hasSize(3);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isZero();
    }

    @Test
    void shouldRejectALateAdmissionUnderFailOpenWhenTheReservationWasAlreadyRefunded() {
        reserveOrphan(quota, "quota-late-open", SCOPE, CALLER, PERIOD, ESTIMATE, 10, 1000L, 1, PERIOD.plus(TTL));
        clock.advance(TTL);
        FakeTools tools = new FakeTools();
        AtomicInteger lateAdmissions = new AtomicInteger(2);
        QuotaStore late = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("reserve".equals(method.getName()) && lateAdmissions.getAndDecrement() > 0) {
                return reuseReservation("quota-late-open", (QuotaStore.Request) args[0], quota);
            }
            return UNHANDLED;
        });
        QuotaPolicy failOpen = new QuotaPolicy(true, Duration.ofDays(1), 10, 1000L, 1, ESTIMATE, Duration.ofDays(90),
                true, TTL, SCAN);
        Kernel kernel = kernel(failOpen, late, store, tools);
        model.willCallTools(List.of(new ToolCall("c1", "echo", "{\"text\":\"你好\"}")), USAGE);
        model.willReply(ANSWER, USAGE);

        assertThat(kernel.sweepExpiredQuotaReservations()).isEqualTo(1);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isZero();

        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        assertThatThrownBy(() -> send(kernel, session, QUESTION, "late-open-1"))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, QuotaExpiryRecoveryTest::assertExpired);
        assertThatThrownBy(() -> send(kernel, session, QUESTION, "late-open-1"))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, QuotaExpiryRecoveryTest::assertExpired);

        assertThat(store.runsBySession(session.sessionId(), 10)).isEmpty();
        assertThat(store.queuedRuns(10)).isEmpty();
        assertThat(store.findRun(IdempotencyKey.of(CALLER, "late-open-1"))).isEmpty();
        executor.runAll();
        assertThat(model.requests()).isEmpty();
        assertThat(tools.calls()).isZero();
        QuotaUsage afterLate = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(afterLate.runs()).isZero();
        assertThat(afterLate.tokens()).isZero();

        RunHandle fresh = send(kernel, session, QUESTION, "fresh-1");
        executor.runAll();
        assertThat(fresh.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(2);
        assertThat(tools.calls()).isEqualTo(1);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(16L);
    }

    @Test
    void shouldRejectAdmissionsWhenTheExecutionStoreCannotConfirmQuotaBinding() {
        ExecutionStore legacy = wrap(ExecutionStore.class, store, (method, args) ->
                "supportsQuotaBinding".equals(method.getName()) ? Boolean.FALSE : UNHANDLED);
        Kernel kernel = kernel(defaultPolicy(), quota, legacy);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, "legacy-exec-1"))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected -> {
                    assertThat(rejected.reason()).isEqualTo(AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE);
                    assertThat(rejected.getMessage()).contains("配额绑定确认能力");
                });
        assertThatThrownBy(() -> send(kernel, session, QUESTION, "legacy-exec-1"))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected ->
                        assertThat(rejected.reason()).isEqualTo(AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE));

        assertThat(quota.usage(SCOPE, PERIOD)).as("写库前拒绝，没有预占").isEmpty();
        assertThat(store.runsBySession(session.sessionId(), 10)).isEmpty();
        assertThat(store.queuedRuns(10)).isEmpty();
        assertThat(store.findRun(IdempotencyKey.of(CALLER, "legacy-exec-1"))).isEmpty();
        executor.runAll();
        assertThat(model.requests()).isEmpty();
    }

    @Test
    void shouldRejectAdmissionsWhenTheQuotaStoreCannotTrackTemporaryExpiry() {
        InMemoryQuotaStore backing = new InMemoryQuotaStore();
        Kernel kernel = kernel(defaultPolicy(), new LegacyQuotaStore(backing), store);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, "legacy-quota-1"))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected -> {
                    assertThat(rejected.reason()).isEqualTo(AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE);
                    assertThat(rejected.getMessage()).contains("临时预占过期回收能力");
                });

        assertThat(backing.usage(SCOPE, PERIOD)).as("写库前拒绝，没有预占").isEmpty();
        assertThat(store.runsBySession(session.sessionId(), 10)).isEmpty();
        executor.runAll();
        assertThat(model.requests()).isEmpty();
    }

    @Test
    void shouldLeaveTheLegacyBehaviourUntouchedWhenQuotaIsDisabled() {
        ExecutionStore legacyExecution = wrap(ExecutionStore.class, store, (method, args) ->
                "supportsQuotaBinding".equals(method.getName()) ? Boolean.FALSE : UNHANDLED);
        Kernel kernel = kernel(QuotaPolicy.disabled(), new LegacyQuotaStore(new InMemoryQuotaStore()), legacyExecution);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = send(kernel, session, QUESTION, "disabled-1");
        executor.runAll();

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
        assertThat(store.run(handle.runId()).orElseThrow().quotaBinding()).isEqualTo(QuotaBindingState.NONE);
        assertThat(kernel.sweepExpiredQuotaReservations()).isZero();
    }

    @Test
    void shouldKeepOldAdaptersLoadableThroughAdditiveDefaults() {
        QuotaStore oldQuota = (QuotaStore) Proxy.newProxyInstance(QuotaStore.class.getClassLoader(),
                new Class<?>[] {QuotaStore.class}, QuotaExpiryRecoveryTest::interfaceDefaultsOnly);
        ExecutionStore oldExecution = (ExecutionStore) Proxy.newProxyInstance(ExecutionStore.class.getClassLoader(),
                new Class<?>[] {ExecutionStore.class}, QuotaExpiryRecoveryTest::interfaceDefaultsOnly);

        assertThat(oldQuota.supportsTemporaryExpiry()).isFalse();
        assertThat(oldQuota.expiredTemporaryReservations(PERIOD, 10)).isEmpty();
        assertThat(oldQuota.releaseExpiredTemporary("old", PERIOD)).isFalse();
        assertThat(oldQuota.unsettledBoundLeases(10)).as("旧适配器不做终态补结").isEmpty();
        assertThatThrownBy(() -> oldQuota.bindIfPresent("old", "run-old"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(oldExecution.supportsQuotaBinding()).isFalse();
        assertThatThrownBy(() -> oldExecution.runByQuotaReservation("old"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> oldExecution.markQuotaBound(new RunId("1")))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> oldExecution.clearQuotaBinding(new RunId("1")))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> oldExecution.runsPendingQuotaBinding(10))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> oldExecution.closeUnboundQuotaRun(new RunId("1"), PERIOD))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    /**
     * 只走接口默认实现的调用处理器：默认方法按接口上的默认实现执行，没有默认实现的抽象方法一律拒绝，
     * 用来观察一个没有覆盖任何新增方法的旧适配器从接口默认值里拿到什么。
     *
     * @param proxy  代理对象
     * @param method 被调用的方法
     * @param args   实参
     * @return 默认实现的返回值
     * @throws Throwable 默认实现抛出的异常
     */
    private static Object interfaceDefaultsOnly(Object proxy, Method method, Object[] args) throws Throwable {
        if (method.getDeclaringClass() == Object.class) {
            return null;
        }
        if (!method.isDefault()) {
            throw new UnsupportedOperationException(method.getName());
        }
        return InvocationHandler.invokeDefault(proxy, method, args);
    }

    /**
     * 断言一次拒绝的原因是配额不可用，且说明里点出凭据已失效，而不是存储故障。
     *
     * @param rejected 受理拒绝
     */
    private static void assertExpired(AdmissionRejectedException rejected) {
        assertThat(rejected.reason()).isEqualTo(AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE);
        assertThat(rejected.getMessage()).contains("已失效").doesNotContain("不可用，按失败关闭");
    }

    /**
     * 让一次受理复用当初那张临时凭据，模拟预占早已完成、受理迟迟才到的路径。
     *
     * @param reservationId 当初的临时凭据
     * @param request       内核这次提出的预占请求
     * @param target        配额存储，用来给出当前用量
     * @return 允许的预占结论
     */
    private static QuotaStore.Decision reuseReservation(String reservationId, QuotaStore.Request request,
            QuotaStore target) {
        return QuotaStore.Decision.granted(new QuotaStore.Reservation(reservationId, request.scopeRef(),
                request.callerRef(), request.periodStart(), request.estimatedTokens()),
                target.usage(request.scopeRef(), request.periodStart()).orElse(null));
    }

    /**
     * 包一层配额存储，记录每次过期扫描传入的批大小，用来证明扫描有界且按间隔门控。
     *
     * @param delegate 被包住的配额存储
     * @param scans    记录每次扫描传入的批大小
     * @return 包装后的配额存储
     */
    private static QuotaStore countingScans(QuotaStore delegate, List<Integer> scans) {
        return wrap(QuotaStore.class, delegate, (method, args) -> {
            if ("expiredTemporaryReservations".equals(method.getName())) {
                scans.add((Integer) args[1]);
            }
            return UNHANDLED;
        });
    }

    /**
     * 二期的配额存储：只实现当时的六个方法，不覆盖 1.0 新增的任何方法，代表没有升级的旧适配器。
     */
    private static final class LegacyQuotaStore implements QuotaStore {

        /** 被委托的内存存储。 */
        private final QuotaStore delegate;

        private LegacyQuotaStore(QuotaStore delegate) {
            this.delegate = delegate;
        }

        /**
         * 委托预占。接口说明见配额存储。
         *
         * @param request 预占请求
         * @return 预占结论
         */
        @Override
        public Decision reserve(Request request) {
            return delegate.reserve(request);
        }

        /**
         * 委托绑定。接口说明见配额存储。
         *
         * @param reservationId 临时预占凭据
         * @param runId         运行标识
         */
        @Override
        public void bind(String reservationId, String runId) {
            delegate.bind(reservationId, runId);
        }

        /**
         * 委托结算。接口说明见配额存储。
         *
         * @param reservationId 预占凭据
         * @param scopeRef      作用域引用
         * @param periodStart   周期起点
         * @param actualTokens  实际 token 数
         * @return 结算后的用量
         */
        @Override
        public Optional<QuotaUsage> settle(String reservationId, String scopeRef, Instant periodStart,
                long actualTokens) {
            return delegate.settle(reservationId, scopeRef, periodStart, actualTokens);
        }

        /**
         * 委托释放。接口说明见配额存储。
         *
         * @param reservationId 预占凭据
         * @param scopeRef      作用域引用
         * @param periodStart   周期起点
         */
        @Override
        public void release(String reservationId, String scopeRef, Instant periodStart) {
            delegate.release(reservationId, scopeRef, periodStart);
        }

        /**
         * 委托读用量。接口说明见配额存储。
         *
         * @param scopeRef    作用域引用
         * @param periodStart 周期起点
         * @return 用量
         */
        @Override
        public Optional<QuotaUsage> usage(String scopeRef, Instant periodStart) {
            return delegate.usage(scopeRef, periodStart);
        }

        /**
         * 委托清理。接口说明见配额存储。
         *
         * @param cutoff 截止时刻
         * @return 删除行数
         */
        @Override
        public int deleteUsageBefore(Instant cutoff) {
            return delegate.deleteUsageBefore(cutoff);
        }
    }

    /**
     * 带作用域向会话受理一条消息，走内核的受理入口。
     *
     * @param kernel  内核
     * @param session 会话
     * @param input   输入
     * @param requestId 请求标识，可空
     * @return 运行句柄
     */
    private static RunHandle send(Kernel kernel, AgentSession session, String input, String requestId) {
        return kernel.admit(kernel.session(session.sessionId()), input, requestId, BusyPolicy.FOLLOW_UP, SCOPE);
    }

    /**
     * 默认测试策略：并发 1、估算 100、运行与 token 上限宽松，T 与 S 用测试值。
     *
     * @return 配额策略
     */
    private static QuotaPolicy defaultPolicy() {
        return new QuotaPolicy(true, Duration.ofDays(1), 10, 1000L, 1, ESTIMATE, Duration.ofDays(90), false,
                TTL, SCAN);
    }

    /**
     * 构造一个启用配额的内核。
     *
     * @param policy   配额策略
     * @param quotaStore 配额存储
     * @param execStore  执行存储
     * @return 内核
     */
    private Kernel kernel(QuotaPolicy policy, QuotaStore quotaStore, ExecutionStore execStore) {
        return kernel(policy, quotaStore, execStore, null);
    }

    /**
     * 构造一个启用配额的内核，可选登记假工具。
     *
     * @param policy     配额策略
     * @param quotaStore 配额存储
     * @param execStore  执行存储
     * @param tools      假工具，为空时不登记
     * @return 内核
     */
    private Kernel kernel(QuotaPolicy policy, QuotaStore quotaStore, ExecutionStore execStore, FakeTools tools) {
        AgentDefinition.Builder definitionBuilder = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(12, 40, 40_000L, Duration.ofMinutes(5)));
        if (tools != null) {
            definitionBuilder.tools("write", "echo");
        }
        AgentDefinition definition = definitionBuilder.build();
        Kernel.Builder builder = Kernel.builder()
                .executionStore(execStore)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .model(CHANNEL, model)
                .agent(definition)
                .quota(policy, quotaStore);
        if (tools != null) {
            builder.jsonCodec(new SimpleJsonCodec()).tools(tools);
        }
        return builder.build();
    }

    /**
     * 直接写入一条带有效期的临时预占，模拟预占提交后进程在写运行之前退出。
     *
     * @param target     配额存储
     * @param id         临时预占凭据
     * @param scopeRef   作用域
     * @param callerRef  调用者
     * @param period     周期起点
     * @param tokens     估算 token
     * @param maxRuns    运行上限
     * @param maxTokens  token 上限
     * @param concurrency 并发上限
     * @param expiresAt  到期时刻
     */
    private static void reserveOrphan(QuotaStore target, String id, String scopeRef, String callerRef,
            Instant period, long tokens, int maxRuns, long maxTokens, int concurrency, Instant expiresAt) {
        QuotaStore.Decision decision = target.reserve(new QuotaStore.Request(id, scopeRef, callerRef, period,
                tokens, maxRuns, maxTokens, concurrency, expiresAt));
        assertThat(decision.granted()).isTrue();
    }

    /**
     * 用动态代理包住一个存储，按需拦截个别方法。
     *
     * @param type        端口类型
     * @param delegate    被包住的实现
     * @param interceptor 拦截器，返回 UNHANDLED 表示原样转给被包住的实现
     * @param <T>         端口类型
     * @return 包装后的存储
     */
    @SuppressWarnings("unchecked")
    private static <T> T wrap(Class<T> type, T delegate, Interceptor interceptor) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (proxy, method, args) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (method.getName()) {
                            case "equals" -> proxy == args[0];
                            case "hashCode" -> System.identityHashCode(proxy);
                            case "toString" -> "Wrapped(" + delegate + ")";
                            default -> null;
                        };
                    }
                    Object result = interceptor.intercept(method, args);
                    if (result != UNHANDLED) {
                        return result;
                    }
                    return delegate(delegate, method, args);
                });
    }

    /**
     * 把调用原样转给被包住的存储，并还原被反射包装的异常。
     *
     * @param target 被包住的存储
     * @param method 方法
     * @param args   参数
     * @return 方法返回值
     * @throws Throwable 原始异常
     */
    private static Object delegate(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException exception) {
            throw exception.getCause();
        }
    }

    /**
     * 方法拦截器。
     */
    @FunctionalInterface
    private interface Interceptor {

        /**
         * 拦截一次方法调用。
         *
         * @param method 方法
         * @param args   参数
         * @return 返回值，或 UNHANDLED 表示继续委托
         * @throws Throwable 注入的异常
         */
        Object intercept(Method method, Object[] args) throws Throwable;
    }

    /**
     * 模拟进程在受理写库返回之后、绑定之前退出；用 Error 穿过内核的 RuntimeException 补偿分支。
     */
    private static final class SimulatedCrash extends Error {

        private static final long serialVersionUID = 1L;
    }
}
