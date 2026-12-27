package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.InMemoryQuotaStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.QuotaBindingState;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 受理后补绑与调度保护的端到端契约：三个中断点恢复、重复受理、不绕过绑定、安全收口与并发竞态。
 *
 * 测试接缝说明：
 * 用虚拟时钟、手动执行器、脚本化假模型与假工具观测模型与工具边界；在存储端口两侧用代理注入中断、延迟与故障，
 * 断言只看配额用量、运行状态、模型请求与工具调用次数。
 *
 * @author liushuo
 * @date 2026/12/27
 */
@Timeout(30)
class QuotaBindingRecoveryTest {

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
    void shouldRecoverARunAdmittedBeforeTheBindingWasSent() {
        ExecutionStore crashing = crashAfterAdmit();
        Kernel kernel = kernel(defaultPolicy(), quota, crashing, null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, "req-1")).isInstanceOf(SimulatedCrash.class);

        RunRecord pending = singleRun(session);
        assertThat(pending.quotaBinding()).isEqualTo(QuotaBindingState.PENDING);
        assertThat(pending.quotaReservationId()).isNotNull();
        assertThat(store.runByQuotaReservation(pending.quotaReservationId())).contains(pending);
        assertThat(store.queuedRuns(10)).isEmpty();
        assertThat(store.nextQueuedRun(session.sessionId())).isEmpty();
        assertThat(store.acquire(session.sessionId(), pending.runId(), HolderToken.issue(), LEASE)).isFalse();
        assertThat(model.requests()).isEmpty();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(ESTIMATE);

        RunHandle duplicate = send(kernel, session, QUESTION, "req-1");
        assertThat(duplicate.runId()).isEqualTo(pending.runId());
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);
        assertThat(model.requests()).isEmpty();

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord done = store.run(pending.runId()).orElseThrow();
        assertThat(done.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(done.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(model.requests()).hasSize(1);
        assertThat(duplicate.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
        assertThat(kernel.recoverPendingQuotaBindings()).isZero();
    }

    @Test
    void shouldRecoverWhenTheBindingResponseWasLost() {
        AtomicBoolean dropped = new AtomicBoolean(true);
        QuotaStore dropping = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("bindIfPresent".equals(method.getName()) && dropped.compareAndSet(true, false)) {
                assertThat(delegate(quota, method, args)).isEqualTo(Boolean.TRUE);
                throw new SimulatedCrash();
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(defaultPolicy(), dropping, store, null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, null)).isInstanceOf(SimulatedCrash.class);

        RunRecord pending = singleRun(session);
        assertThat(pending.quotaBinding()).isEqualTo(QuotaBindingState.PENDING);
        assertThat(pending.requestId()).isNull();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);
        assertThat(quota.expiredTemporaryReservations(clock.now().plus(TTL.plus(SCAN)), 10))
                .as("绑定已经提交，凭据不再按临时预占过期").isEmpty();
        assertThat(store.queuedRuns(10)).isEmpty();
        assertThat(store.acquire(session.sessionId(), pending.runId(), HolderToken.issue(), LEASE)).isFalse();
        assertThat(model.requests()).isEmpty();

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord done = store.run(pending.runId()).orElseThrow();
        assertThat(done.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(done.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(model.requests()).hasSize(1);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
    }

    @Test
    void shouldScheduleABoundRunThatWasNotDispatched() {
        AtomicBoolean dropped = new AtomicBoolean(true);
        ExecutionStore marking = wrap(ExecutionStore.class, store, (method, args) -> {
            if ("markQuotaBound".equals(method.getName()) && dropped.compareAndSet(true, false)) {
                if (Boolean.TRUE.equals(delegate(store, method, args))) {
                    throw new SimulatedCrash();
                }
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(defaultPolicy(), quota, marking, null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, null)).isInstanceOf(SimulatedCrash.class);

        RunRecord bound = singleRun(session);
        assertThat(bound.status()).isEqualTo(RunStatus.QUEUED);
        assertThat(bound.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(store.queuedRuns(10)).hasSize(1);
        assertThat(model.requests()).isEmpty();

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord done = store.run(bound.runId()).orElseThrow();
        assertThat(done.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(8L);
    }

    @Test
    void shouldReturnTheOriginalRunForDuplicatesAndConflictWithoutGuessingAssociations() {
        Kernel kernel = kernel(policy(5), quota, crashAfterAdmit(), null);
        model.willReply(ANSWER, USAGE).willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, "req-1")).isInstanceOf(SimulatedCrash.class);
        RunRecord pending = singleRun(session);

        RunHandle duplicate = send(kernel, session, QUESTION, "req-1");
        assertThat(duplicate.runId()).isEqualTo(pending.runId());
        assertThatThrownBy(() -> send(kernel, session, "不同内容", "req-1"))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected -> assertThat(rejected.reason())
                        .isEqualTo(AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT));
        QuotaUsage afterDuplicate = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(afterDuplicate.runs()).isEqualTo(1);
        assertThat(afterDuplicate.tokens()).isEqualTo(ESTIMATE);

        RunHandle unrelated = send(kernel, session, QUESTION, null);
        assertThat(unrelated.runId()).isNotEqualTo(pending.runId());
        RunRecord fresh = store.run(unrelated.runId()).orElseThrow();
        assertThat(fresh.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(fresh.quotaReservationId()).isNotEqualTo(pending.quotaReservationId());
        assertThat(store.runByQuotaReservation(pending.quotaReservationId()).orElseThrow().runId())
                .isEqualTo(pending.runId());
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(2);

        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(pending.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(store.run(unrelated.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(2);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(2);
        assertThat(settled.tokens()).isEqualTo(16L);
    }

    @Test
    void shouldNotDispatchBeforeBindingFromAnyPath() {
        AtomicReference<RunRecord> pendingRef = new AtomicReference<>();
        ExecutionStore leaseReporting = wrap(ExecutionStore.class, crashAfterAdmit(), (method, args) -> {
            if ("expiredLeases".equals(method.getName())) {
                RunRecord pending = pendingRef.get();
                return pending == null ? List.of()
                        : List.of(new ExecutionStore.ExpiredLease(pending.sessionId(), pending.runId(), PERIOD));
            }
            return UNHANDLED;
        });
        AtomicBoolean bindFailing = new AtomicBoolean(true);
        QuotaStore guarded = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("bindIfPresent".equals(method.getName()) && bindFailing.get()) {
                throw new StorageException("模拟配额存储不可用");
            }
            return UNHANDLED;
        });
        FakeTools tools = new FakeTools();
        Kernel kernel = kernel(defaultPolicy(), guarded, leaseReporting, tools);
        model.willCallTools(List.of(new ToolCall("c1", "echo", "{\"text\":\"你好\"}")), USAGE);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, "req-guard")).isInstanceOf(SimulatedCrash.class);
        RunRecord pending = singleRun(session);
        pendingRef.set(pending);

        kernel.sweepQueuedRuns();
        executor.runAll();
        assertThat(store.run(pending.runId()).orElseThrow().quotaBinding()).isEqualTo(QuotaBindingState.PENDING);
        assertThat(model.requests()).as("巡检、接管与接力都不得提前派发").isEmpty();
        assertThat(tools.calls()).isZero();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);

        RunHandle duplicate = send(kernel, session, QUESTION, "req-guard");
        assertThat(duplicate.runId()).isEqualTo(pending.runId());
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);
        assertThat(model.requests()).isEmpty();
        assertThat(tools.calls()).isZero();

        clock.advance(TTL.plus(SCAN));
        assertThat(kernel.sweepExpiredQuotaReservations()).as("有运行的预占不按过期退还").isZero();
        kernel.sweepQueuedRuns();
        executor.runAll();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);
        assertThat(model.requests()).isEmpty();
        assertThat(tools.calls()).isZero();

        bindFailing.set(false);
        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord done = store.run(pending.runId()).orElseThrow();
        assertThat(done.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(done.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(model.requests()).hasSize(2);
        assertThat(tools.calls()).isEqualTo(1);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(16L);
    }

    @Test
    void shouldKeepPendingForReconciliationWhenTheQuotaStoreCannotBind() {
        AtomicBoolean failing = new AtomicBoolean(true);
        QuotaStore flaky = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("bindIfPresent".equals(method.getName()) && failing.get()) {
                throw new StorageException("模拟配额存储故障");
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(defaultPolicy(), flaky, crashAfterAdmit(), null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, "req-unknown")).isInstanceOf(SimulatedCrash.class);
        RunRecord pending = singleRun(session);

        kernel.sweepQueuedRuns();
        executor.runAll();
        assertThat(store.run(pending.runId()).orElseThrow().quotaBinding()).isEqualTo(QuotaBindingState.PENDING);
        QuotaUsage kept = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(kept.runs()).as("结果未知不冒险退还").isEqualTo(1);
        assertThat(kept.tokens()).isEqualTo(ESTIMATE);
        assertThat(model.requests()).isEmpty();

        failing.set(false);
        kernel.sweepQueuedRuns();
        executor.runAll();
        assertThat(store.run(pending.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(8L);
    }

    @Test
    void shouldKeepNormalSchedulingWorkingWhenThePendingScanFails() {
        ExecutionStore scanFailing = wrap(ExecutionStore.class, store, (method, args) -> {
            if ("runsPendingQuotaBinding".equals(method.getName())) {
                throw new StorageException("模拟扫描故障");
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(defaultPolicy(), quota, scanFailing, null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = send(kernel, session, QUESTION, null);
        assertThat(kernel.recoverPendingQuotaBindings()).isZero();
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(8L);
    }

    @Test
    void shouldReleaseTheReservationWhenTheSessionQueueIsFull() {
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(12, 40, 40_000L, Duration.ofMinutes(5)))
                .build();
        Kernel kernel = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .sessionQueueLimit(0)
                .model(CHANNEL, model)
                .agent(definition)
                .quota(policy(5), quota)
                .build();
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle first = send(kernel, session, QUESTION, "q-1");
        assertThatThrownBy(() -> send(kernel, session, QUESTION, "q-2"))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected -> assertThat(rejected.reason())
                        .isEqualTo(AdmissionRejectedException.Reason.QUEUE_FULL));
        assertThat(store.runsBySession(session.sessionId(), 10)).extracting(RunRecord::runId)
                .containsExactly(first.runId());
        QuotaUsage reserved = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(reserved.runs()).isEqualTo(1);
        assertThat(reserved.tokens()).isEqualTo(ESTIMATE);

        executor.runAll();
        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(8L);
    }

    @Test
    void shouldSafelyExitAnUnboundRunWhoseReservationIsGone() {
        FakeTools tools = new FakeTools();
        Kernel kernel = kernel(defaultPolicy(), quota, crashAfterAdmit(), tools);
        model.willCallTools(List.of(new ToolCall("c1", "echo", "{\"text\":\"你好\"}")), USAGE).willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, "req-gone")).isInstanceOf(SimulatedCrash.class);
        RunRecord pending = singleRun(session);
        assertThat(quota.releaseExpiredTemporary(pending.quotaReservationId(), clock.now().plus(TTL))).isTrue();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isZero();

        RunHandle duplicate = send(kernel, session, QUESTION, "req-gone");
        assertThat(duplicate.runId()).isEqualTo(pending.runId());
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).as("同键重发不重复预占").isZero();

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord exited = store.run(pending.runId()).orElseThrow();
        assertThat(exited.status()).isEqualTo(RunStatus.FAILED);
        assertThat(exited.finishCause()).isEqualTo(FinishCause.QUOTA_BINDING_FAILED);
        assertThat(exited.quotaBinding()).isEqualTo(QuotaBindingState.NONE);
        assertThat(exited.quotaReservationId()).isNull();
        assertThat(model.requests()).isEmpty();
        assertThat(tools.calls()).isZero();
        QuotaUsage afterExit = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(afterExit.runs()).isZero();
        assertThat(afterExit.tokens()).isZero();
        RunOutcome outcome = duplicate.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.QUOTA_BINDING_FAILED);

        assertThat(kernel.recoverPendingQuotaBindings()).isZero();
        kernel.sweepQueuedRuns();
        assertThat(store.run(pending.runId()).orElseThrow().status()).isEqualTo(RunStatus.FAILED);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isZero();

        RunHandle retry = send(kernel, session, QUESTION, "req-gone");
        assertThat(retry.runId()).as("同键仍指向原运行").isEqualTo(pending.runId());
        assertThat(store.runsBySession(session.sessionId(), 10)).hasSize(1);
        assertThatThrownBy(() -> send(kernel, session, "不同内容", "req-gone"))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected -> assertThat(rejected.reason())
                        .isEqualTo(AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT));
    }

    @Test
    void shouldRefundATerminalUnboundRunExactlyOnce() {
        Kernel kernel = kernel(defaultPolicy(), quota, crashAfterAdmit(), null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, null)).isInstanceOf(SimulatedCrash.class);
        RunRecord pending = singleRun(session);

        assertThat(kernel.cancel(pending.runId(), "用户取消")).isEqualTo(RunStatus.CANCELLED);
        RunRecord afterCancel = store.run(pending.runId()).orElseThrow();
        assertThat(afterCancel.quotaBinding()).isEqualTo(QuotaBindingState.PENDING);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord closed = store.run(pending.runId()).orElseThrow();
        assertThat(closed.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(closed.finishCause()).isEqualTo(FinishCause.CANCELLED);
        assertThat(closed.quotaBinding()).isEqualTo(QuotaBindingState.NONE);
        assertThat(closed.quotaReservationId()).isNull();
        QuotaUsage refunded = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(refunded.runs()).as("未真正开始的取消按释放语义退还").isZero();
        assertThat(refunded.tokens()).isZero();
        assertThat(model.requests()).isEmpty();

        assertThat(kernel.recoverPendingQuotaBindings()).isZero();
        clock.advance(TTL.plus(SCAN));
        kernel.sweepQueuedRuns();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isZero();

        model.willReply(ANSWER, USAGE);
        RunHandle next = send(kernel, kernel.open(SessionSpec.of(AGENT_KEY, CALLER)), QUESTION, null);
        executor.runAll();
        assertThat(next.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
    }

    @Test
    void shouldRefundOnceWhenCancelRacesRecovery() {
        AtomicReference<Kernel> kernelRef = new AtomicReference<>();
        AtomicReference<RunRecord> pendingRef = new AtomicReference<>();
        AtomicBoolean hooked = new AtomicBoolean(true);
        QuotaStore hooking = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("bindIfPresent".equals(method.getName()) && hooked.compareAndSet(true, false)) {
                Object result = delegate(quota, method, args);
                assertThat(kernelRef.get().cancel(pendingRef.get().runId(), "并发取消"))
                        .isEqualTo(RunStatus.CANCELLED);
                return result;
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(defaultPolicy(), hooking, crashAfterAdmit(), null);
        kernelRef.set(kernel);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, null)).isInstanceOf(SimulatedCrash.class);
        pendingRef.set(singleRun(session));

        kernel.sweepQueuedRuns();
        executor.runAll();

        RunRecord closed = store.run(pendingRef.get().runId()).orElseThrow();
        assertThat(closed.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(closed.quotaBinding()).isNotEqualTo(QuotaBindingState.PENDING);
        assertThat(model.requests()).isEmpty();
        QuotaUsage usage = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.tokens()).isZero();
        assertThat(usage.runs()).as("绑定已确认后被取消，按既有排队取消约定结算一次").isEqualTo(1);

        RunHandle next = send(kernel, kernel.open(SessionSpec.of(AGENT_KEY, CALLER)), QUESTION, null);
        executor.runAll();
        assertThat(next.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(2);
    }

    @Test
    void shouldRecoverOnceWhenTwoInstancesScanTheSamePendingRun() throws Exception {
        ManualExecutor firstExecutor = new ManualExecutor();
        ManualExecutor secondExecutor = new ManualExecutor();
        Kernel crashing = kernel(defaultPolicy(), quota, crashAfterAdmit(), null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = crashing.open(SessionSpec.of(AGENT_KEY, CALLER));
        assertThatThrownBy(() -> send(crashing, session, QUESTION, null)).isInstanceOf(SimulatedCrash.class);
        RunRecord pending = singleRun(session);

        Kernel first = kernel(defaultPolicy(), quota, store, firstExecutor, null);
        Kernel second = kernel(defaultPolicy(), quota, store, secondExecutor, null);
        ExecutorService pool = new ThreadPoolExecutor(2, 2, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread thread = new Thread(runnable, "holdfast-quota-recovery-race");
                    thread.setDaemon(true);
                    return thread;
                });
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<Integer> left = pool.submit(() -> {
                start.await();
                return first.recoverPendingQuotaBindings();
            });
            Future<Integer> right = pool.submit(() -> {
                start.await();
                return second.recoverPendingQuotaBindings();
            });
            start.countDown();
            int recovered = left.get(30L, TimeUnit.SECONDS) + right.get(30L, TimeUnit.SECONDS);
            assertThat(recovered).isGreaterThanOrEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
        first.sweepQueuedRuns();
        second.sweepQueuedRuns();
        firstExecutor.runAll();
        secondExecutor.runAll();

        RunRecord done = store.run(pending.runId()).orElseThrow();
        assertThat(done.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(done.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(model.requests()).hasSize(1);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
        assertThat(first.recoverPendingQuotaBindings()).isZero();
        assertThat(second.recoverPendingQuotaBindings()).isZero();
    }

    @Test
    void shouldRefundOnceAndRejectWhenTheOriginalAdmissionLosesItsBindingResponse() {
        AtomicBoolean dropped = new AtomicBoolean(true);
        QuotaStore dropping = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("bindIfPresent".equals(method.getName()) && dropped.compareAndSet(true, false)) {
                assertThat(delegate(quota, method, args)).isEqualTo(Boolean.TRUE);
                throw new StorageException("模拟绑定应答丢失");
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(defaultPolicy(), dropping, store, null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> send(kernel, session, QUESTION, "req-lost"))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected -> assertThat(rejected.reason())
                        .isEqualTo(AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE));

        assertThat(store.runsBySession(session.sessionId(), 10)).isEmpty();
        assertThat(store.queuedRuns(10)).isEmpty();
        assertThat(store.findRun(IdempotencyKey.of(CALLER, "req-lost"))).isEmpty();
        QuotaUsage refunded = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(refunded.runs()).as("应答丢失时按未执行路径退还一次").isZero();
        assertThat(refunded.tokens()).isZero();
        assertThat(model.requests()).isEmpty();

        RunHandle retry = send(kernel, session, QUESTION, "req-lost");
        executor.runAll();
        assertThat(retry.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
    }

    @Test
    void shouldAcceptOnceWhenRecoveryBoundTheRunBeforeTheLateOriginalFailed() {
        ManualExecutor originalExecutor = new ManualExecutor();
        ManualExecutor recoveryExecutor = new ManualExecutor();
        Kernel recovery = kernel(defaultPolicy(), quota, store, recoveryExecutor, null);
        AtomicBoolean dropped = new AtomicBoolean(true);
        QuotaStore dropping = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("bindIfPresent".equals(method.getName()) && dropped.compareAndSet(true, false)) {
                Object result = delegate(quota, method, args);
                recovery.sweepQueuedRuns();
                throw new StorageException("模拟绑定应答丢失");
            }
            return UNHANDLED;
        });
        Kernel original = kernel(defaultPolicy(), dropping, store, originalExecutor, null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = original.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = send(original, session, QUESTION, "req-late");
        RunRecord bound = store.run(handle.runId()).orElseThrow();
        assertThat(bound.quotaBinding()).as("另一个实例已经补绑并确认").isEqualTo(QuotaBindingState.BOUND);

        originalExecutor.runAll();
        recoveryExecutor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
    }

    @Test
    void shouldNotInterfereWithAnApprovalWriteWhenRecoveringAPendingRun() throws Exception {
        FakeTools tools = new FakeTools();
        ManualExecutor recoveryExecutor = new ManualExecutor();
        Kernel kernel = kernel(policy(5), quota, store, executor, tools);
        model.willCallTools(List.of(new ToolCall("c1", "write", "{\"text\":\"你好\"}")), USAGE)
                .willReply(ANSWER, USAGE).willReply(ANSWER, USAGE);

        AgentSession waitingSession = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle waiting = send(kernel, waitingSession, "执行写操作", "req-wait");
        executor.runAll();
        ApprovalRecord approval = store.approvals(waiting.runId()).stream()
                .filter(record -> ApprovalStatus.PENDING.code().equals(record.status()))
                .findFirst()
                .orElseThrow();
        assertThat(store.run(waiting.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);
        assertThat(tools.calls()).isZero();

        Kernel crashing = kernel(policy(5), quota, crashAfterAdmit(), recoveryExecutor, tools);
        AgentSession pendingSession = crashing.open(SessionSpec.of(AGENT_KEY, CALLER));
        assertThatThrownBy(() -> send(crashing, pendingSession, QUESTION, "req-pending"))
                .isInstanceOf(SimulatedCrash.class);
        RunRecord pending = singleRun(pendingSession);

        ExecutorService pool = new ThreadPoolExecutor(2, 2, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread thread = new Thread(runnable, "holdfast-quota-approval-race");
                    thread.setDaemon(true);
                    return thread;
                });
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<?> deciding = pool.submit(() -> {
                start.await();
                return kernel.approvals().decide(waiting.runId(), approval.callId(), CALLER,
                        ApprovalStatus.APPROVED, "同意");
            });
            Future<?> sweeping = pool.submit(() -> {
                start.await();
                kernel.sweepQueuedRuns();
                return null;
            });
            start.countDown();
            deciding.get(30L, TimeUnit.SECONDS);
            sweeping.get(30L, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
        kernel.sweepQueuedRuns();
        executor.runAll();
        recoveryExecutor.runAll();

        assertThat(store.run(waiting.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(store.run(pending.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).as("批准的业务写恰好一次").isEqualTo(1);
        assertThat(model.requests()).hasSize(3);
        assertThat(store.approvals(waiting.runId())).singleElement().satisfies(record ->
                assertThat(record.status()).isEqualTo(ApprovalStatus.APPROVED.code()));
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(2);
        assertThat(settled.tokens()).isEqualTo(24L);
    }

    private ExecutionStore crashAfterAdmit() {
        AtomicBoolean dropped = new AtomicBoolean(true);
        return wrap(ExecutionStore.class, store, (method, args) -> {
            if ("admitRun".equals(method.getName()) && dropped.compareAndSet(true, false)) {
                delegate(store, method, args);
                throw new SimulatedCrash();
            }
            return UNHANDLED;
        });
    }

    private RunRecord singleRun(AgentSession session) {
        List<RunRecord> runs = store.runsBySession(session.sessionId(), 10);
        assertThat(runs).hasSize(1);
        return runs.get(0);
    }

    private static RunHandle send(Kernel kernel, AgentSession session, String input, String requestId) {
        return kernel.admit(kernel.session(session.sessionId()), input, requestId, BusyPolicy.FOLLOW_UP, SCOPE);
    }

    private static QuotaPolicy defaultPolicy() {
        return policy(1);
    }

    private static QuotaPolicy policy(int concurrency) {
        return new QuotaPolicy(true, Duration.ofDays(1), 10, 1000L, concurrency, ESTIMATE, Duration.ofDays(90),
                false, TTL, SCAN);
    }

    private Kernel kernel(QuotaPolicy policy, QuotaStore quotaStore, ExecutionStore execStore, FakeTools tools) {
        return kernel(policy, quotaStore, execStore, executor, tools);
    }

    private Kernel kernel(QuotaPolicy policy, QuotaStore quotaStore, ExecutionStore execStore,
            ManualExecutor runExecutor, FakeTools tools) {
        AgentDefinition.Builder definitionBuilder = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(12, 40, 40_000L, Duration.ofMinutes(5)));
        if (tools != null) {
            definitionBuilder.tools("write", "echo");
        }
        Kernel.Builder builder = Kernel.builder()
                .executionStore(execStore)
                .clock(clock)
                .executor(runExecutor)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .model(CHANNEL, model)
                .agent(definitionBuilder.build())
                .quota(policy, quotaStore);
        if (tools != null) {
            builder.jsonCodec(new SimpleJsonCodec()).tools(tools);
        }
        return builder.build();
    }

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
     * 模拟进程在受理写库提交之后、绑定确认之前退出；用 Error 穿过内核的 RuntimeException 补偿分支。
     */
    private static final class SimulatedCrash extends Error {

        private static final long serialVersionUID = 1L;
    }
}
