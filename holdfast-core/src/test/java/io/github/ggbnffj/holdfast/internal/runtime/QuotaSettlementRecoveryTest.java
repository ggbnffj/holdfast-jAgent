package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.ControlledModel;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.InMemoryQuotaStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.QuotaBindingState;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionRecord;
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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 终态补结与跨周期对账的端到端契约：结算口径、两个中断点、双实例幂等、缺失用量保护、活跃运行与历史清理、
 * 原作用域原周期隔离、批处理排空与低基数诊断。
 *
 * 测试接缝说明：
 * 用虚拟时钟、手动执行器、脚本化假模型与假工具观测模型与工具边界；在存储端口两侧用代理注入中断、延迟与故障，
 * 断言只看配额用量、待结算凭据、运行状态、模型请求与工具调用次数，不依赖真实时间等待。
 *
 * @author liushuo
 * @date 2026/12/27
 */
@Timeout(30)
class QuotaSettlementRecoveryTest {

    /** 智能体键。 */
    private static final String AGENT_KEY = "assistant";

    /** 调用者。 */
    private static final String CALLER = "alice";

    /** 模型渠道。 */
    private static final String CHANNEL = "default";

    /** 作用域。 */
    private static final String SCOPE = "tenant-a";

    /** 输入。 */
    private static final String QUESTION = "你好";

    /** 回复。 */
    private static final String ANSWER = "你好！";

    /** 模型用量：输入 3、输出 5，合计 8。 */
    private static final Usage USAGE = new Usage(3, 5);

    /** 执行权租约时长。 */
    private static final Duration LEASE = Duration.ofSeconds(30);

    /** 测试周期起点，与虚拟时钟起点一致。 */
    private static final Instant PERIOD = Instant.parse("2026-01-01T00:00:00Z");

    /** 临时预占有效期。 */
    private static final Duration TTL = Duration.ofSeconds(10);

    /** 过期扫描间隔。 */
    private static final Duration SCAN = Duration.ofSeconds(3);

    /** 历史保留期。 */
    private static final Duration RETENTION = Duration.ofDays(90);

    /** 默认估算 token 数。 */
    private static final long ESTIMATE = 100L;

    /** 不限制。 */
    private static final int NO_LIMIT = 0;

    /** 一轮测试等待模型订阅的时限。 */
    private static final Duration WAIT = Duration.ofSeconds(10);

    /** 未处理的拦截结果。 */
    private static final Object UNHANDLED = new Object();

    /** 测试时钟。 */
    private final VirtualClock clock = new VirtualClock();

    /** 手动执行器。 */
    private final ManualExecutor executor = new ManualExecutor();

    /** 脚本化假模型。 */
    private final ScriptedFakeModel model = new ScriptedFakeModel();

    /** 内存执行存储。 */
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    /** 内存配额存储。 */
    private final InMemoryQuotaStore quota = new InMemoryQuotaStore();

    @Test
    void shouldSettleBelowEqualAndAboveTheEstimateWithActualUsage() {
        Kernel kernel = kernel(policy(5), quota, store, null);
        model.willReply(ANSWER, new Usage(3, 5)).willReply(ANSWER, new Usage(50, 50))
                .willReply(ANSWER, new Usage(100, 50));

        runOnce(kernel, "低于估值");
        QuotaUsage below = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(below.runs()).isEqualTo(1);
        assertThat(below.tokens()).isEqualTo(8L);

        runOnce(kernel, "等于估值");
        QuotaUsage equal = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(equal.runs()).isEqualTo(2);
        assertThat(equal.tokens()).isEqualTo(108L);

        runOnce(kernel, "高于估值");
        QuotaUsage above = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(above.runs()).isEqualTo(3);
        assertThat(above.tokens()).isEqualTo(258L);
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
    }

    @Test
    void shouldSettleAFailedRunWithItsActualUsage() {
        FakeTools tools = new FakeTools();
        Kernel kernel = kernel(policy(5), quota, store, tools);
        model.willCallTools(List.of(new ToolCall("c1", "echo", "{\"text\":\"你好\"}")), USAGE)
                .willFail(ModelErrorCategory.INVALID_REQUEST);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = send(kernel, session, QUESTION, null);
        executor.runAll();

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.CALL_FAILED);
        assertThat(outcome.usage()).isEqualTo(USAGE);
        QuotaUsage usage = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isEqualTo(1);
        assertThat(usage.tokens()).isEqualTo(8L);
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
    }

    @Test
    void shouldSettleACancelledRunThatHadAlreadyStarted() {
        FakeTools tools = new FakeTools();
        Kernel kernel = kernel(policy(5), quota, store, tools);
        model.willCallTools(List.of(new ToolCall("c1", "write", "{\"text\":\"你好\"}")), USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = send(kernel, session, "执行写操作", null);
        executor.runAll();
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);
        assertThat(tools.calls()).isZero();

        assertThat(kernel.cancel(handle.runId(), "用户取消")).isEqualTo(RunStatus.CANCELLED);

        RunRecord cancelled = store.run(handle.runId()).orElseThrow();
        assertThat(cancelled.finishCause()).isEqualTo(FinishCause.CANCELLED);
        assertThat(cancelled.usage()).isEqualTo(USAGE);
        QuotaUsage usage = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(usage.runs()).isEqualTo(1);
        assertThat(usage.tokens()).isEqualTo(8L);
        assertThat(tools.calls()).isZero();
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
    }

    @Test
    void shouldReleaseABoundPendingLeaseForATerminalRunThatNeverStarted() {
        QuotaStore.Decision decision = quota.reserve(new QuotaStore.Request("quota-pending-temp", SCOPE, CALLER,
                PERIOD, ESTIMATE, 10, 1000L, 5, PERIOD.plus(TTL)));
        assertThat(decision.granted()).isTrue();
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        RunRecord admitted = store.admitRun(session.sessionId(), new ExecutionStore.RunDraft(CALLER, null,
                new ConfigSnapshotHash("pending-hash"), QUESTION, clock.now(), SCOPE, null, 0L, "quota-pending-temp"),
                10).run();
        assertThat(quota.bindIfPresent("quota-pending-temp", admitted.runId().value())).isTrue();
        assertThat(store.requestCancel(admitted.runId(), clock.now())).isTrue();
        assertThat(store.cancelQueued(admitted.runId(), clock.now())).isTrue();
        assertThat(store.run(admitted.runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(store.run(admitted.runId()).orElseThrow().quotaBinding()).isEqualTo(QuotaBindingState.PENDING);
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isEqualTo(1);

        Kernel kernel = kernel(policy(5), quota, store, null);

        assertThat(kernel.reconcileTerminalQuotaSettlements()).isEqualTo(1);

        QuotaUsage refunded = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(refunded.runs()).as("从未执行的终态运行按释放语义退还").isZero();
        assertThat(refunded.tokens()).isZero();
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
        assertThat(kernel.reconcileTerminalQuotaSettlements()).isZero();

        kernel.sweepQueuedRuns();
        RunRecord closed = store.run(admitted.runId()).orElseThrow();
        assertThat(closed.quotaBinding()).isEqualTo(QuotaBindingState.NONE);
        assertThat(closed.quotaReservationId()).isNull();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().runs()).isZero();
    }

    @Test
    void shouldRecoverAfterACrashBetweenTerminalCommitAndSettlement() {
        AtomicBoolean dropped = new AtomicBoolean(true);
        QuotaStore crashing = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("settle".equals(method.getName()) && dropped.compareAndSet(true, false)) {
                throw new SimulatedCrash();
            }
            return UNHANDLED;
        });
        FakeTools tools = new FakeTools();
        Kernel crashingKernel = kernel(policy(5), crashing, store, tools);
        model.willCallTools(List.of(new ToolCall("c1", "echo", "{\"text\":\"你好\"}")), USAGE)
                .willReply(ANSWER, USAGE);
        AgentSession session = crashingKernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = send(crashingKernel, session, QUESTION, "crash-terminal");
        assertThatThrownBy(executor::runAll).isInstanceOf(SimulatedCrash.class);

        RunRecord terminal = store.run(handle.runId()).orElseThrow();
        assertThat(terminal.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(terminal.usage()).isEqualTo(new Usage(6, 10));
        QuotaUsage beforeRecovery = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(beforeRecovery.runs()).isEqualTo(1);
        assertThat(beforeRecovery.tokens()).as("终态已提交但结算未确认").isEqualTo(ESTIMATE);
        assertThat(quota.unsettledBoundLeases(10)).containsExactly(handle.runId().value());
        assertThat(model.requests()).hasSize(2);
        assertThat(tools.calls()).isEqualTo(1);

        Kernel recovery = kernel(policy(5), quota, store, tools);
        recovery.sweepQueuedRuns();

        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(16L);
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
        assertThat(model.requests()).as("补结不重跑模型").hasSize(2);
        assertThat(tools.calls()).as("补结不重跑工具").isEqualTo(1);
        assertThat(recovery.reconcileTerminalQuotaSettlements()).isZero();
        recovery.sweepQueuedRuns();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(16L);
    }

    @Test
    void shouldNotDoubleSettleWhenTheSettlementResponseWasLost() {
        AtomicBoolean dropped = new AtomicBoolean(true);
        QuotaStore dropping = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("settle".equals(method.getName()) && dropped.compareAndSet(true, false)) {
                delegate(quota, method, args);
                throw new StorageException("模拟结算应答丢失");
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(policy(5), dropping, store, null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = send(kernel, session, QUESTION, "lost-response");
        executor.runAll();

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
        assertThat(quota.unsettledBoundLeases(10)).as("结算已经落库").isEmpty();

        Kernel recovery = kernel(policy(5), quota, store, null);
        recovery.sweepQueuedRuns();
        assertThat(recovery.reconcileTerminalQuotaSettlements()).isZero();
        QuotaUsage afterRecovery = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(afterRecovery.runs()).isEqualTo(1);
        assertThat(afterRecovery.tokens()).isEqualTo(8L);
        assertThat(model.requests()).hasSize(1);
    }

    @Test
    void shouldRecoverOnceWhenTwoInstancesRetryTheSameTerminalRun() throws Exception {
        AtomicBoolean dropped = new AtomicBoolean(true);
        QuotaStore crashing = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("settle".equals(method.getName()) && dropped.compareAndSet(true, false)) {
                throw new SimulatedCrash();
            }
            return UNHANDLED;
        });
        Kernel crashingKernel = kernel(policy(5), crashing, store, null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = crashingKernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = send(crashingKernel, session, QUESTION, null);
        assertThatThrownBy(executor::runAll).isInstanceOf(SimulatedCrash.class);
        assertThat(quota.unsettledBoundLeases(10)).containsExactly(handle.runId().value());

        Kernel first = kernel(policy(5), quota, store, null);
        Kernel second = kernel(policy(5), quota, store, null);
        ExecutorService pool = new ThreadPoolExecutor(2, 2, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread thread = new Thread(runnable, "holdfast-quota-settlement-race");
                    thread.setDaemon(true);
                    return thread;
                });
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<Integer> left = pool.submit(() -> {
                start.await();
                return first.reconcileTerminalQuotaSettlements();
            });
            Future<Integer> right = pool.submit(() -> {
                start.await();
                return second.reconcileTerminalQuotaSettlements();
            });
            start.countDown();
            int reconciled = left.get(30L, TimeUnit.SECONDS) + right.get(30L, TimeUnit.SECONDS);
            assertThat(reconciled).isGreaterThanOrEqualTo(1);
        } finally {
            pool.shutdownNow();
        }

        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
        assertThat(first.reconcileTerminalQuotaSettlements()).isZero();
        assertThat(second.reconcileTerminalQuotaSettlements()).isZero();
        assertThat(model.requests()).hasSize(1);
    }

    @Test
    void shouldKeepMissingUsageAndMissingRunsForReconciliationWithoutRecordingZero() {
        Kernel kernel = kernel(policy(5), quota, store, null);
        model.willReply(ANSWER, Usage.NONE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = send(kernel, session, QUESTION, null);
        executor.runAll();

        RunRecord completed = store.run(handle.runId()).orElseThrow();
        assertThat(completed.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(completed.turnCount()).as("已经执行过回合").isPositive();
        assertThat(completed.usage()).isEqualTo(Usage.NONE);
        QuotaUsage kept = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(kept.runs()).isEqualTo(1);
        assertThat(kept.tokens()).as("用量缺失不擅自记零").isEqualTo(ESTIMATE);
        assertThat(quota.unsettledBoundLeases(10)).containsExactly(handle.runId().value());

        assertThat(kernel.reconcileTerminalQuotaSettlements()).isZero();
        kernel.sweepQueuedRuns();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(ESTIMATE);
        assertThat(quota.unsettledBoundLeases(10)).containsExactly(handle.runId().value());

        QuotaStore.Decision orphan = quota.reserve(new QuotaStore.Request("quota-missing-temp", SCOPE, CALLER,
                PERIOD, 20L, 10, 1000L, 5, PERIOD.plus(TTL)));
        assertThat(orphan.granted()).isTrue();
        assertThat(quota.bindIfPresent("quota-missing-temp", "999")).isTrue();
        int before = quota.unsettledBoundLeases(10).size();

        assertThat(kernel.reconcileTerminalQuotaSettlements()).isZero();
        assertThat(quota.unsettledBoundLeases(10)).hasSize(before).contains("999");
        QuotaUsage afterContradiction = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(afterContradiction.runs()).isEqualTo(2);
        assertThat(afterContradiction.tokens()).isEqualTo(ESTIMATE + 20L);

        clock.advance(RETENTION.plus(Duration.ofDays(1)));
        kernel.sweepQueuedRuns();
        QuotaUsage protectedUsage = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(protectedUsage.runs()).as("历史清理不删除仍待核对的用量").isEqualTo(2);
        assertThat(protectedUsage.tokens()).isEqualTo(ESTIMATE + 20L);
        assertThat(quota.unsettledBoundLeases(10))
                .containsExactlyInAnyOrder(handle.runId().value(), "999");
    }

    @Test
    void shouldKeepTheLeaseWhenTheRunLookupFails() {
        QuotaStore.Decision decision = quota.reserve(new QuotaStore.Request("quota-lookup-temp", SCOPE, CALLER,
                PERIOD, ESTIMATE, 10, 1000L, 5, PERIOD.plus(TTL)));
        assertThat(decision.granted()).isTrue();
        assertThat(quota.bindIfPresent("quota-lookup-temp", "888")).isTrue();
        AtomicBoolean failing = new AtomicBoolean(true);
        ExecutionStore flaky = wrap(ExecutionStore.class, store, (method, args) -> {
            if ("run".equals(method.getName()) && failing.get()) {
                throw new StorageException("模拟运行读取失败");
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(policy(5), quota, flaky, null);

        assertThat(kernel.reconcileTerminalQuotaSettlements()).isZero();
        assertThat(quota.unsettledBoundLeases(10)).containsExactly("888");
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(ESTIMATE);

        failing.set(false);
        assertThat(kernel.reconcileTerminalQuotaSettlements()).isZero();
        assertThat(quota.unsettledBoundLeases(10)).containsExactly("888");
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(ESTIMATE);
    }

    @Test
    void shouldRetryWithinOneScanAfterTheStoreRecovers() {
        AtomicBoolean failing = new AtomicBoolean(true);
        QuotaStore flaky = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("settle".equals(method.getName()) && failing.get()) {
                throw new StorageException("模拟结算故障");
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(policy(5), flaky, store, null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = send(kernel, session, QUESTION, null);
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(quota.unsettledBoundLeases(10)).containsExactly(handle.runId().value());
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(ESTIMATE);

        AtomicBoolean scanFailing = new AtomicBoolean(true);
        QuotaStore scanFlaky = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("unsettledBoundLeases".equals(method.getName()) && scanFailing.get()) {
                throw new StorageException("模拟扫描故障");
            }
            if ("settle".equals(method.getName()) && failing.get()) {
                throw new StorageException("模拟结算故障");
            }
            return UNHANDLED;
        });
        Kernel recovering = kernel(policy(5), scanFlaky, store, null);
        recovering.sweepQueuedRuns();
        assertThat(quota.usage(SCOPE, PERIOD).orElseThrow().tokens()).isEqualTo(ESTIMATE);

        scanFailing.set(false);
        failing.set(false);
        recovering.sweepQueuedRuns();

        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).as("恢复后一个扫描周期内补结").isEqualTo(8L);
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
        assertThat(recovering.reconcileTerminalQuotaSettlements()).isZero();
    }

    @Test
    void shouldDrainABacklogOfTerminalSettlementsInBoundedBatches() {
        QuotaPolicy unbounded = new QuotaPolicy(true, Duration.ofDays(1), NO_LIMIT, 0L, NO_LIMIT, 1L, RETENTION,
                false, TTL, SCAN);
        List<Integer> limits = new ArrayList<>();
        QuotaStore counting = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("unsettledBoundLeases".equals(method.getName())) {
                limits.add((Integer) args[0]);
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(unbounded, counting, store, null);
        int total = 150;
        for (int index = 0; index < total; index++) {
            terminalUnsettledRun(SCOPE, CALLER, 1L, "backlog-" + index);
        }
        assertThat(quota.unsettledBoundLeases(1000)).hasSize(total);

        assertThat(kernel.reconcileTerminalQuotaSettlements()).isEqualTo(Kernel.QUOTA_SETTLE_BATCH);
        assertThat(quota.unsettledBoundLeases(1000)).hasSize(total - Kernel.QUOTA_SETTLE_BATCH);
        assertThat(kernel.reconcileTerminalQuotaSettlements()).isEqualTo(total - Kernel.QUOTA_SETTLE_BATCH);

        QuotaUsage drained = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(drained.runs()).isEqualTo(total);
        assertThat(drained.tokens()).isZero();
        assertThat(quota.unsettledBoundLeases(1000)).isEmpty();
        assertThat(limits).isNotEmpty().containsOnly(Kernel.QUOTA_SETTLE_BATCH);
    }

    @Test
    void shouldKeepHealthyTenantsMovingWhenAnotherItemFails() {
        QuotaStore.Decision orphan = quota.reserve(new QuotaStore.Request("quota-bad-temp", "tenant-bad", "zoe",
                PERIOD, 10L, 10, 1000L, 5, PERIOD.plus(TTL)));
        assertThat(orphan.granted()).isTrue();
        assertThat(quota.bindIfPresent("quota-bad-temp", "999")).isTrue();

        RunRecord failing = terminalUnsettledRun("tenant-b", "bob", 10L, "tenant-b-run");
        RunRecord healthyA = terminalUnsettledRun("tenant-a", "alice", 10L, "tenant-a-run");
        RunRecord healthyC = terminalUnsettledRun("tenant-c", "carol", 10L, "tenant-c-run");
        AtomicBoolean failingSettle = new AtomicBoolean(true);
        QuotaStore flaky = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("settle".equals(method.getName()) && failingSettle.get()
                    && failing.runId().value().equals(args[0])) {
                throw new StorageException("模拟单个租户结算失败");
            }
            return UNHANDLED;
        });
        Kernel kernel = kernel(policy(5), flaky, store, null);

        assertThat(kernel.reconcileTerminalQuotaSettlements()).isEqualTo(2);
        assertThat(quota.usage("tenant-a", PERIOD).orElseThrow().tokens()).isZero();
        assertThat(quota.usage("tenant-c", PERIOD).orElseThrow().tokens()).isZero();
        assertThat(quota.usage("tenant-b", PERIOD).orElseThrow().tokens()).as("异常项保留待核对").isEqualTo(10L);
        assertThat(quota.unsettledBoundLeases(10))
                .containsExactlyInAnyOrder("999", failing.runId().value());

        failingSettle.set(false);
        assertThat(kernel.reconcileTerminalQuotaSettlements()).isEqualTo(1);
        assertThat(quota.usage("tenant-b", PERIOD).orElseThrow().tokens()).isZero();
        assertThat(quota.usage("tenant-a", PERIOD).orElseThrow().runs()).isEqualTo(1);
        assertThat(quota.usage("tenant-c", PERIOD).orElseThrow().runs()).isEqualTo(1);
        assertThat(quota.unsettledBoundLeases(10)).containsExactly("999");
        assertThat(healthyA.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(healthyC.status()).isEqualTo(RunStatus.CANCELLED);
    }

    @Test
    void shouldNotReclaimAQueuedRunAcrossTtlAndHistoryCleanup() {
        Kernel kernel = kernel(policy(5), quota, store, null);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = send(kernel, session, QUESTION, null);
        assertThat(store.run(handle.runId()).orElseThrow().quotaBinding()).isEqualTo(QuotaBindingState.BOUND);

        clock.advance(RETENTION.plus(Duration.ofDays(1)));
        kernel.sweepQueuedRuns();

        QuotaUsage kept = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(kept.runs()).isEqualTo(1);
        assertThat(kept.tokens()).isEqualTo(ESTIMATE);
        assertThat(quota.unsettledBoundLeases(10)).containsExactly(handle.runId().value());
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.QUEUED);
        assertThat(model.requests()).isEmpty();

        executor.runAll();
        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
    }

    @Test
    void shouldNotReclaimAWaitingRunAcrossTtlAndHistoryCleanup() {
        FakeTools tools = new FakeTools();
        Kernel kernel = kernel(policy(5), quota, store, tools, Duration.ofDays(365));
        model.willCallTools(List.of(new ToolCall("c1", "write", "{\"text\":\"你好\"}")), USAGE)
                .willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = send(kernel, session, "执行写操作", null);
        executor.runAll();

        RunRecord waiting = store.run(handle.runId()).orElseThrow();
        assertThat(waiting.status()).isEqualTo(RunStatus.WAITING);
        assertThat(waiting.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(tools.calls()).isZero();
        ApprovalRecord approval = store.approvals(handle.runId()).stream()
                .filter(record -> ApprovalStatus.PENDING.code().equals(record.status()))
                .findFirst().orElseThrow();

        clock.advance(RETENTION.plus(Duration.ofDays(1)));
        kernel.sweepQueuedRuns();

        QuotaUsage kept = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(kept.runs()).isEqualTo(1);
        assertThat(kept.tokens()).isEqualTo(ESTIMATE);
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);
        assertThat(tools.calls()).isZero();
        assertThat(model.requests()).hasSize(1);

        kernel.approvals().decide(handle.runId(), approval.callId(), CALLER, ApprovalStatus.APPROVED, "同意");
        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.calls()).as("批准的业务写恰好一次").isEqualTo(1);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(16L);
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
    }

    @Test
    void shouldNotReclaimARunningRunAcrossTtlAndHistoryCleanup() throws Exception {
        ControlledModel controlled = new ControlledModel();
        Kernel kernel = kernel(policy(5), quota, store, null, RETENTION, controlled);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = send(kernel, session, QUESTION, null);
        CompletableFuture<Void> running = CompletableFuture.runAsync(executor::runAll);

        assertThat(controlled.awaitSubscribed(WAIT)).isTrue();
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.RUNNING);

        clock.advance(RETENTION.plus(Duration.ofDays(1)));
        kernel.sweepQueuedRuns();

        QuotaUsage kept = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(kept.runs()).isEqualTo(1);
        assertThat(kept.tokens()).isEqualTo(ESTIMATE);
        assertThat(quota.unsettledBoundLeases(10)).containsExactly(handle.runId().value());
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.RUNNING);

        controlled.complete(USAGE);
        running.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        QuotaUsage settled = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
    }

    @Test
    void shouldReconcileOnlyTheOriginalScopeAndPeriodWithoutReplayingModelOrTools() {
        AtomicBoolean dropped = new AtomicBoolean(true);
        QuotaStore crashing = wrap(QuotaStore.class, quota, (method, args) -> {
            if ("settle".equals(method.getName()) && dropped.compareAndSet(true, false)) {
                throw new SimulatedCrash();
            }
            return UNHANDLED;
        });
        FakeTools tools = new FakeTools();
        Kernel crashingKernel = kernel(policy(5), crashing, store, tools);
        model.willCallTools(List.of(new ToolCall("c1", "echo", "{\"text\":\"你好\"}")), USAGE)
                .willReply(ANSWER, USAGE).willReply(ANSWER, USAGE).willReply(ANSWER, USAGE);
        AgentSession first = crashingKernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle original = send(crashingKernel, first, QUESTION, "cross-period");
        assertThatThrownBy(executor::runAll).isInstanceOf(SimulatedCrash.class);
        assertThat(store.run(original.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(quota.unsettledBoundLeases(10)).containsExactly(original.runId().value());

        Kernel recovery = kernel(policy(5), quota, store, tools);
        AgentSession other = recovery.open(SessionSpec.of(AGENT_KEY, "bob"));
        RunHandle otherTenant = send(recovery, other, QUESTION, null, "tenant-b");
        executor.runAll();
        assertThat(otherTenant.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);

        Instant day2 = PERIOD.plusSeconds(86_400L);
        clock.advance(Duration.ofDays(1));
        AgentSession nextPeriod = recovery.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle secondPeriod = send(recovery, nextPeriod, QUESTION, null);
        executor.runAll();
        assertThat(secondPeriod.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);

        recovery.sweepQueuedRuns();

        QuotaUsage originalScope = quota.usage(SCOPE, PERIOD).orElseThrow();
        assertThat(originalScope.runs()).isEqualTo(1);
        assertThat(originalScope.tokens()).isEqualTo(16L);
        QuotaUsage nextPeriodUsage = quota.usage(SCOPE, day2).orElseThrow();
        assertThat(nextPeriodUsage.runs()).isEqualTo(1);
        assertThat(nextPeriodUsage.tokens()).isEqualTo(8L);
        QuotaUsage otherScope = quota.usage("tenant-b", PERIOD).orElseThrow();
        assertThat(otherScope.runs()).isEqualTo(1);
        assertThat(otherScope.tokens()).isEqualTo(8L);
        assertThat(quota.usage("tenant-b", day2)).isEmpty();
        assertThat(model.requests()).hasSize(4);
        assertThat(tools.calls()).isEqualTo(1);
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
    }

    /**
     * 直接写入一条已绑定、已经终态但还没有结算的排队取消运行，供批处理与异常隔离用例准备数据。
     *
     * @param scopeRef  作用域
     * @param callerRef 调用者
     * @param estimate  估算 token
     * @param input     输入文本
     * @return 终态运行记录
     */
    private RunRecord terminalUnsettledRun(String scopeRef, String callerRef, long estimate, String input) {
        String reservationId = "quota-setup-" + UUID.randomUUID();
        QuotaStore.Decision decision = quota.reserve(new QuotaStore.Request(reservationId, scopeRef, callerRef,
                PERIOD, estimate, NO_LIMIT, 0L, NO_LIMIT, PERIOD.plus(TTL)));
        assertThat(decision.granted()).isTrue();
        SessionRecord session = store.createSession(AGENT_KEY, callerRef, clock.now());
        AdmissionResult admitted = store.admitRun(session.sessionId(), new ExecutionStore.RunDraft(callerRef, null,
                new ConfigSnapshotHash("setup-hash"), input, clock.now(), scopeRef, null, 0L, reservationId), 1000);
        RunRecord run = admitted.run();
        assertThat(quota.bindIfPresent(reservationId, run.runId().value())).isTrue();
        assertThat(store.markQuotaBound(run.runId())).isTrue();
        assertThat(store.requestCancel(run.runId(), clock.now())).isTrue();
        assertThat(store.cancelQueued(run.runId(), clock.now())).isTrue();
        RunRecord terminal = store.run(run.runId()).orElseThrow();
        assertThat(terminal.status()).isEqualTo(RunStatus.CANCELLED);
        return terminal;
    }

    /**
     * 跑一次完整运行并等待它结束。
     *
     * @param kernel 内核
     * @param input  输入
     * @return 运行结果
     */
    private RunOutcome runOnce(Kernel kernel, String input) {
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = send(kernel, session, input, null);
        executor.runAll();
        return handle.outcome().toCompletableFuture().join();
    }

    /**
     * 带作用域向会话受理一条消息。
     *
     * @param kernel    内核
     * @param session   会话
     * @param input     输入
     * @param requestId 请求标识，可空
     * @return 运行句柄
     */
    private static RunHandle send(Kernel kernel, AgentSession session, String input, String requestId) {
        return send(kernel, session, input, requestId, SCOPE);
    }

    /**
     * 带指定作用域向会话受理一条消息。
     *
     * @param kernel    内核
     * @param session   会话
     * @param input     输入
     * @param requestId 请求标识，可空
     * @param scopeRef  作用域
     * @return 运行句柄
     */
    private static RunHandle send(Kernel kernel, AgentSession session, String input, String requestId,
            String scopeRef) {
        return kernel.admit(kernel.session(session.sessionId()), input, requestId, BusyPolicy.FOLLOW_UP, scopeRef);
    }

    /**
     * 默认测试策略：并发 5、估算 100、运行上限 10、token 上限 1000，保留期 90 天。
     *
     * @param concurrency 并发上限
     * @return 配额策略
     */
    private static QuotaPolicy policy(int concurrency) {
        return new QuotaPolicy(true, Duration.ofDays(1), 10, 1000L, concurrency, ESTIMATE, RETENTION, false, TTL,
                SCAN);
    }

    /**
     * 构造启用配额的内核，使用脚本化假模型。
     *
     * @param quotaPolicy 配额策略
     * @param quotaStore  配额存储
     * @param execStore   执行存储
     * @param tools       假工具，可空
     * @return 内核
     */
    private Kernel kernel(QuotaPolicy quotaPolicy, QuotaStore quotaStore, ExecutionStore execStore, FakeTools tools) {
        return kernel(quotaPolicy, quotaStore, execStore, tools, Duration.ofMinutes(5));
    }

    /**
     * 构造启用配额的内核，可指定审批等待超时。
     *
     * @param quotaPolicy   配额策略
     * @param quotaStore    配额存储
     * @param execStore     执行存储
     * @param tools         假工具，可空
     * @param approvalWait  审批等待超时
     * @return 内核
     */
    private Kernel kernel(QuotaPolicy quotaPolicy, QuotaStore quotaStore, ExecutionStore execStore, FakeTools tools,
            Duration approvalWait) {
        return kernel(quotaPolicy, quotaStore, execStore, tools, approvalWait, model);
    }

    /**
     * 构造启用配额的内核，可指定审批等待超时与模型端口。
     *
     * @param quotaPolicy  配额策略
     * @param quotaStore   配额存储
     * @param execStore    执行存储
     * @param tools        假工具，可空
     * @param approvalWait 审批等待超时
     * @param modelPort    模型端口
     * @return 内核
     */
    private Kernel kernel(QuotaPolicy quotaPolicy, QuotaStore quotaStore, ExecutionStore execStore, FakeTools tools,
            Duration approvalWait, ModelPort modelPort) {
        AgentDefinition.Builder definitionBuilder = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(12, 40, 40_000L, Duration.ofDays(365)));
        if (tools != null) {
            definitionBuilder.tools("write", "echo");
        }
        Kernel.Builder builder = Kernel.builder()
                .executionStore(execStore)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .recoveryEnabled(false)
                .approvalTimeout(approvalWait)
                .model(CHANNEL, modelPort)
                .agent(definitionBuilder.build())
                .quota(quotaPolicy, quotaStore);
        if (tools != null) {
            builder.jsonCodec(new SimpleJsonCodec()).tools(tools);
        }
        return builder.build();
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
     * 模拟进程在终态提交之后、结算落库之前退出；用 Error 穿过内核的 RuntimeException 捕获分支。
     */
    private static final class SimulatedCrash extends Error {

        private static final long serialVersionUID = 1L;
    }
}
