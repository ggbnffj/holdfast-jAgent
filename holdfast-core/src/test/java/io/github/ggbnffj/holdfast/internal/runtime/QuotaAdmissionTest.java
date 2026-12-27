package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.InMemoryQuotaStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.QuotaBindingState;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 配额在主接缝上的契约：受理写库前预占并绑定到运行，运行结束结算，超限原因、故障姿态与回放不占。
 *
 * 测试接缝说明：
 * 从门面驱动一次运行，使用虚拟时钟、手动执行器、脚本化假模型和内存配额存储，不用 sleep。
 *
 * @author liushuo
 * @date 2026/12/09
 */
class QuotaAdmissionTest {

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

    /** 模型用量。 */
    private static final Usage USAGE = new Usage(3, 5);

    /** 租约时长。 */
    private static final Duration LEASE = Duration.ofSeconds(30);

    /** 虚拟时钟的周期起点。 */
    private static final Instant PERIOD = Instant.parse("2026-01-01T00:00:00Z");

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

    /**
     * 构造一个启用配额的内核。
     *
     * @param policy 配额策略
     * @return 内核
     */
    private Kernel kernel(QuotaPolicy policy) {
        return kernel(policy, executor);
    }

    /**
     * 构造一个启用配额的内核，并指定真实的运行执行者。
     *
     * @param policy 配额策略
     * @param runExecutor 运行执行者
     * @return 内核
     */
    private Kernel kernel(QuotaPolicy policy, Executor runExecutor) {
        return kernel(policy, runExecutor, quota);
    }

    /**
     * 构造一个启用配额的内核，并指定配额存储，用来注入绑定失败的实现。
     *
     * @param policy      配额策略
     * @param runExecutor 运行执行者
     * @param quotaStore  配额存储
     * @return 内核
     */
    private Kernel kernel(QuotaPolicy policy, Executor runExecutor, QuotaStore quotaStore) {
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(12, 40, 40_000L, Duration.ofMinutes(5)))
                .build();
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(runExecutor)
                .scanInterval(Duration.ZERO)
                .model(CHANNEL, model)
                .agent(definition)
                .quota(policy, quotaStore)
                .build();
    }

    /**
     * 运行一次并按预算预占与结算。
     *
     * @param kernel 内核
     * @param input  输入
     * @return 运行结果
     */
    private RunOutcome runOnce(Kernel kernel, String input) {
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(input));
        executor.runAll();
        return handle.outcome().toCompletableFuture().join();
    }

    @Test
    void shouldReserveThenSettleWithActualTokens() {
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 5, 1000L, 5, 100L,
                QuotaPolicy.DEFAULT_RETENTION, false));

        RunOutcome outcome = runOnce(kernel, QUESTION);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        QuotaUsage usage = quota.usage(SCOPE, PERIOD).orElseGet(() -> quota.usage(CALLER, PERIOD).orElseThrow());
        assertThat(usage.runs()).isEqualTo(1);
        assertThat(usage.tokens()).isEqualTo(8L);
    }

    @Test
    void shouldRejectWhenRunsAreExhausted() {
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 1, 0L, 0, 0L,
                QuotaPolicy.DEFAULT_RETENTION, false));
        runOnce(kernel, QUESTION);

        assertThatThrownBy(() -> runOnce(kernel, QUESTION))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, exception ->
                        assertThat(exception.reason()).isEqualTo(
                                AdmissionRejectedException.Reason.BUDGET_EXHAUSTED));
        assertThat(store.queuedRuns(10)).isEmpty();
    }

    @Test
    void shouldRejectWhenConcurrencyIsExceeded() {
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 10, 0L, 1, 0L,
                QuotaPolicy.DEFAULT_RETENTION, false));
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.send(Message.of(QUESTION));

        assertThatThrownBy(() -> session.send(Message.of(QUESTION)))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, exception ->
                        assertThat(exception.reason()).isEqualTo(AdmissionRejectedException.Reason.RATE_LIMITED));

        executor.runAll();
    }

    @Test
    void shouldFailClosedWhenQuotaStoreIsUnavailable() {
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 5, 1000L, 5, 100L,
                QuotaPolicy.DEFAULT_RETENTION, false));
        quota.failing(true);

        assertThatThrownBy(() -> runOnce(kernel, QUESTION))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, exception ->
                        assertThat(exception.reason()).isEqualTo(
                                AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE));
    }

    @Test
    void shouldFailOpenWhenConfigured() {
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 5, 1000L, 5, 100L,
                QuotaPolicy.DEFAULT_RETENTION, true));
        quota.failing(true);

        RunOutcome outcome = runOnce(kernel, QUESTION);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
    }

    @Test
    void shouldNotCountReplayAgainstQuota() {
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 1, 0L, 0, 0L,
                QuotaPolicy.DEFAULT_RETENTION, false));
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        executor.runAll();
        handle.outcome().toCompletableFuture().join();

        ReplayReport report = kernel.replay(handle.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isTrue();
        QuotaUsage usage = quota.usage(CALLER, PERIOD).orElseThrow();
        assertThat(usage.runs()).isEqualTo(1);
    }

    @Test
    void shouldReevaluateQuotaWhenTheSameRequestIdIsRetriedAfterRejection() {
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 1, 0L, 0, 0L,
                QuotaPolicy.DEFAULT_RETENTION, false));
        runOnce(kernel, QUESTION);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> session.send(Message.of(QUESTION, "retry-1")))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, exception ->
                        assertThat(exception.reason()).isEqualTo(
                                AdmissionRejectedException.Reason.BUDGET_EXHAUSTED));
        assertThatThrownBy(() -> session.send(Message.of(QUESTION, "retry-1")))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, exception ->
                        assertThat(exception.reason()).isEqualTo(
                                AdmissionRejectedException.Reason.BUDGET_EXHAUSTED));

        assertThat(store.findRun(IdempotencyKey.of(CALLER, "retry-1"))).isEmpty();
        assertThat(store.queuedRuns(10)).isEmpty();
    }

    @Test
    void shouldAcceptTheRetryAfterTheLimitIsRaised() {
        Kernel limited = kernel(new QuotaPolicy(true, Duration.ofDays(1), 1, 0L, 0, 0L,
                QuotaPolicy.DEFAULT_RETENTION, false));
        runOnce(limited, QUESTION);
        AgentSession rejected = limited.open(SessionSpec.of(AGENT_KEY, CALLER));
        assertThatThrownBy(() -> rejected.send(Message.of(QUESTION, "raise-1")))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, exception ->
                        assertThat(exception.reason()).isEqualTo(
                                AdmissionRejectedException.Reason.BUDGET_EXHAUSTED));
        assertThat(store.findRun(IdempotencyKey.of(CALLER, "raise-1"))).isEmpty();

        Kernel raised = kernel(new QuotaPolicy(true, Duration.ofDays(1), 5, 0L, 0, 0L,
                QuotaPolicy.DEFAULT_RETENTION, false));
        model.willReply(ANSWER, USAGE);
        AgentSession session = raised.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION, "raise-1"));
        executor.runAll();

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(store.findRun(IdempotencyKey.of(CALLER, "raise-1"))).isPresent();
        assertThat(quota.usage(CALLER, PERIOD).orElseThrow().runs()).isEqualTo(2);
    }

    @Test
    void shouldReserveQuotaBeforeWritingTheRun() {
        String requestId = "early-1";
        OrderRecordingQuotaStore recording = new OrderRecordingQuotaStore(quota, store,
                IdempotencyKey.of(CALLER, requestId));
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 5, 1000L, 5, 100L,
                QuotaPolicy.DEFAULT_RETENTION, false), executor, recording);
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION, requestId));
        executor.runAll();
        handle.outcome().toCompletableFuture().join();

        assertThat(recording.reservedBeforeAdmission()).isTrue();
        assertThat(recording.boundRunId()).isEqualTo(handle.runId().value());
        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
    }

    @Test
    void shouldReleaseTheTemporaryReservationAndDiscardTheRunWhenBindingFails() {
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 5, 1000L, 5, 100L,
                QuotaPolicy.DEFAULT_RETENTION, false), executor, new BindFailingQuotaStore(quota));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> session.send(Message.of(QUESTION, "bind-1")))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, exception ->
                        assertThat(exception.reason()).isEqualTo(
                                AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE));

        assertThat(store.findRun(IdempotencyKey.of(CALLER, "bind-1"))).isEmpty();
        assertThat(store.queuedRuns(10)).isEmpty();
        assertThat(store.entries(session.sessionId(), 0L)).isEmpty();
        QuotaUsage usage = quota.usage(CALLER, PERIOD).orElseThrow();
        assertThat(usage.runs()).isZero();
        assertThat(usage.tokens()).isZero();
    }

    @Test
    void shouldFailOpenAndRunWithoutQuotaWhenTheStoreFailsWhileBinding() {
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 5, 1000L, 1, 100L,
                QuotaPolicy.DEFAULT_RETENTION, true), executor, new BindFailingQuotaStore(quota));
        model.willReply(ANSWER, USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = session.send(Message.of(QUESTION, "bind-open-1"));
        executor.runAll();

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);
        assertThat(store.run(handle.runId()).orElseThrow().quotaBinding()).isEqualTo(QuotaBindingState.NONE);
        QuotaUsage usage = quota.usage(CALLER, PERIOD).orElseThrow();
        assertThat(usage.runs()).isZero();
        assertThat(usage.tokens()).isZero();
    }

    @Test
    void shouldReleaseQuotaAndDiscardTheRunWhenSchedulingFails() {
        Executor failing = task -> {
            throw new IllegalStateException("调度器已停止");
        };
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 5, 1000L, 1, 0L,
                QuotaPolicy.DEFAULT_RETENTION, false), failing);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> session.send(Message.of(QUESTION, "schedule-1")))
                .isInstanceOf(IllegalStateException.class);

        QuotaUsage usage = quota.usage(CALLER, PERIOD).orElseThrow();
        assertThat(usage.runs()).isZero();
        assertThat(usage.tokens()).isZero();
        assertThat(store.queuedRuns(10)).isEmpty();
        assertThat(store.findRun(IdempotencyKey.of(CALLER, "schedule-1"))).isEmpty();
    }

    @Test
    void shouldNotWriteAnyRunWhenQuotaIsExceeded() {
        Kernel kernel = kernel(new QuotaPolicy(true, Duration.ofDays(1), 1, 0L, 0, 0L,
                QuotaPolicy.DEFAULT_RETENTION, false));
        runOnce(kernel, QUESTION);
        store.failDiscard(true);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        assertThatThrownBy(() -> session.send(Message.of(QUESTION, "cancel-1")))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, exception ->
                        assertThat(exception.reason()).isEqualTo(
                                AdmissionRejectedException.Reason.BUDGET_EXHAUSTED));

        assertThat(store.queuedRuns(10)).isEmpty();
        assertThat(store.findRun(IdempotencyKey.of(CALLER, "cancel-1"))).isEmpty();
        assertThat(store.entries(session.sessionId(), 0L)).isEmpty();
    }

    /**
     * 记录调用顺序的配额存储：在预占时探针执行存储，用来证明预占早于受理写库。
     */
    private static final class OrderRecordingQuotaStore implements QuotaStore {

        /** 被委托的配额存储。 */
        private final QuotaStore delegate;

        /** 执行存储，预占时用它探测运行是否已经写入。 */
        private final InMemoryExecutionStore store;

        /** 本次受理的幂等键。 */
        private final IdempotencyKey key;

        /** 预占时是否已经能看到运行行或排队条目。 */
        private boolean sawRunAtReserve;

        /** 被绑定到的运行标识。 */
        private String boundRunId;

        private OrderRecordingQuotaStore(QuotaStore delegate, InMemoryExecutionStore store, IdempotencyKey key) {
            this.delegate = delegate;
            this.store = store;
            this.key = key;
        }

        /**
         * 在预占前探测存储里是否已经有这次运行的痕迹，再委托预占。
         *
         * @param request 预占请求
         * @return 被委托的结论
         */
        @Override
        public Decision reserve(Request request) {
            sawRunAtReserve = store.findRun(key).isPresent() || !store.queuedRuns(10).isEmpty();
            return delegate.reserve(request);
        }

        /**
         * 记录绑定的运行标识并委托。接口说明见配额存储。
         *
         * @param reservationId 临时预占凭据
         * @param runId         运行标识
         */
        @Override
        public void bind(String reservationId, String runId) {
            boundRunId = runId;
            delegate.bind(reservationId, runId);
        }

        /**
         * 记录绑定的运行标识并委托，内核受理走的是这条可区分凭据失效的绑定。
         *
         * @param reservationId 临时预占凭据
         * @param runId         运行标识
         * @return 被委托的结论
         */
        @Override
        public boolean bindIfPresent(String reservationId, String runId) {
            boundRunId = runId;
            return delegate.bindIfPresent(reservationId, runId);
        }

        /**
         * 委托能力探测。接口说明见配额存储。
         *
         * @return 被委托存储是否具备临时预占过期回收能力
         */
        @Override
        public boolean supportsTemporaryExpiry() {
            return delegate.supportsTemporaryExpiry();
        }

        /**
         * 委托列出到期凭据。接口说明见配额存储。
         *
         * @param now   当前时刻
         * @param limit 最多取几条
         * @return 被委托的到期凭据
         */
        @Override
        public List<String> expiredTemporaryReservations(Instant now, int limit) {
            return delegate.expiredTemporaryReservations(now, limit);
        }

        /**
         * 委托条件释放。接口说明见配额存储。
         *
         * @param reservationId 临时预占凭据
         * @param now           当前时刻
         * @return 被委托的结论
         */
        @Override
        public boolean releaseExpiredTemporary(String reservationId, Instant now) {
            return delegate.releaseExpiredTemporary(reservationId, now);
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

        /**
         * 预占时是否已经能看到运行行或排队条目。
         *
         * @return 已经写入时为 true
         */
        private boolean reservedBeforeAdmission() {
            return !sawRunAtReserve;
        }

        /**
         * 被绑定到的运行标识。
         *
         * @return 运行标识
         */
        private String boundRunId() {
            return boundRunId;
        }
    }

    /**
     * 绑定总是失败的配额存储，用来验证失败关闭时释放临时预占并丢弃刚写入的运行。
     */
    private static final class BindFailingQuotaStore implements QuotaStore {

        /** 被委托的配额存储。 */
        private final QuotaStore delegate;

        private BindFailingQuotaStore(QuotaStore delegate) {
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
         * 模拟绑定失败。
         *
         * @param reservationId 临时预占凭据
         * @param runId         运行标识
         */
        @Override
        public void bind(String reservationId, String runId) {
            throw new StorageException("模拟的配额绑定故障");
        }

        /**
         * 委托能力探测：这个替身模拟的是存储故障而不是旧适配器，所以沿用被委托存储的能力。
         *
         * @return 被委托存储是否具备临时预占过期回收能力
         */
        @Override
        public boolean supportsTemporaryExpiry() {
            return delegate.supportsTemporaryExpiry();
        }

        /**
         * 委托列出到期凭据。接口说明见配额存储。
         *
         * @param now   当前时刻
         * @param limit 最多取几条
         * @return 被委托的到期凭据
         */
        @Override
        public List<String> expiredTemporaryReservations(Instant now, int limit) {
            return delegate.expiredTemporaryReservations(now, limit);
        }

        /**
         * 委托条件释放。接口说明见配额存储。
         *
         * @param reservationId 临时预占凭据
         * @param now           当前时刻
         * @return 被委托的结论
         */
        @Override
        public boolean releaseExpiredTemporary(String reservationId, Instant now) {
            return delegate.releaseExpiredTemporary(reservationId, now);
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
}
