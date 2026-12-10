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
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 配额在主接缝上的契约：受理写库后、调度前预占，运行结束结算，超限原因、故障姿态与回放不占。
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
                .quota(policy, quota)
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
    void shouldNotLeaveASchedulableRunWhenDiscardFails() {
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
        assertThat(store.findRun(IdempotencyKey.of(CALLER, "cancel-1")).orElseThrow().status())
                .isEqualTo(RunStatus.CANCELLED);
    }
}
