package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.ControlledModel;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunInputRecord;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.testing.AbstractForwardingExecutionStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 续租的核心测试：与模型输出无关、失去执行权立即自停、调度器按周期巡检本实例持有的运行。
 *
 * 测试接缝说明：
 * 只跑内存适配器。模型用手动控制的假模型，让运行停在模型流里不产出任何增量；存储时钟是虚拟时钟，
 * 拨动它来模拟租约流逝，巡检要么显式调用一次，要么交给真实的调度线程观察。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class LeaseRenewalTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "你好";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration SCHEDULER_WAIT = Duration.ofSeconds(2);
    private static final Duration POLL = Duration.ofMillis(5);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;

    private final VirtualClock clock = new VirtualClock();
    private final ControlledModel model = new ControlledModel();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final RecordingTelemetry telemetry = new RecordingTelemetry();

    @Test
    void shouldKeepRenewingWhileTheModelStaysSilent() throws Exception {
        Kernel kernel = kernel(store, Duration.ZERO);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        assertThat(model.awaitSubscribed(WAIT)).as("运行已经停在模型流里").isTrue();

        clock.advance(Duration.ofSeconds(20L));
        assertThat(kernel.heartbeat().renewHeld()).as("没有输出也照常续租").isZero();
        assertThat(store.activeRun(session.sessionId())).isPresent();

        clock.advance(Duration.ofSeconds(20L));
        assertThat(kernel.heartbeat().renewHeld()).isZero();
        assertThat(store.activeRun(session.sessionId())).as("续租把到期时间从续租时刻重新起算").isPresent();

        clock.advance(Duration.ofSeconds(31L));
        assertThat(store.activeRun(session.sessionId())).as("停止续租后租约到期").isEmpty();
        assertThat(telemetry.leaseFailures()).isZero();

        kernel.shutdown();
    }

    @Test
    void shouldStopTheHolderWhenTheHeartbeatFindsANewOwner() throws Exception {
        Kernel kernel = kernel(store, Duration.ZERO);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        assertThat(model.awaitSubscribed(WAIT)).isTrue();
        int entriesBefore = session.entries(0L).size();

        clock.advance(LEASE.plusSeconds(1L));
        assertThat(store.acquire(session.sessionId(), handle.runId(), HolderToken.issue(), LEASE))
                .as("另一个实例在租约过期后接管").isTrue();

        assertThat(kernel.heartbeat().renewHeld()).as("续租发现令牌已经换人").isEqualTo(1);
        assertThat(telemetry.leaseFailures()).isEqualTo(1);

        assertThatThrownBy(() -> handle.outcome().toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("执行权");
        assertThat(session.entries(0L)).as("失去执行权之后不再写任何条目").hasSize(entriesBefore);

        kernel.shutdown();
    }

    @Test
    void shouldRenewHeldRunsOnTheHeartbeatScheduler() throws Exception {
        RenewCountingStore counting = new RenewCountingStore(store);
        Kernel kernel = kernel(counting, Duration.ofMillis(20L));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.send(Message.of(QUESTION));
        assertThat(model.awaitSubscribed(WAIT)).isTrue();

        long deadline = System.nanoTime() + SCHEDULER_WAIT.toNanos();
        while (counting.renews() == 0 && System.nanoTime() < deadline) {
            Thread.sleep(POLL.toMillis());
        }
        assertThat(counting.renews()).as("调度器在周期内发出了续租").isPositive();

        kernel.shutdown();
    }

    @Test
    void shouldNotReportLostWhenTheHoldWasReleasedBeforeRenewReturned() throws Exception {
        BlockingRenewStore blocking = new BlockingRenewStore(store);
        LeaseHeartbeat heartbeat = new LeaseHeartbeat(blocking, clock, LEASE, Duration.ZERO, telemetry);
        RunId runId = new RunId("1");
        AtomicInteger lost = new AtomicInteger();
        heartbeat.hold(runId, new SessionId("1"), HolderToken.issue(), lost::incrementAndGet);

        Thread thread = new Thread(heartbeat::renewHeld, "lease-renew-release-race");
        thread.start();
        assertThat(blocking.awaitEntered(WAIT)).as("续租已经进入存储调用").isTrue();
        heartbeat.release(runId);
        blocking.release();
        thread.join(WAIT.toMillis());

        assertThat(thread.isAlive()).as("续租线程已经结束").isFalse();
        assertThat(lost.get()).as("已经注销的持有关系续租失败不应触发失权回调").isZero();
        assertThat(telemetry.leaseFailures()).as("过期的续租结果不记失败").isZero();
    }

    private Kernel kernel(ExecutionStore executionStore, Duration renewInterval) {
        return Kernel.builder()
                .executionStore(executionStore)
                .clock(clock)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(renewInterval)
                .telemetry(telemetry)
                .model(CHANNEL, model)
                .agent(definition())
                .build();
    }

    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 记录续租失败的遥测替身。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        private final AtomicInteger leaseFailures = new AtomicInteger();

        /**
         * 记录续租失败。
         *
         * @param runId 运行标识
         * @param at    失败时刻
         */
        @Override
        public void leaseRenewalFailed(RunId runId, Instant at) {
            leaseFailures.incrementAndGet();
        }

        int leaseFailures() {
            return leaseFailures.get();
        }
    }

    /**
     * 只统计续租次数的存储包装，其余操作原样交给内存适配器。
     */
    private static class RenewCountingStore extends AbstractForwardingExecutionStore {

        private final AtomicInteger renews = new AtomicInteger();

        RenewCountingStore(ExecutionStore delegate) {
            super(delegate);
        }

        int renews() {
            return renews.get();
        }

        /**
         * 计数后交给内存适配器。接口说明见执行存储端口。
         */
        @Override
        public boolean renew(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
            renews.incrementAndGet();
            return delegate.renew(sessionId, runId, token, lease);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public SessionRecord createSession(String agentKey, String ownerRef, Instant createdAt) {
            return delegate.createSession(agentKey, ownerRef, createdAt);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public AdmissionResult admitRun(SessionId sessionId, RunDraft draft, int queueLimit) {
            return delegate.admitRun(sessionId, draft, queueLimit);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public List<RunRecord> queuedRuns(int limit) {
            return delegate.queuedRuns(limit);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public List<ExecutionStore.ExpiredLease> expiredLeases(int limit) {
            return delegate.expiredLeases(limit);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public boolean entriesCompatible(SessionId sessionId) {
            return delegate.entriesCompatible(sessionId);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public Optional<RunRecord> findRun(IdempotencyKey key) {
            return delegate.findRun(key);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public int queuedPosition(RunId runId) {
            return delegate.queuedPosition(runId);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public Optional<RunRecord> activeRun(SessionId sessionId) {
            return delegate.activeRun(sessionId);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public boolean appendRunInput(RunId runId, String text, Instant createdAt) {
            return delegate.appendRunInput(runId, text, createdAt);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public List<RunInputRecord> unconsumedRunInputs(RunId runId) {
            return delegate.unconsumedRunInputs(runId);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public boolean acquire(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
            return delegate.acquire(sessionId, runId, token, lease);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public boolean commit(SessionId sessionId, RunId runId, HolderToken token, Duration lease,
                List<Write> writes) {
            return delegate.commit(sessionId, runId, token, lease, writes);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public Optional<SessionRecord> session(SessionId sessionId) {
            return delegate.session(sessionId);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public Optional<RunRecord> run(RunId runId) {
            return delegate.run(runId);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public Optional<String> progress(RunId runId) {
            return delegate.progress(runId);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public Optional<RunRecord> nextQueuedRun(SessionId sessionId) {
            return delegate.nextQueuedRun(sessionId);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public boolean requestCancel(RunId runId, Instant at) {
            return delegate.requestCancel(runId, at);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public boolean cancelRequested(RunId runId) {
            return delegate.cancelRequested(runId);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public boolean cancelQueued(RunId runId, Instant finishedAt) {
            return delegate.cancelQueued(runId, finishedAt);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public List<Entry> entries(SessionId sessionId, long afterSeq) {
            return delegate.entries(sessionId, afterSeq);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public List<ToolLedgerRecord> toolCalls(RunId runId) {
            return delegate.toolCalls(runId);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public boolean saveConfigSnapshot(ConfigSnapshot snapshot) {
            return delegate.saveConfigSnapshot(snapshot);
        }

        /**
         * 接口说明见执行存储端口。
         */
        @Override
        public Optional<ConfigSnapshot> configSnapshot(ConfigSnapshotHash hash) {
            return delegate.configSnapshot(hash);
        }
    }

    /**
     * 让一次续租停在存储调用里，供测试在返回前注销持有关系，复现过期续租结果与释放并发的窗口。
     */
    private static final class BlockingRenewStore extends RenewCountingStore {

        private final CountDownLatch entered = new CountDownLatch(1);

        private final CountDownLatch release = new CountDownLatch(1);

        BlockingRenewStore(ExecutionStore delegate) {
            super(delegate);
        }

        /**
         * 等续租进入存储调用。
         *
         * @param wait 最长等待
         * @return 在等待时间内进入时为 true
         * @throws InterruptedException 等待被中断
         */
        boolean awaitEntered(Duration wait) throws InterruptedException {
            return entered.await(wait.toMillis(), TimeUnit.MILLISECONDS);
        }

        /**
         * 放行续租调用。
         */
        void release() {
            release.countDown();
        }

        /**
         * 先停在闸门再转发续租。接口说明见执行存储端口。
         */
        @Override
        public boolean renew(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
            entered.countDown();
            try {
                release.await(WAIT.toSeconds(), TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
            return delegate.renew(sessionId, runId, token, lease);
        }
    }
}
