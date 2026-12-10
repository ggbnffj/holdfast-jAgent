package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.governance.Holder;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.internal.state.Run;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ResumeCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.RunWaitRecord;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.SignalDelivery;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.EntrySequences;
import io.github.ggbnffj.holdfast.testing.EventCollector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_RESUMED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * 挂起、信号与唤醒的端到端测试：等待落库、提前信号、到期扫描、跨实例唤醒与取消。
 *
 * 测试接缝说明：
 * 用内存适配器与虚拟时钟。崩溃现场由测试直接写进存储：受理运行、取得执行权、写开场条目与一个回合，
 * 然后提交等待并释放执行权。唤醒方是内核实例，它的巡检线程按真实时间跑，时间用虚拟时钟拨动。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Timeout(30)
class SuspensionWakeTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "查一下";
    private static final String BEFORE = "挂起前的回答";
    private static final String ANSWER = "唤醒后的回答";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration SCAN = Duration.ofMillis(20L);
    private static final Duration WAIT = Duration.ofSeconds(3);
    private static final Duration SETTLE = Duration.ofMillis(250L);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int QUEUE_LIMIT = 8;
    private static final long FIRST_SEQ = 1L;
    private static final long SECOND_SEQ = 2L;
    private static final long THIRD_SEQ = 3L;
    private static final long FOURTH_SEQ = 4L;
    private static final int OUTSIDE_TURNS = 0;
    private static final int FIRST_TURN = 1;
    private static final String CHECKPOINT = "{\"turn\":1}";

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final RecordingTelemetry telemetry = new RecordingTelemetry();
    private final AgentDefinition definition = definition();
    private final ConfigSnapshotHash hash = ConfigSnapshots.hash(definition);

    @Test
    void shouldWakeOnASignalAndResumeFromEntries() throws Exception {
        Seed seed = seedRun();
        assertThat(store.deliverSignal(seed.runId(), "approval", clock.now())).isEqualTo(SignalDelivery.DELIVERED);
        suspend(seed, List.of("approval"), null, "APPROVAL");

        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(2, 3)));
        try {
            awaitStatus(seed.runId(), RunStatus.COMPLETED);

            EntrySequences.assertSequence(entries(seed), SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                    MESSAGE_ASSISTANT, RUN_RESUMED, MESSAGE_ASSISTANT, RUN_FINISHED);
            assertThat(resumedCause(seed)).isEqualTo(ResumeCause.SIGNAL);
            assertThat(telemetry.resumedCauses()).containsExactly(ResumeCause.SIGNAL);
            assertThat(telemetry.waitDurations()).hasSize(1);
            RunWaitRecord wait = store.runWait(seed.runId()).orElseThrow();
            assertThat(wait.status()).isEqualTo("WOKEN");
            assertThat(wait.closedAt()).isNotNull();
            assertThat(store.run(seed.runId()).orElseThrow().interruptions())
                    .as("等待不算被打断").isZero();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldKeepAnEarlySignalUntilTheRunSleeps() throws Exception {
        Seed seed = seedRun();
        assertThat(store.deliverSignal(seed.runId(), "approval", clock.now()))
                .isEqualTo(SignalDelivery.DELIVERED);
        assertThat(store.deliverSignal(seed.runId(), "approval", clock.now()))
                .isEqualTo(SignalDelivery.DUPLICATE);
        suspend(seed, List.of("approval"), clock.now().plusSeconds(600), "APPROVAL");
        assertThat(store.runWait(seed.runId()).orElseThrow().status()).isEqualTo("SIGNALED");

        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)));
        try {
            awaitStatus(seed.runId(), RunStatus.COMPLETED);
            assertThat(resumedCause(seed)).isEqualTo(ResumeCause.SIGNAL);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldFailWithInputTimeoutWhenTheDeadlineArrivesFirst() throws Exception {
        Seed seed = seedRun();
        suspend(seed, List.of("input"), clock.now().plusSeconds(60), "USER_INPUT");
        Kernel kernel = kernel(new ScriptedFakeModel());
        try {
            clock.advance(Duration.ofSeconds(61));
            awaitStatus(seed.runId(), RunStatus.FAILED);

            RunRecord failed = store.run(seed.runId()).orElseThrow();
            assertThat(failed.finishCause()).isEqualTo(FinishCause.INPUT_TIMEOUT);
            assertThat(entries(seed)).extracting(Entry::type)
                    .containsExactly(SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_RESUMED,
                            RUN_FINISHED);
            assertThat(resumedCause(seed)).isEqualTo(ResumeCause.TIMEOUT);
            assertThat(telemetry.resumedCauses()).containsExactly(ResumeCause.TIMEOUT);
            assertThat(telemetry.timeouts()).isEqualTo(1);
            RunWaitRecord wait = store.runWait(seed.runId()).orElseThrow();
            assertThat(wait.status()).isEqualTo("TIMEOUT");
            assertThat(wait.closedAt()).isNotNull();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldLetExactlyOneOfTwoInstancesWakeTheRun() throws Exception {
        Seed seed = seedRun();
        suspend(seed, List.of("approval"), null, "APPROVAL");
        assertThat(store.deliverSignal(seed.runId(), "approval", clock.now()))
                .isEqualTo(SignalDelivery.DELIVERED);

        Kernel first = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)));
        Kernel second = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)));
        try {
            awaitStatus(seed.runId(), RunStatus.COMPLETED);
            List<Entry> entries = entries(seed);
            assertThat(entries).filteredOn(entry -> entry.type() == RUN_RESUMED).hasSize(1);
            assertThat(entries).filteredOn(entry -> entry.type() == RUN_FINISHED).hasSize(1);
        } finally {
            first.shutdown();
            second.shutdown();
        }
    }

    @Test
    void shouldCancelAWaitingRunAndNeverWakeIt() throws Exception {
        Seed seed = seedRun();
        suspend(seed, List.of("input"), clock.now().plusSeconds(60), "USER_INPUT");
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)));
        try {
            assertThat(kernel.cancel(seed.runId(), "改主意")).isEqualTo(RunStatus.CANCELLED);
            assertThat(store.runWait(seed.runId()).orElseThrow().status()).isEqualTo("CANCELLED");
            assertThat(store.deliverSignal(seed.runId(), "input", clock.now()))
                    .isEqualTo(SignalDelivery.CLOSED);

            clock.advance(Duration.ofSeconds(61));
            Thread.sleep(SETTLE.toMillis());
            assertThat(store.run(seed.runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
            assertThat(entries(seed)).extracting(Entry::type).doesNotContain(RUN_RESUMED);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldNotHoldAConcurrencyPermitWhileWaiting() throws Exception {
        Seed seed = seedRun();
        suspend(seed, List.of("input"), clock.now().plusSeconds(3600), "USER_INPUT");
        Kernel kernel = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(SCAN)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .maxConcurrentRuns(1)
                .model(CHANNEL, new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)))
                .agent(definition)
                .build();
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));
            awaitStatus(handle.runId(), RunStatus.COMPLETED);

            assertThat(store.run(seed.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);
            assertThat(store.activeRun(seed.session().sessionId())).isEmpty();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldEmitTheSuspendedEventAndTelemetryWhenTheRunSitsDown() throws Exception {
        Seed seed = seedRun();
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)));
        try {
            RunSignals signals = new RunSignals();
            EventCollector events = EventCollector.subscribe(signals.events());
            RunAttempt attempt = new RunAttempt(kernel, seed.run().record(), signals);
            Holder holder = new Holder(store, seed.session().sessionId(), seed.runId(), seed.token(), LEASE);

            assertThat(attempt.suspend(holder, List.of("approval"), clock.now().plusSeconds(60), "APPROVAL",
                    CHECKPOINT)).isTrue();

            assertThat(store.run(seed.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);
            assertThat(store.runWait(seed.runId()).orElseThrow().status()).isEqualTo("OPEN");
            assertThat(store.activeRun(seed.session().sessionId())).isEmpty();
            assertThat(events.awaitEventCount(1, SETTLE)).as("挂起事件已经发出").isTrue();
            assertThat(events.events()).filteredOn(event -> event instanceof AgentEvent.RunSuspended)
                    .singleElement().satisfies(event -> {
                        AgentEvent.RunSuspended suspended = (AgentEvent.RunSuspended) event;
                        assertThat(suspended.signalKeys()).containsExactly("approval");
                        assertThat(suspended.reason()).isEqualTo("APPROVAL");
                    });
            assertThat(telemetry.suspendedReasons()).containsExactly("APPROVAL");
            assertThat(telemetry.resumedCauses()).isEmpty();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldHonourACancelRequestThatRacesWithTheWakeScan() throws Exception {
        Seed seed = seedRun();
        suspend(seed, List.of("input"), clock.now().plusSeconds(60), "USER_INPUT");
        assertThat(store.requestCancel(seed.runId(), clock.now())).isTrue();

        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)));
        try {
            clock.advance(Duration.ofSeconds(61));
            awaitStatus(seed.runId(), RunStatus.CANCELLED);

            assertThat(store.runWait(seed.runId()).orElseThrow().status()).isEqualTo("CANCELLED");
            assertThat(entries(seed)).extracting(Entry::type).doesNotContain(RUN_RESUMED);
            assertThat(telemetry.resumedCauses()).isEmpty();
            assertThat(telemetry.timeouts()).isZero();
        } finally {
            kernel.shutdown();
        }
    }

    private List<Entry> entries(Seed seed) {
        return store.entries(seed.session().sessionId(), 0L);
    }

    private ResumeCause resumedCause(Seed seed) {
        return entries(seed).stream()
                .filter(entry -> entry.payload() instanceof EntryPayload.RunResumed)
                .map(entry -> ((EntryPayload.RunResumed) entry.payload()).cause())
                .findFirst()
                .orElseThrow();
    }

    private void awaitStatus(RunId runId, RunStatus expected) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline && store.run(runId).orElseThrow().status() != expected) {
            Thread.sleep(5L);
        }
        assertThat(store.run(runId).orElseThrow().status()).isEqualTo(expected);
    }

    private Kernel kernel(ModelPort port) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(SCAN)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .telemetry(telemetry)
                .model(CHANNEL, port)
                .agent(definition)
                .build();
    }

    private Seed seedRun() {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, QUESTION, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();

        Run running = Run.acquire(queued).recordTurn(new Usage(1, 1));
        List<ExecutionStore.Write> opening = new ArrayList<>(5);
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), FIRST_SEQ,
                OUTSIDE_TURNS, new EntryPayload.SessionCreated(AGENT_KEY))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), SECOND_SEQ,
                OUTSIDE_TURNS, new EntryPayload.RunStarted(hash))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), THIRD_SEQ,
                FIRST_TURN, new EntryPayload.UserMessage(QUESTION))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), FOURTH_SEQ,
                FIRST_TURN, new EntryPayload.AssistantMessage(BEFORE, new Usage(1, 1)))));
        opening.add(new ExecutionStore.UpdateRun(running.record()));
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, opening)).isTrue();

        return new Seed(session, queued.runId(), token, running);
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
     * 提交等待并释放执行权。
     *
     * @param seed       运行现场
     * @param signalKeys 等待的信号键
     * @param deadline   截止时间，可空
     * @param reason     等待原因
     */
    private void suspend(Seed seed, List<String> signalKeys, java.time.Instant deadline, String reason) {
        Run waiting = seed.run().suspend();
        RunWaitRecord wait = new RunWaitRecord(seed.runId(), signalKeys, deadline, CHECKPOINT, reason, "OPEN",
                clock.now(), null);
        assertThat(store.commit(seed.session().sessionId(), seed.runId(), seed.token(), LEASE,
                List.of(new ExecutionStore.UpdateRun(waiting.record()), new ExecutionStore.OpenRunWait(wait),
                        new ExecutionStore.ReleaseExecutionRight()))).isTrue();
    }

    /**
     * 一个已经在运行、可以继续挂起的运行现场。
     *
     * @param session 会话记录
     * @param runId   运行标识
     * @param token   当前持有者令牌
     * @param run     运行中的运行
     */
    private record Seed(SessionRecord session, RunId runId, HolderToken token, Run run) {
    }

    /**
     * 记录挂起、唤醒与超时事件的遥测。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        private final List<String> suspended = new CopyOnWriteArrayList<>();
        private final List<ResumeCause> resumed = new CopyOnWriteArrayList<>();
        private final List<Long> waits = new CopyOnWriteArrayList<>();
        private final java.util.concurrent.atomic.AtomicInteger timeouts =
                new java.util.concurrent.atomic.AtomicInteger();

        /**
         * 记一次挂起。
         *
         * @param runId  运行标识
         * @param reason 等待原因
         */
        @Override
        public void runSuspended(RunId runId, String reason) {
            suspended.add(reason);
        }

        /**
         * 记一次唤醒。
         *
         * @param runId      运行标识
         * @param cause      唤醒来源
         * @param waitMillis 等待毫秒数
         */
        @Override
        public void runResumed(RunId runId, ResumeCause cause, long waitMillis) {
            resumed.add(cause);
            waits.add(waitMillis);
        }

        /**
         * 记一次超时。
         *
         * @param runId 运行标识
         */
        @Override
        public void runWaitTimedOut(RunId runId) {
            timeouts.incrementAndGet();
        }

        /**
         * 挂起原因。
         *
         * @return 挂起原因列表
         */
        List<String> suspendedReasons() {
            return List.copyOf(suspended);
        }

        /**
         * 唤醒来源。
         *
         * @return 唤醒来源列表
         */
        List<ResumeCause> resumedCauses() {
            return List.copyOf(resumed);
        }

        /**
         * 等待时长。
         *
         * @return 等待毫秒数列表
         */
        List<Long> waitDurations() {
            return List.copyOf(waits);
        }

        /**
         * 超时数。
         *
         * @return 超时次数
         */
        int timeouts() {
            return timeouts.get();
        }
    }
}
