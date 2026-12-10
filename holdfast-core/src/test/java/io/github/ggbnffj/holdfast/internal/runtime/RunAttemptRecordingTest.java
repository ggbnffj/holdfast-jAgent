package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallReport;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallStatus;
import io.github.ggbnffj.holdfast.internal.port.ControlledModel;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.EventCollector;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 运行尝试记录的端到端测试：各种结局都落库、输出截断、回放清单、哈希校验与保留期清理。
 *
 * 测试接缝说明：
 * 成功、失败、取消与超时从门面驱动，断言存储里的尝试记录；被崩溃打断的尝试由测试直接写进存储再交给接管路径。
 * 截断与清理用记录器与清理器直接驱动，避免把 1 MB 输出塞进会话条目。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Timeout(30)
class RunAttemptRecordingTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "查一下";
    private static final String ANSWER = "最终回答";
    private static final String PARTIAL = "半截回答";
    private static final Usage USAGE = new Usage(7, 3);
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int QUEUE_LIMIT = 8;
    private static final long FIRST_SEQ = 1L;
    private static final long SECOND_SEQ = 2L;
    private static final long THIRD_SEQ = 3L;
    private static final int OUTSIDE_TURNS = 0;
    private static final int FIRST_TURN = 1;
    private static final String ECHO_ARGUMENTS = "{\"text\":\"你好\"}";

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final FakeTools tools = new FakeTools();
    private final AgentDefinition definition = definition();
    private final ConfigSnapshotHash hash = ConfigSnapshots.hash(definition);

    @Test
    void shouldRecordASuccessfulAttemptWithInlineOutputAndResultRef() {
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, USAGE);
        Kernel kernel = kernel(model);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));
            RunOutcome outcome = await(handle);

            List<RunAttemptRecord> attempts = store.runAttempts(handle.runId());
            assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(attempts).singleElement().satisfies(attempt -> {
                assertThat(attempt.attemptNo()).isEqualTo(1);
                assertThat(attempt.model()).isEqualTo(CHANNEL);
                assertThat(attempt.errorCategory()).isNull();
                assertThat(attempt.usage()).isEqualTo(USAGE);
                assertThat(attempt.configHash()).isEqualTo(hash.value());
                assertThat(attempt.skillHash()).isNull();
                assertThat(attempt.startedAt()).isNotNull();
                assertThat(attempt.finishedAt()).isNotNull();
                assertThat(attempt.output()).isEqualTo(ANSWER);
                assertThat(attempt.outputTruncated()).isFalse();
                assertThat(attempt.resultRef()).isEqualTo("entry:" + assistantSeq(session));
            });
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRecordAFailedAttemptWithItsErrorCategory() {
        ScriptedFakeModel model = new ScriptedFakeModel().willFail(ModelErrorCategory.SERVICE_UNAVAILABLE);
        Kernel kernel = kernel(model);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));
            RunOutcome outcome = await(handle);

            assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
            assertThat(outcome.cause()).isEqualTo(FinishCause.CALL_FAILED);
            assertThat(store.runAttempts(handle.runId())).singleElement().satisfies(attempt -> {
                assertThat(attempt.errorCategory()).isEqualTo("SERVICE_UNAVAILABLE");
                assertThat(attempt.resultRef()).isNull();
                assertThat(attempt.output()).isEmpty();
                assertThat(attempt.finishedAt()).isNotNull();
            });
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRecordATimedOutAttempt() {
        ControlledModel model = new ControlledModel();
        Kernel kernel = kernel(model, Duration.ofMillis(50));
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));
            assertThat(model.awaitSubscribed(WAIT)).isTrue();
            clock.advance(Duration.ofMillis(100));
            RunOutcome outcome = await(handle);

            assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
            assertThat(store.runAttempts(handle.runId())).singleElement()
                    .extracting(RunAttemptRecord::errorCategory).isEqualTo("TIMED_OUT");
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRecordACancelledAttemptWithPartialOutput() {
        ControlledModel model = new ControlledModel();
        Kernel kernel = kernel(model);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));
            EventCollector events = EventCollector.subscribe(handle.events());
            assertThat(model.awaitSubscribed(WAIT)).isTrue();
            model.delta(PARTIAL);
            assertThat(events.awaitEventCount(2, WAIT)).as("运行开始与增量已经到达").isTrue();
            handle.cancel("测试取消");
            RunOutcome outcome = await(handle);

            assertThat(outcome.status()).isEqualTo(RunStatus.CANCELLED);
            assertThat(store.runAttempts(handle.runId())).singleElement().satisfies(attempt -> {
                assertThat(attempt.errorCategory()).isEqualTo("CANCELLED");
                assertThat(attempt.output()).contains(PARTIAL);
                assertThat(attempt.finishedAt()).isNotNull();
            });
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRecordAnAbortedAttemptWhenTakeoverFindsPartialProgress() throws Exception {
        Seed seed = crashedRun(PARTIAL);
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, USAGE);
        ManualExecutor executor = new ManualExecutor();
        Kernel kernel = kernel(model, executor);
        try {
            clock.advance(LEASE.plusSeconds(1));
            kernel.sweepQueuedRuns();
            executor.runAll();
            awaitStatus(seed.runId(), RunStatus.COMPLETED);

            List<RunAttemptRecord> attempts = store.runAttempts(seed.runId());
            assertThat(attempts).hasSize(2);
            assertThat(attempts.get(0).errorCategory()).isEqualTo("ABORTED");
            assertThat(attempts.get(0).output()).isEqualTo(PARTIAL);
            assertThat(attempts.get(0).resultRef()).isEqualTo("entry:" + seed.abortedSeq());
            assertThat(attempts.get(1).errorCategory()).isNull();
            assertThat(attempts.get(1).attemptNo()).isEqualTo(2);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldTruncateModelOutputAtOneMegabyte() {
        RunId runId = new RunId("9001");
        RecordingTelemetry telemetry = new RecordingTelemetry();
        RunAttemptRecorder recorder = new RunAttemptRecorder(store, runId, clock, telemetry);
        String text = "长".repeat(RunAttemptRecorder.MAX_OUTPUT_BYTES / 3 + 1024);

        RunAttemptRecorder.Attempt attempt = recorder.begin(CHANNEL, hash.value(), null);
        attempt.append(text);
        attempt.finish(new ModelCallReport(Usage.NONE, 1L, 0L, ModelCallStatus.COMPLETED, null));
        recorder.flush();

        assertThat(store.runAttempts(runId)).singleElement().satisfies(record -> {
            assertThat(record.outputTruncated()).isTrue();
            assertThat(record.output().getBytes(StandardCharsets.UTF_8).length)
                    .isLessThanOrEqualTo(RunAttemptRecorder.MAX_OUTPUT_BYTES);
            assertThat(record.output()).contains("[已截断]");
        });
        assertThat(telemetry.truncations()).isEqualTo(1);
    }

    @Test
    void shouldCleanupExpiredAttemptsAndKeepEntries() {
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, USAGE);
        Kernel kernel = kernel(model);
        RunId runId;
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));
            await(handle);
            runId = handle.runId();

            store.appendRunAttempt(new RunAttemptRecord(runId, 90, CHANNEL, null, Usage.NONE, hash.value(), null,
                    Instant.EPOCH, Instant.EPOCH, null, "旧输出", false));
            clock.advance(Duration.ofDays(30));
            ReplayRetention retention = new ReplayRetention(store, clock, Duration.ofDays(30));

            assertThat(retention.cleanup()).isEqualTo(1);
            assertThat(store.runAttempts(runId)).singleElement()
                    .extracting(RunAttemptRecord::output).isEqualTo(ANSWER);
            assertThat(store.entries(session.sessionId(), 0L)).isNotEmpty();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldBuildAReplayManifestWithToolResultReferencesAndVerifyHashes() {
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(new ToolCall("c1", "echo", ECHO_ARGUMENTS)), USAGE)
                .willReply(ANSWER, USAGE);
        Kernel kernel = kernel(model);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));
            await(handle);

            ReplayManifest manifest = ReplayManifest.load(store, handle.runId()).verify();
            assertThat(manifest.attempts()).hasSize(2);
            assertThat(manifest.snapshot()).isNotNull();
            assertThat(manifest.snapshot().hash()).isEqualTo(hash);
            assertThat(manifest.skillHash()).isNull();
            assertThat(manifest.toolResults()).singleElement().satisfies(result -> {
                assertThat(result.callId()).isEqualTo("c1");
                assertThat(result.status()).isEqualTo(ToolStatus.SUCCEEDED);
                assertThat(result.summary()).isEqualTo("echo:你好");
                assertThat(result.truncated()).isFalse();
                assertThat(result.ref()).startsWith("entry:");
            });
            Entry resultEntry = manifest.entries().stream()
                    .filter(entry -> entry.payload() instanceof EntryPayload.ToolResult)
                    .findFirst().orElseThrow();
            assertThat(manifest.toolResults().get(0).ref()).isEqualTo("entry:" + resultEntry.seq());
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldOnlyIncludeTheRunsOwnEntriesInItsReplayManifest() {
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, USAGE).willReply(ANSWER, USAGE);
        Kernel kernel = kernel(model);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle first = session.send(Message.of(QUESTION));
            await(first);
            RunHandle second = session.send(Message.of(QUESTION));
            await(second);

            assertThat(ReplayManifest.load(store, first.runId()).entries()).isNotEmpty()
                    .allSatisfy(entry -> assertThat(entry.runId()).isEqualTo(first.runId()));
            assertThat(ReplayManifest.load(store, second.runId()).entries()).isNotEmpty()
                    .allSatisfy(entry -> assertThat(entry.runId()).isEqualTo(second.runId()));
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRejectAReplayManifestWithAMismatchedConfigHash() {
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, USAGE);
        Kernel kernel = kernel(model);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));
            await(handle);

            store.appendRunAttempt(new RunAttemptRecord(handle.runId(), 90, CHANNEL, null, Usage.NONE, "other",
                    null, Instant.EPOCH, Instant.EPOCH, null, "", false));

            assertThatThrownBy(() -> ReplayManifest.load(store, handle.runId()).verify())
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("配置快照哈希不一致");
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRejectAReplayManifestWithAMismatchedSkillHash() {
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, USAGE);
        Kernel kernel = kernel(model);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));
            await(handle);

            store.appendRunAttempt(new RunAttemptRecord(handle.runId(), 90, CHANNEL, null, Usage.NONE, hash.value(),
                    "skill-v1", Instant.EPOCH, Instant.EPOCH, null, "", false));

            assertThatThrownBy(() -> ReplayManifest.load(store, handle.runId()).verify())
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("技能哈希不一致");
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRejectAReplayManifestWhenTheConfigSnapshotIsMissing() {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ConfigSnapshotHash missing = new ConfigSnapshotHash("missing-config");
        RunId runId = store.admitRun(session.sessionId(), new ExecutionStore.RunDraft(CALLER, null, missing, QUESTION,
                clock.now()), QUEUE_LIMIT).run().runId();

        assertThatThrownBy(() -> ReplayManifest.load(store, runId).verify())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("配置快照缺失");
    }

    @Test
    void shouldCleanupAttemptsInBoundedBatchesAndBeReentrant() {
        RunId runId = new RunId("9002");
        int attempts = ReplayRetention.MAX_DELETED_PER_CLEANUP + 1;
        for (int attemptNo = 1; attemptNo <= attempts; attemptNo++) {
            store.appendRunAttempt(new RunAttemptRecord(runId, attemptNo, CHANNEL, null, Usage.NONE, hash.value(),
                    null, Instant.EPOCH, Instant.EPOCH, null, "", false));
        }
        ReplayRetention retention = new ReplayRetention(store, clock, ReplayRetention.DEFAULT_RETENTION);

        assertThat(retention.cleanup()).isEqualTo(ReplayRetention.MAX_DELETED_PER_CLEANUP);
        assertThat(store.runAttempts(runId)).hasSize(1);
        assertThat(retention.cleanup()).isEqualTo(1);
        assertThat(store.runAttempts(runId)).isEmpty();
    }

    private RunOutcome await(RunHandle handle) {
        try {
            return handle.outcome().toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("等待运行结束失败", exception);
        }
    }

    private void awaitStatus(RunId runId, RunStatus expected) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline && store.run(runId).orElseThrow().status() != expected) {
            Thread.sleep(5L);
        }
        assertThat(store.run(runId).orElseThrow().status()).isEqualTo(expected);
    }

    private long assistantSeq(AgentSession session) {
        return session.entries(0L).stream()
                .filter(entry -> entry.payload() instanceof EntryPayload.AssistantMessage)
                .mapToLong(Entry::seq)
                .findFirst().orElseThrow();
    }

    private Kernel kernel(ModelPort port) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, port)
                .agent(definition)
                .build();
    }

    private Kernel kernel(ModelPort port, Duration firstTokenTimeout) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .modelFirstTokenTimeout(firstTokenTimeout)
                .modelIdleTimeout(firstTokenTimeout)
                .modelTotalTimeout(WAIT)
                .model(CHANNEL, port)
                .agent(definition)
                .build();
    }

    private Kernel kernel(ModelPort port, ManualExecutor executor) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, port)
                .agent(definition)
                .build();
    }

    private Seed crashedRun(String partial) {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, QUESTION, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();

        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING, CALLER, null, hash,
                QUESTION, null, FIRST_TURN, 0, Usage.NONE, clock.now(), null);
        Entry created = new Entry(session.sessionId(), queued.runId(), FIRST_SEQ, OUTSIDE_TURNS,
                new EntryPayload.SessionCreated(AGENT_KEY));
        Entry started = new Entry(session.sessionId(), queued.runId(), SECOND_SEQ, OUTSIDE_TURNS,
                new EntryPayload.RunStarted(hash));
        Entry user = new Entry(session.sessionId(), queued.runId(), THIRD_SEQ, FIRST_TURN,
                new EntryPayload.UserMessage(QUESTION));
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE,
                List.of(new ExecutionStore.AppendEntry(created), new ExecutionStore.AppendEntry(started),
                        new ExecutionStore.AppendEntry(user), new ExecutionStore.UpdateRun(running),
                        new ExecutionStore.UpdateProgress(partial)))).isTrue();
        return new Seed(session.sessionId(), queued.runId(), THIRD_SEQ + 1);
    }

    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("echo")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 一个崩溃现场的标识：会话、运行与接管时补写的被中止条目顺序号。
     *
     * @param sessionId  会话标识
     * @param runId      运行标识
     * @param abortedSeq 被中止条目应有的顺序号
     */
    private record Seed(io.github.ggbnffj.holdfast.port.SessionId sessionId, RunId runId, long abortedSeq) {
    }

    /**
     * 记录尝试截断次数的遥测。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        /** 截断次数。 */
        private final AtomicInteger truncations = new AtomicInteger();

        /**
         * 记一次截断。接口说明见运行遥测。
         *
         * @param runId         运行标识
         * @param originalBytes 截断前的字节数
         */
        @Override
        public void runAttemptTruncated(RunId runId, int originalBytes) {
            truncations.incrementAndGet();
        }

        /**
         * 截断次数。
         *
         * @return 次数
         */
        int truncations() {
            return truncations.get();
        }
    }
}
