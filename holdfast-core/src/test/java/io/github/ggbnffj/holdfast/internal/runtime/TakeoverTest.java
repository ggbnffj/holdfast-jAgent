package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.ControlledModel;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.internal.state.Run;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.EntrySequences;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_RESUMED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * 接管的核心测试：发现过期租约、抢占、只从存储重建、版本核对与续跑。
 *
 * 测试接缝说明：
 * 只跑内存适配器与虚拟时钟。崩溃现场由测试直接写进存储：受理运行、取得执行权、写开场条目与可能的半截进度，
 * 然后让虚拟时钟走过租约。接管方是另一个内核实例，它的巡检线程按真实时间跑，所以租约到期后最多等一个巡检周期。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class TakeoverTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "查一下";
    private static final String PARTIAL = "半截回答";
    private static final String ANSWER = "恢复后的回答";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration SCAN = Duration.ofMillis(20L);
    private static final Duration WAIT = Duration.ofSeconds(2);
    private static final Duration SETTLE = Duration.ofMillis(200L);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int QUEUE_LIMIT = 8;
    private static final long FIRST_SEQ = 1L;
    private static final long SECOND_SEQ = 2L;
    private static final long THIRD_SEQ = 3L;
    private static final int OUTSIDE_TURNS = 0;
    private static final int FIRST_TURN = 1;

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final AgentDefinition definition = definition();
    private final ConfigSnapshotHash hash = ConfigSnapshots.hash(definition);

    @Test
    void shouldResumeAnInterruptedModelRequestFromEntriesOnly() throws Exception {
        Seed seed = seedRun(hash, PARTIAL, false, false);
        clock.advance(LEASE.plusSeconds(1L));
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, new Usage(2, 3));
        Kernel kernel = kernel(definition, model, SCAN, true);
        try {
            awaitStatus(seed.runId, RunStatus.COMPLETED);

            List<Entry> entries = store.entries(seed.session.sessionId(), 0L);
            EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                    RUN_RESUMED, MESSAGE_ASSISTANT, RUN_FINISHED);
            EntryPayload.AssistantMessage aborted = (EntryPayload.AssistantMessage) entries.get(3).payload();
            assertThat(aborted.finishReason()).isEqualTo(FinishReason.ABORTED);
            assertThat(aborted.text()).isEqualTo(PARTIAL);
            assertThat(((EntryPayload.AssistantMessage) entries.get(5).payload()).text()).isEqualTo(ANSWER);
            assertThat(store.progress(seed.runId)).as("续跑前清掉了半截进度").isEmpty();
            assertThat(store.run(seed.runId).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldWaitForTheLeaseToExpireBeforeTakingOver() throws Exception {
        Seed seed = seedRun(hash, null, false, false);
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1));
        Kernel kernel = kernel(definition, model, SCAN, true);
        try {
            Thread.sleep(SETTLE.toMillis());
            assertThat(store.run(seed.runId).orElseThrow().status()).as("租约还没到期，不接管")
                    .isEqualTo(RunStatus.RUNNING);
            assertThat(types(seed)).doesNotContain(RUN_RESUMED);

            clock.advance(LEASE.plusSeconds(1L));
            awaitStatus(seed.runId, RunStatus.COMPLETED);
            assertThat(types(seed)).contains(RUN_RESUMED);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldNotTakeOverWhenAutomaticRecoveryIsDisabled() throws Exception {
        Seed seed = seedRun(hash, null, false, false);
        clock.advance(LEASE.plusSeconds(1L));
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1));
        Kernel kernel = kernel(definition, model, SCAN, false);
        try {
            Thread.sleep(SETTLE.toMillis());
            assertThat(store.run(seed.runId).orElseThrow().status()).isEqualTo(RunStatus.RUNNING);
            assertThat(types(seed)).doesNotContain(RUN_RESUMED);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldLetExactlyOneOfTwoInstancesTakeOver() throws Exception {
        Seed seed = seedRun(hash, null, false, false);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel first = kernel(definition, new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), SCAN, true);
        Kernel second = kernel(definition, new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), SCAN, true);
        try {
            awaitStatus(seed.runId, RunStatus.COMPLETED);
            List<Entry> entries = store.entries(seed.session.sessionId(), 0L);
            assertThat(entries).filteredOn(entry -> entry.type() == RUN_RESUMED).hasSize(1);
            assertThat(entries).filteredOn(entry -> entry.type() == RUN_FINISHED).hasSize(1);
        } finally {
            first.shutdown();
            second.shutdown();
        }
    }

    @Test
    void shouldFailRecoveryWhenTheConfigSnapshotIsMissing() throws Exception {
        Seed seed = seedRun(new ConfigSnapshotHash("0123456789abcdef"), null, false, false);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(definition, new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), SCAN, true);
        try {
            awaitStatus(seed.runId, RunStatus.FAILED);
            RunRecord failed = store.run(seed.runId).orElseThrow();
            assertThat(failed.finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
            assertThat(types(seed)).doesNotContain(RUN_RESUMED);
            assertThat(types(seed)).endsWith(RUN_FINISHED);
            assertThat(store.activeRun(seed.session.sessionId())).isEmpty();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldFailRecoveryWhenTheToolSchemaHasChanged() throws Exception {
        FakeTools tools = new FakeTools();
        AgentDefinition withTool = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("echo")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
        ConfigSnapshot real = ConfigSnapshots.snapshot(withTool,
                List.of(new ToolSpec("echo", "回显", "{\"type\":\"object\"}")));
        ConfigSnapshot tampered = new ConfigSnapshot(real.hash(), real.agentKey(), real.systemPrompt(),
                real.modelChannel(), real.tools(), real.mode(), real.maxTurns(), real.maxToolCalls(),
                real.maxTokens(), real.maxWallClock(), real.defaultBusyPolicy(), real.noProgressTurns(),
                Map.of("echo", "changed-schema"));
        store.saveConfigSnapshot(tampered);
        Seed seed = seedRun(ConfigSnapshots.hash(withTool), null, false, false);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(SCAN)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)))
                .agent(withTool)
                .build();
        try {
            awaitStatus(seed.runId, RunStatus.FAILED);
            assertThat(store.run(seed.runId).orElseThrow().finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
            assertThat(types(seed)).doesNotContain(RUN_RESUMED);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldFinishAFinishingRunInsteadOfResumingIt() throws Exception {
        Seed seed = seedRun(hash, null, true, true);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(definition, new ScriptedFakeModel(), SCAN, true);
        try {
            awaitStatus(seed.runId, RunStatus.CANCELLED);
            assertThat(store.run(seed.runId).orElseThrow().finishCause()).isEqualTo(FinishCause.CANCELLED);
            assertThat(types(seed)).doesNotContain(RUN_RESUMED);
            assertThat(types(seed)).endsWith(RUN_FINISHED);
            assertThat(store.activeRun(seed.session.sessionId())).isEmpty();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldResumeARequeuedRunWithoutWritingASecondOpening() throws Exception {
        ControlledModel stalled = new ControlledModel();
        Kernel first = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .model(CHANNEL, stalled)
                .agent(definition)
                .build();
        AgentSession session = first.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        assertThat(stalled.awaitSubscribed(WAIT)).isTrue();
        first.shutdown();
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.QUEUED);

        Kernel second = kernel(definition, new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), SCAN, true);
        try {
            awaitStatus(handle.runId(), RunStatus.COMPLETED);
            List<Entry> entries = store.entries(session.sessionId(), 0L);
            EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, RUN_RESUMED,
                    MESSAGE_ASSISTANT, RUN_FINISHED);
            assertThat(store.run(handle.runId()).orElseThrow().interruptions())
                    .as("优雅停机不计入被打断次数").isZero();
        } finally {
            second.shutdown();
        }
    }

    private List<EntryType> types(Seed seed) {
        return store.entries(seed.session.sessionId(), 0L).stream().map(Entry::type).toList();
    }

    private void awaitStatus(RunId runId, RunStatus expected) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline && store.run(runId).orElseThrow().status() != expected) {
            Thread.sleep(5L);
        }
        assertThat(store.run(runId).orElseThrow().status()).isEqualTo(expected);
    }

    private Kernel kernel(AgentDefinition agent, ModelPort port, Duration scanInterval, boolean recoveryEnabled) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(scanInterval)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .recoveryEnabled(recoveryEnabled)
                .model(CHANNEL, port)
                .agent(agent)
                .build();
    }

    private Seed seedRun(ConfigSnapshotHash configHash, String partial, boolean finishing, boolean cancelled) {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, configHash, QUESTION, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        Run running = Run.acquire(queued);
        List<ExecutionStore.Write> opening = new ArrayList<>(5);
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), FIRST_SEQ,
                OUTSIDE_TURNS, new EntryPayload.SessionCreated(AGENT_KEY))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), SECOND_SEQ,
                OUTSIDE_TURNS, new EntryPayload.RunStarted(configHash))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), THIRD_SEQ,
                FIRST_TURN, new EntryPayload.UserMessage(QUESTION))));
        opening.add(new ExecutionStore.UpdateRun(running.record()));
        if (partial != null) {
            opening.add(new ExecutionStore.UpdateProgress(partial));
        }
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, opening)).isTrue();
        if (finishing) {
            Run finishingRun = running.beginFinishing();
            assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE,
                    List.of(new ExecutionStore.UpdateRun(finishingRun.record())))).isTrue();
            if (cancelled) {
                assertThat(store.requestCancel(queued.runId(), clock.now())).isTrue();
            }
        }
        return new Seed(session, queued.runId());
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
     * 一份崩溃现场：会话与运行标识。
     *
     * @param session 会话记录
     * @param runId   运行标识
     */
    private record Seed(SessionRecord session, RunId runId) {
    }
}
