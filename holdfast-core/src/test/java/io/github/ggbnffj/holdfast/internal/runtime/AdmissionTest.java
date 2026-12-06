package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AdmissionPermissionPolicy;
import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.EntrySequences;
import io.github.ggbnffj.holdfast.testing.EventCollector;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicReference;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_CALL;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_RESULT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 受理的运行时契约：受控入口、幂等键、队列上限与位置、接力与巡检。
 *
 * 测试接缝说明：
 * 手动执行器掌握运行时机，工具线程上的钩子用来在运行中受理新消息、取消旧运行，不依赖真实时延。
 * 存储语义本身由存储契约在内存与两个数据库上各跑一遍，这里只验证内核把受理、排队与推进串起来。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class AdmissionTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "你好";
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final String REQUEST_ID = "req-1";
    private static final String ANSWER = "回答";
    private static final String SECOND_ANSWER = "第二答";
    private static final String THIRD_ANSWER = "第三答";
    private static final String CANCEL_REASON = "改主意了";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int MAX_TURNS = 12;
    private static final int DEFAULT_QUEUE_LIMIT = 8;
    private static final int TWO_QUEUE_SLOTS = 2;
    private static final int ONE_PERMIT = 1;
    private static final long FROM_START = 0L;

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor executor = new ManualExecutor();
    private final ScriptedFakeModel model = new ScriptedFakeModel();
    private final FakeTools tools = new FakeTools();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final AgentDefinition definition = AgentDefinition.builder()
            .key(AGENT_KEY)
            .systemPrompt("你是助理。")
            .modelChannel(CHANNEL)
            .tools("hook", "graceful", "slow")
            .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
            .build();

    @Test
    void shouldReturnTheSameRunForARepeatedKeyAndContent() {
        model.willReply(ANSWER);
        AgentSession session = open(kernel(AdmissionPermissionPolicy.allowAll(), DEFAULT_QUEUE_LIMIT));
        RunHandle first = session.send(Message.of(QUESTION, REQUEST_ID));
        executor.runAll();

        RunHandle repeated = session.send(Message.of(QUESTION, REQUEST_ID));
        RunOutcome outcome = repeated.outcome().toCompletableFuture().join();

        assertThat(repeated.runId()).isEqualTo(first.runId());
        assertThat(repeated.duplicate()).isTrue();
        assertThat(first.duplicate()).isFalse();
        assertThat(repeated.queuePosition()).isZero();
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.text()).as("重复受理带回原来的回答").isEqualTo(ANSWER);
        assertThat(model.requests()).as("重复受理不再调用模型").hasSize(1);
    }

    @Test
    void shouldReturnTheSameOneOffRunForARepeatedKey() {
        model.willReply(ANSWER);
        Kernel kernel = kernel(AdmissionPermissionPolicy.allowAll(), DEFAULT_QUEUE_LIMIT);
        RunSpec spec = RunSpec.builder().agent(AGENT_KEY).caller(CALLER).input(QUESTION).requestId(REQUEST_ID)
                .build();
        RunHandle first = kernel.start(spec);
        executor.runAll();

        RunHandle repeated = kernel.start(spec);

        assertThat(repeated.runId()).isEqualTo(first.runId());
        assertThat(repeated.duplicate()).isTrue();
        assertThat(repeated.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(repeated.outcome().toCompletableFuture().join().text()).isEqualTo(ANSWER);
        assertThat(model.requests()).hasSize(1);
    }

    @Test
    void shouldRejectTheSameKeyWithDifferentContent() {
        model.willReply(ANSWER);
        AgentSession session = open(kernel(AdmissionPermissionPolicy.allowAll(), DEFAULT_QUEUE_LIMIT));
        session.send(Message.of(QUESTION, REQUEST_ID));
        executor.runAll();

        assertThatThrownBy(() -> session.send(Message.of("换一句", REQUEST_ID)))
                .isInstanceOfSatisfying(AdmissionRejectedException.class,
                        rejected -> assertThat(rejected.reason())
                                .isEqualTo(AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT));
        assertThat(model.requests()).hasSize(1);
    }

    @Test
    void shouldNotDeduplicateWithoutARequestIdentifier() {
        model.willReply(ANSWER);
        model.willReply(SECOND_ANSWER);
        AgentSession session = open(kernel(AdmissionPermissionPolicy.allowAll(), DEFAULT_QUEUE_LIMIT));

        RunHandle first = session.send(Message.of(QUESTION));
        RunHandle second = session.send(Message.of(QUESTION));
        executor.runAll();

        assertThat(first.runId()).isNotEqualTo(second.runId());
        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(second.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).as("同一句话有意重复也会开新运行").hasSize(2);
    }

    @Test
    void shouldQueueFollowUpsAndReportTheNumberOfRunsAhead() {
        AtomicReference<RunHandle> second = new AtomicReference<>();
        AtomicReference<RunHandle> third = new AtomicReference<>();
        model.willCallTools(List.of(new ToolCall("c1", "hook", ARGUMENTS)), new Usage(5, 2));
        model.willReply(ANSWER);
        model.willReply(SECOND_ANSWER);
        model.willReply(THIRD_ANSWER);
        AgentSession session = open(kernel(AdmissionPermissionPolicy.allowAll(), DEFAULT_QUEUE_LIMIT));
        tools.onHook(() -> {
            second.set(session.send(Message.of("二")));
            third.set(session.send(Message.of("三")));
        });

        RunHandle first = session.send(Message.of("一"));
        executor.runAll();

        assertThat(second.get().queuePosition()).isZero();
        assertThat(third.get().queuePosition()).isEqualTo(1);
        assertThat(second.get().duplicate()).isFalse();
        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(second.get().outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(third.get().outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        List<Entry> entries = session.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                TOOL_CALL, TOOL_RESULT, MESSAGE_ASSISTANT, RUN_FINISHED, RUN_STARTED, MESSAGE_USER,
                MESSAGE_ASSISTANT, RUN_FINISHED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED);
    }

    @Test
    void shouldRejectNewRunsWhenTheSessionQueueIsFull() {
        AtomicReference<AdmissionRejectedException> rejected = new AtomicReference<>();
        model.willCallTools(List.of(new ToolCall("c1", "hook", ARGUMENTS)), new Usage(5, 2));
        model.willReply(ANSWER);
        model.willReply(SECOND_ANSWER);
        model.willReply(THIRD_ANSWER);
        AgentSession session = open(kernel(AdmissionPermissionPolicy.allowAll(), TWO_QUEUE_SLOTS));
        tools.onHook(() -> {
            session.send(Message.of("二"));
            session.send(Message.of("三"));
            try {
                session.send(Message.of("四"));
            } catch (AdmissionRejectedException exception) {
                rejected.set(exception);
            }
        });

        session.send(Message.of("一"));
        executor.runAll();

        assertThat(rejected.get()).isNotNull();
        assertThat(rejected.get().reason()).isEqualTo(AdmissionRejectedException.Reason.QUEUE_FULL);
        assertThat(store.queuedRuns(DEFAULT_QUEUE_LIMIT)).isEmpty();
    }

    @Test
    void shouldDenyAdmissionWhenThePermissionPolicyRejects() {
        Kernel denying = kernel((callerRef, agentKey, sessionId) -> sessionId == null, DEFAULT_QUEUE_LIMIT);
        AgentSession session = open(denying);

        assertThatThrownBy(() -> session.send(Message.of(QUESTION)))
                .isInstanceOfSatisfying(AdmissionRejectedException.class,
                        rejected -> assertThat(rejected.reason())
                                .isEqualTo(AdmissionRejectedException.Reason.PERMISSION_DENIED));

        Kernel throwing = kernel((callerRef, agentKey, sessionId) -> {
            throw new IllegalStateException("鉴权服务不可用");
        }, DEFAULT_QUEUE_LIMIT);
        assertThatThrownBy(() -> throwing.open(SessionSpec.of(AGENT_KEY, CALLER)))
                .isInstanceOfSatisfying(AdmissionRejectedException.class,
                        rejected -> assertThat(rejected.reason())
                                .isEqualTo(AdmissionRejectedException.Reason.PERMISSION_DENIED));
    }

    @Test
    void shouldNotInterleaveWhenANewMessageIsSentRightAfterCancel() {
        AtomicReference<RunHandle> first = new AtomicReference<>();
        AtomicReference<RunHandle> second = new AtomicReference<>();
        model.willCallTools(List.of(new ToolCall("c1", "graceful", ARGUMENTS)), new Usage(5, 2));
        model.willReply(SECOND_ANSWER);
        AgentSession session = open(kernel(AdmissionPermissionPolicy.allowAll(), DEFAULT_QUEUE_LIMIT));
        tools.onGraceful(() -> {
            first.get().cancel(CANCEL_REASON);
            second.set(session.send(Message.of("二")));
        });

        RunHandle started = session.send(Message.of("一"));
        first.set(started);
        executor.runAll();

        assertThat(started.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(second.get().outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(second.get().queuePosition()).isZero();
        assertThat(model.requests()).hasSize(2);
        List<Entry> entries = session.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                TOOL_CALL, TOOL_RESULT, RUN_FINISHED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED);
        assertThat(entries).filteredOn(entry -> entry.runId().equals(second.get().runId()))
                .extracting(Entry::type).containsExactly(RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED);
    }

    @Test
    void shouldAdvanceAQueuedRunByTheSweepWhenItWasNeverScheduled() {
        model.willReply(ANSWER);
        model.willReply(SECOND_ANSWER);
        Kernel kernel = kernel(AdmissionPermissionPolicy.allowAll(), DEFAULT_QUEUE_LIMIT, ONE_PERMIT);
        AgentSession session = open(kernel);
        RunHandle first = session.send(Message.of("一"));
        executor.runAll();
        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);

        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null,
                ConfigSnapshots.hash(definition), "二", clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, DEFAULT_QUEUE_LIMIT).run();
        assertThat(store.run(queued.runId()).orElseThrow().status()).isEqualTo(RunStatus.QUEUED);
        assertThat(executor.pendingCount()).isZero();

        kernel.sweepQueuedRuns();
        executor.runAll();

        assertThat(store.run(queued.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(store.queuedRuns(DEFAULT_QUEUE_LIMIT)).isEmpty();
    }

    @Test
    void shouldExposeSessionsRunsAndCancellationByFacade() {
        Kernel kernel = kernel(AdmissionPermissionPolicy.allowAll(), DEFAULT_QUEUE_LIMIT);
        AgentSession session = open(kernel);
        RunHandle run = session.send(Message.of(QUESTION));

        SessionRecord record = kernel.session(session.sessionId());
        assertThat(record.agentKey()).isEqualTo(AGENT_KEY);
        assertThat(record.ownerRef()).isEqualTo(CALLER);
        assertThat(kernel.run(run.runId()).status()).isEqualTo(RunStatus.QUEUED);

        assertThat(kernel.cancel(run.runId(), CANCEL_REASON)).isEqualTo(RunStatus.CANCELLED);
        assertThat(kernel.cancel(run.runId(), CANCEL_REASON))
                .as("重复取消返回当前状态，不报错").isEqualTo(RunStatus.CANCELLED);
        assertThat(kernel.run(run.runId()).status()).isEqualTo(RunStatus.CANCELLED);

        assertThatThrownBy(() -> kernel.session(new SessionId("missing")))
                .isInstanceOf(NoSuchElementException.class);
        assertThatThrownBy(() -> kernel.run(new RunId("missing")))
                .isInstanceOf(NoSuchElementException.class);
    }

    @Test
    void shouldExposeLiveEventsByRunId() {
        model.willReply(ANSWER);
        Kernel kernel = kernel(AdmissionPermissionPolicy.allowAll(), DEFAULT_QUEUE_LIMIT);
        AgentSession session = open(kernel);
        RunHandle run = session.send(Message.of(QUESTION));
        EventCollector live = EventCollector.subscribe(kernel.events(run.runId()));
        EventCollector missing = EventCollector.subscribe(kernel.events(new RunId("missing")));

        executor.runAll();

        assertThat(live.awaitTerminated(Duration.ofSeconds(5))).isTrue();
        assertThat(live.typeNames()).contains("RunStarted", "MessageCompleted", "RunCompleted");
        assertThat(missing.awaitTerminated(Duration.ofSeconds(5))).isTrue();
        assertThat(missing.events()).as("本实例不认识的运行返回空流").isEmpty();
    }

    /**
     * 打开一个会话；权限拒绝时本方法会抛出，供用例断言。
     *
     * @param kernel 内核
     * @return 会话
     */
    private static AgentSession open(Kernel kernel) {
        return kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
    }

    /**
     * 构造一个使用默认并发上限的内核。
     *
     * @param policy     受理权限策略
     * @param queueLimit 队列上限
     * @return 内核
     */
    private Kernel kernel(AdmissionPermissionPolicy policy, int queueLimit) {
        return kernel(policy, queueLimit, RunExecutor.DEFAULT_CAPACITY);
    }

    /**
     * 构造一个内核。
     *
     * @param policy            受理权限策略
     * @param queueLimit        队列上限
     * @param maxConcurrentRuns 并发上限
     * @return 内核
     */
    private Kernel kernel(AdmissionPermissionPolicy policy, int queueLimit, int maxConcurrentRuns) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .maxConcurrentRuns(maxConcurrentRuns)
                .sessionQueueLimit(queueLimit)
                .admissionPermissionPolicy(policy)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
    }
}
