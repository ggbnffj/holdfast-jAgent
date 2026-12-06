package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.ContextSource;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.EntrySequences;
import io.github.ggbnffj.holdfast.testing.EventCollector;
import io.github.ggbnffj.holdfast.testing.FenceRejectingStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 一问一答的端到端契约：从门面到端口的最细通路。
 *
 * 测试接缝说明：
 * 这是后续每一张 ticket 加厚的主接缝。全程只用内存适配器、虚拟时钟与脚本化假模型，不连任何外部系统；
 * 执行器是手动的，受理、获权、提交的先后由测试掌握，所以不用 sleep。存储外面始终套着故障注入装饰器，
 * 默认不拒绝任何提交。换上 JDBC 存储时，子类只需换掉 newStore，用例不改一行。
 *
 * 约束说明：
 * 用例都要先让执行器跑起来再等结果。忘了跑的话等不到结果，所以整体加一道 30 秒的超时：它只在用例写错时生效，
 * 通过与否不依赖真实时延。超时秒数只能写成字面量，注解引用不了类里声明的常量。
 *
 * @author liushuo
 * @date 2026/12/05
 */
@Timeout(30)
public abstract class AbstractOneTurnRunContract {

    /**
     * 契约测试统一使用的智能体键。
     */
    protected static final String AGENT_KEY = "assistant";

    /**
     * 契约测试统一使用的调用者。
     */
    protected static final String CALLER = "alice";

    private static final String CHANNEL = "default";
    private static final String SYSTEM_PROMPT = "你是助理。";
    private static final String QUESTION = "你好";
    private static final String ANSWER = "你好！";
    private static final String REQUEST_ID = "req-1";
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int MAX_TURNS = 12;
    private static final long FROM_START = 0L;
    private static final long FIRST_SEQ = 1L;
    private static final long STARTED_SEQ = 2L;
    private static final long ASSISTANT_SEQ = 4L;
    private static final long FINISHED_SEQ = 5L;
    private static final long AFTER_USER = 3L;
    private static final int ASSISTANT_INDEX = 3;
    private static final int SECOND_ASSISTANT_INDEX = 7;
    private static final int FIRST_RUN_ENTRIES = 5;
    private static final int SECOND_COMMIT = 2;
    private static final Usage USAGE = new Usage(3, 5);
    private static final String NO_SUCH_SESSION = "no-such-session";
    private static final String EVENT_SEPARATOR = ":";
    private static final Duration EVENT_WAIT = Duration.ofSeconds(5);

    protected final VirtualClock clock = new VirtualClock();
    protected final ManualExecutor executor = new ManualExecutor();
    protected final ScriptedFakeModel model = new ScriptedFakeModel();

    private ExecutionStore store;
    private FenceRejectingStore decorated;
    private Kernel kernel;

    /**
     * 每个用例一份干净的存储。
     *
     * @param clock 内核的时钟
     * @return 空的存储适配器
     */
    protected abstract ExecutionStore newStore(Clock clock);

    /**
     * 内核实际写入的存储，用来直接核对落库的内容。
     *
     * @return 存储适配器
     */
    protected final ExecutionStore store() {
        return store;
    }

    /**
     * 套在存储外面的故障注入装饰器。
     *
     * @return 装饰器
     */
    protected final FenceRejectingStore decorated() {
        return decorated;
    }

    @BeforeEach
    void startKernel() {
        store = newStore(clock);
        decorated = new FenceRejectingStore(store);
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt(SYSTEM_PROMPT)
                .modelChannel(CHANNEL)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
        kernel = Kernel.builder()
                .executionStore(decorated)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
    }

    private AgentSession openSession() {
        return kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
    }

    private RunOutcome finished(RunHandle handle) {
        executor.runAll();
        return handle.outcome().toCompletableFuture().join();
    }

    @Test
    void shouldRunOneQuestionAndOneAnswerThroughTheFacade() {
        model.willReply(ANSWER, USAGE);
        AgentSession session = openSession();
        RunHandle handle = session.send(Message.of(QUESTION));
        EventCollector events = EventCollector.subscribe(handle.events());

        RunOutcome outcome = finished(handle);

        assertThat(outcome.runId()).isEqualTo(handle.runId());
        assertThat(outcome.sessionId()).isEqualTo(session.sessionId());
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(outcome.text()).isEqualTo(ANSWER);
        assertThat(outcome.usage()).isEqualTo(USAGE);

        List<Entry> entries = session.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                RUN_FINISHED);
        EntrySequences.assertContiguous(entries, FIRST_SEQ);
        assertThat(entries).extracting(Entry::turnNo).containsExactly(0, 0, 1, 1, 0);
        assertThat(entries).extracting(Entry::runId).containsOnly(handle.runId());
        assertThat(entries.get(0).payload()).isEqualTo(new EntryPayload.SessionCreated(AGENT_KEY));
        assertThat(entries.get(2).payload()).isEqualTo(new EntryPayload.UserMessage(QUESTION));
        EntryPayload assistant = new EntryPayload.AssistantMessage(ANSWER, USAGE);
        assertThat(entries.get(ASSISTANT_INDEX).payload()).isEqualTo(assistant);
        EntryPayload runFinished = new EntryPayload.RunFinished(RunStatus.COMPLETED, FinishCause.GOAL_REACHED, USAGE);
        assertThat(entries.get(FIRST_RUN_ENTRIES - 1).payload()).isEqualTo(runFinished);

        assertThat(events.awaitTerminated(EVENT_WAIT)).as("事件流已经收尾").isTrue();
        assertThat(events.completed()).isTrue();
        assertThat(events.typeNames()).containsExactly("RunStarted", "MessageDelta", "MessageCompleted",
                "RunCompleted");
        assertThat(events.events())
                .filteredOn(event -> event instanceof AgentEvent.Persistent)
                .extracting(event -> ((AgentEvent.Persistent) event).seq())
                .containsExactly(STARTED_SEQ, ASSISTANT_SEQ, FINISHED_SEQ);
        assertThat(events.events().get(1)).isEqualTo(new AgentEvent.MessageDelta(session.sessionId(),
                handle.runId(), ANSWER));
        String startedId = session.sessionId().value() + EVENT_SEPARATOR + STARTED_SEQ;
        assertThat(((AgentEvent.Persistent) events.events().get(0)).eventId()).isEqualTo(startedId);

        assertThat(model.requests()).hasSize(1);
        ModelRequest request = model.requests().get(0);
        assertThat(request.systemPrompt()).startsWith("【系统指令】")
                .contains("【人设与规则】\n" + SYSTEM_PROMPT);
        assertThat(request.sessionId()).isEqualTo(session.sessionId());
        assertThat(request.sources()).extracting(ContextSource::partition)
                .containsExactly("system", "persona", "recent_entries");
        assertThat(request.messages()).containsExactly(
                ModelMessage.user(ModelInputAssembler.withUserSource(QUESTION)));
    }

    @Test
    void shouldReturnTheHandleBeforeTheRunStarts() {
        AgentSession session = openSession();

        RunHandle handle = session.send(Message.of(QUESTION));

        RunRecord stored = store.run(handle.runId()).orElseThrow();
        assertThat(stored.status()).isEqualTo(RunStatus.QUEUED);
        assertThat(stored.input()).isEqualTo(QUESTION);
        assertThat(session.entries(FROM_START)).as("用户输入不在受理时进条目流").isEmpty();
        assertThat(executor.pendingCount()).isEqualTo(1);
        assertThat(handle.outcome().toCompletableFuture()).isNotDone();
        assertThat(model.requests()).isEmpty();
    }

    @Test
    void shouldFailTheRunWhenTheModelReportsANonRetryableError() {
        model.willFail(ModelErrorCategory.AUTHENTICATION_FAILED);
        AgentSession session = openSession();
        RunHandle handle = session.send(Message.of(QUESTION));
        EventCollector events = EventCollector.subscribe(handle.events());

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.CALL_FAILED);
        assertThat(outcome.text()).isEmpty();
        List<Entry> entries = session.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, RUN_FINISHED);
        EntrySequences.assertContiguous(entries, FIRST_SEQ);
        assertThat(events.awaitTerminated(EVENT_WAIT)).as("事件流已经收尾").isTrue();
        assertThat(events.typeNames()).containsExactly("RunStarted", "RunFailed");
        boolean reclaimable = store.acquire(session.sessionId(), handle.runId(), HolderToken.issue(), LEASE);
        assertThat(reclaimable).as("运行结束后执行权已释放").isTrue();
    }

    @Test
    void shouldQueueASecondMessageUntilTheFirstRunFinishes() {
        model.willReply("第一答");
        model.willReply("第二答");
        AgentSession session = openSession();
        RunHandle first = session.send(Message.of("一"));
        RunHandle second = session.send(Message.of("二"));
        assertThat(executor.pendingCount()).isEqualTo(2);

        RunOutcome firstOutcome = finished(first);
        RunOutcome secondOutcome = second.outcome().toCompletableFuture().join();

        assertThat(firstOutcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(secondOutcome.status()).isEqualTo(RunStatus.COMPLETED);
        List<Entry> entries = session.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                RUN_FINISHED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED);
        EntrySequences.assertContiguous(entries, FIRST_SEQ);
        assertThat(entries.subList(0, FIRST_RUN_ENTRIES)).extracting(Entry::runId).containsOnly(first.runId());
        assertThat(entries.subList(FIRST_RUN_ENTRIES, entries.size())).extracting(Entry::runId)
                .containsOnly(second.runId());
        assertThat(entries.get(ASSISTANT_INDEX).payload()).isEqualTo(new EntryPayload.AssistantMessage("第一答",
                new Usage(1, 1)));
        assertThat(entries.get(SECOND_ASSISTANT_INDEX).payload()).isEqualTo(new EntryPayload.AssistantMessage("第二答",
                new Usage(1, 1)));
    }

    @Test
    void shouldStartASessionlessRunOnAPrivateSession() {
        model.willReply("摘要");
        model.willReply("再摘要");
        RunSpec spec = RunSpec.builder().agent(AGENT_KEY).caller(CALLER).input("材料").build();

        RunHandle first = kernel.start(spec);
        RunOutcome firstOutcome = finished(first);
        RunHandle second = kernel.start(spec);
        RunOutcome secondOutcome = finished(second);

        assertThat(firstOutcome.status()).isEqualTo(RunStatus.COMPLETED);
        List<Entry> entries = kernel.open(SessionSpec.resume(firstOutcome.sessionId(), CALLER))
                .entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                RUN_FINISHED);
        EntrySequences.assertContiguous(entries, FIRST_SEQ);
        assertThat(secondOutcome.sessionId()).as("每个一次性运行各建一个私有会话").isNotEqualTo(firstOutcome.sessionId());
    }

    @Test
    void shouldReadEntriesAfterASequenceNumber() {
        model.willReply(ANSWER);
        AgentSession session = openSession();
        finished(session.send(Message.of(QUESTION)));

        assertThat(session.entries(AFTER_USER)).extracting(Entry::seq).containsExactly(ASSISTANT_SEQ, FINISHED_SEQ);
        assertThat(session.entries(FINISHED_SEQ)).isEmpty();
    }

    @Test
    void shouldReopenAnExistingSessionWithoutRewritingItsCreation() {
        model.willReply("一答");
        model.willReply("二答");
        AgentSession session = openSession();
        finished(session.send(Message.of("一")));

        AgentSession reopened = kernel.open(SessionSpec.resume(session.sessionId(), CALLER));
        RunHandle second = reopened.send(Message.of("二"));
        RunOutcome outcome = finished(second);

        assertThat(reopened.sessionId()).isEqualTo(session.sessionId());
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        List<Entry> entries = session.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                RUN_FINISHED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED);
        EntrySequences.assertContiguous(entries, FIRST_SEQ);
        assertThatThrownBy(() -> kernel.open(SessionSpec.resume(new SessionId(NO_SUCH_SESSION), CALLER)))
                .isInstanceOf(NoSuchElementException.class);
    }

    @Test
    void shouldStopAtTheSafePointWhenAFencedCommitIsRejected() {
        model.willReply(ANSWER);
        AgentSession session = openSession();
        RunHandle handle = session.send(Message.of(QUESTION));
        decorated().rejectCommit(SECOND_COMMIT);

        executor.runAll();

        EntrySequences.assertSequence(session.entries(FROM_START), SESSION_CREATED, RUN_STARTED, MESSAGE_USER);
        assertThat(decorated().commits()).as("被拒之后不再提交").isEqualTo(SECOND_COMMIT);
        assertThatThrownBy(() -> handle.outcome().toCompletableFuture().join())
                .hasCauseInstanceOf(IllegalStateException.class);
        boolean reclaimable = store.acquire(session.sessionId(), handle.runId(), HolderToken.issue(), LEASE);
        assertThat(reclaimable).as("执行权不由失去它的实例释放").isFalse();
    }

    @Test
    void shouldDeliverEveryPersistentEventToASubscriberThatArrivesLate() {
        model.willReply(ANSWER);
        AgentSession session = openSession();
        RunHandle handle = session.send(Message.of(QUESTION));
        finished(handle);

        EventCollector late = EventCollector.subscribe(handle.events());

        assertThat(late.awaitTerminated(EVENT_WAIT)).as("晚订阅的流已经收尾").isTrue();
        assertThat(late.completed()).isTrue();
        assertThat(late.typeNames()).as("文本增量不补发").containsExactly("RunStarted", "MessageCompleted",
                "RunCompleted");
        assertThat(late.events()).filteredOn(event -> event instanceof AgentEvent.MessageDelta).isEmpty();
    }

    @Test
    void shouldRejectAnUnknownAgent() {
        assertThatThrownBy(() -> kernel.open(SessionSpec.of("nobody", CALLER)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldRecordTheIdempotencyKeyOnTheRunRecord() {
        AgentSession session = openSession();

        RunHandle keyed = session.send(Message.of(QUESTION, REQUEST_ID));
        RunHandle anonymous = session.send(Message.of(QUESTION));

        RunRecord stored = store.run(keyed.runId()).orElseThrow();
        assertThat(stored.requestId()).isEqualTo(REQUEST_ID);
        assertThat(stored.idempotencyKey()).contains(new IdempotencyKey(CALLER, REQUEST_ID));
        assertThat(store.run(anonymous.runId()).orElseThrow().idempotencyKey()).as("不带请求标识等于不去重").isEmpty();
    }
}
