package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.EntrySequences;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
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
 * 繁忙策略与收件箱的运行时契约：插话、拒绝、仅忙时接受与智能体默认值。
 *
 * 测试接缝说明：
 * 手动执行器掌握运行时机；工具线程上的钩子或模型端口上的钩子在运行中发出插话，不依赖真实时延。
 * 存储的收件箱语义由存储契约在内存与两个数据库上各跑一遍，这里只验证内核的受理分支与回合末取走。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class BusyPolicyTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "你好";
    private static final String INTERJECTION = "补充条件";
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final String FIRST_ANSWER = "一答";
    private static final String SECOND_ANSWER = "二答";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int MAX_TURNS = 12;
    private static final long FROM_START = 0L;

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor executor = new ManualExecutor();
    private final ScriptedFakeModel scripted = new ScriptedFakeModel();
    private final FakeTools tools = new FakeTools();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    @Test
    void shouldSteerIntoTheRunningRunAndInjectTheInterjectionBeforeTheNextCall() {
        AtomicReference<RunHandle> steered = new AtomicReference<>();
        AtomicReference<AgentSession> session = new AtomicReference<>();
        scripted.willCallTools(List.of(new ToolCall("c1", "hook", ARGUMENTS)), new Usage(5, 2));
        scripted.willReply(FIRST_ANSWER);
        Kernel kernel = kernel(scripted, BusyPolicy.FOLLOW_UP);
        AgentSession opened = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.set(opened);
        tools.onHook(() -> steered.set(session.get().send(Message.of(INTERJECTION, BusyPolicy.STEER))));

        RunHandle first = opened.send(Message.of(QUESTION));
        executor.runAll();

        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(steered.get()).isNotNull();
        assertThat(steered.get().runId()).isEqualTo(first.runId());
        assertThat(steered.get().duplicate()).isFalse();
        assertThat(scripted.requests()).hasSize(2);
        assertThat(scripted.requests().get(1).messages())
                .contains(ModelMessage.user(ModelInputAssembler.withInterjectionSource(INTERJECTION)));
        List<Entry> entries = opened.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                TOOL_CALL, TOOL_RESULT, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED);
        assertThat(entries.get(6).payload()).isEqualTo(new EntryPayload.UserMessage(INTERJECTION, true));
        assertThat(entries.get(7).payload()).isEqualTo(new EntryPayload.AssistantMessage(FIRST_ANSWER,
                new Usage(1, 1)));
    }

    @Test
    void shouldContinueAfterAFinalReplyWhenAnInterjectionArrivesDuringIt() {
        AtomicReference<AgentSession> session = new AtomicReference<>();
        AtomicInteger calls = new AtomicInteger();
        ModelPort model = request -> {
            if (calls.incrementAndGet() == 2) {
                session.get().send(Message.of(INTERJECTION, BusyPolicy.STEER));
            }
            return scripted.stream(request);
        };
        scripted.willCallTools(List.of(new ToolCall("c1", "hook", ARGUMENTS)), new Usage(5, 2));
        scripted.willReply(FIRST_ANSWER);
        scripted.willReply(SECOND_ANSWER);
        Kernel kernel = kernel(model, BusyPolicy.FOLLOW_UP);
        AgentSession opened = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.set(opened);

        RunHandle handle = opened.send(Message.of(QUESTION));
        executor.runAll();

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.text()).isEqualTo(SECOND_ANSWER);
        assertThat(scripted.requests()).hasSize(3);
        assertThat(scripted.requests().get(2).messages())
                .contains(ModelMessage.assistant(FIRST_ANSWER, List.of()),
                        ModelMessage.user(ModelInputAssembler.withInterjectionSource(INTERJECTION)));
        List<Entry> entries = opened.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                TOOL_CALL, TOOL_RESULT, MESSAGE_ASSISTANT, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED);
        assertThat(entries.get(6).payload()).isEqualTo(new EntryPayload.AssistantMessage(FIRST_ANSWER,
                new Usage(1, 1)));
        assertThat(entries.get(7).payload()).isEqualTo(new EntryPayload.UserMessage(INTERJECTION, true));
        assertThat(entries.get(8).payload()).isEqualTo(new EntryPayload.AssistantMessage(SECOND_ANSWER,
                new Usage(1, 1)));
    }

    @Test
    void shouldConsumeAllSteersOnceAtTheEndOfTheTurn() {
        AtomicReference<AgentSession> session = new AtomicReference<>();
        scripted.willCallTools(List.of(new ToolCall("c1", "hook", ARGUMENTS)), new Usage(5, 2));
        scripted.willReply(FIRST_ANSWER);
        Kernel kernel = kernel(scripted, BusyPolicy.FOLLOW_UP);
        AgentSession opened = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.set(opened);
        tools.onHook(() -> {
            session.get().send(Message.of(INTERJECTION, BusyPolicy.STEER));
            session.get().send(Message.of(INTERJECTION + "二", BusyPolicy.STEER));
        });

        RunHandle first = opened.send(Message.of(QUESTION));
        executor.runAll();

        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(scripted.requests()).hasSize(2);
        assertThat(scripted.requests().get(1).messages())
                .contains(ModelMessage.user(ModelInputAssembler.withInterjectionSource(INTERJECTION)),
                        ModelMessage.user(ModelInputAssembler.withInterjectionSource(INTERJECTION + "二")));
        List<Entry> entries = opened.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                TOOL_CALL, TOOL_RESULT, MESSAGE_USER, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED);
        assertThat(entries.get(6).payload()).isEqualTo(new EntryPayload.UserMessage(INTERJECTION, true));
        assertThat(entries.get(7).payload()).isEqualTo(new EntryPayload.UserMessage(INTERJECTION + "二", true));
    }

    @Test
    void shouldQueueFollowUpAsANewRunInsteadOfMergingIntoTheCurrentOne() {
        AtomicReference<RunHandle> followed = new AtomicReference<>();
        AtomicReference<AgentSession> session = new AtomicReference<>();
        scripted.willCallTools(List.of(new ToolCall("c1", "hook", ARGUMENTS)), new Usage(5, 2));
        scripted.willReply(FIRST_ANSWER);
        scripted.willReply(SECOND_ANSWER);
        Kernel kernel = kernel(scripted, BusyPolicy.FOLLOW_UP);
        AgentSession opened = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.set(opened);
        tools.onHook(() -> followed.set(session.get().send(Message.of(INTERJECTION, BusyPolicy.FOLLOW_UP))));

        RunHandle first = opened.send(Message.of(QUESTION));
        executor.runAll();

        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(followed.get()).isNotNull();
        assertThat(followed.get().runId()).isNotEqualTo(first.runId());
        assertThat(followed.get().duplicate()).isFalse();
        assertThat(followed.get().outcome().toCompletableFuture().join().text()).isEqualTo(SECOND_ANSWER);
        List<Entry> entries = opened.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                TOOL_CALL, TOOL_RESULT, MESSAGE_ASSISTANT, RUN_FINISHED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                RUN_FINISHED);
        assertThat(entries.get(9).payload()).isEqualTo(new EntryPayload.UserMessage(INTERJECTION, false));
    }

    @Test
    void shouldReturnTheExistingRunWhenTheSameRequestRepeatsWhileBusy() {
        AtomicReference<RunHandle> repeated = new AtomicReference<>();
        AtomicReference<AgentSession> session = new AtomicReference<>();
        scripted.willCallTools(List.of(new ToolCall("c1", "hook", ARGUMENTS)), new Usage(5, 2));
        scripted.willReply(FIRST_ANSWER);
        Kernel kernel = kernel(scripted, BusyPolicy.FOLLOW_UP);
        AgentSession opened = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.set(opened);
        tools.onHook(() -> repeated.set(session.get().send(
                new Message(QUESTION, "req-1", BusyPolicy.FOLLOW_UP))));

        RunHandle first = opened.send(new Message(QUESTION, "req-1", BusyPolicy.FOLLOW_UP));
        executor.runAll();

        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(repeated.get()).isNotNull();
        assertThat(repeated.get().runId()).isEqualTo(first.runId());
        assertThat(repeated.get().duplicate()).isTrue();
        assertThat(opened.entries(FROM_START)).filteredOn(entry -> entry.type() == MESSAGE_USER).hasSize(1);
    }

    @Test
    void shouldStartNormallyWithTheRejectPolicyWhenTheSessionIsIdle() {
        scripted.willReply(FIRST_ANSWER);
        Kernel kernel = kernel(scripted, BusyPolicy.FOLLOW_UP);
        AgentSession opened = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = opened.send(Message.of(QUESTION, BusyPolicy.REJECT));
        executor.runAll();

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(handle.outcome().toCompletableFuture().join().text()).isEqualTo(FIRST_ANSWER);
    }

    @Test
    void shouldStartOneShotRunsRegardlessOfTheAgentDefaultBusyPolicy() {
        scripted.willReply(FIRST_ANSWER);
        Kernel kernel = kernel(scripted, BusyPolicy.BUSY_ONLY);

        RunHandle handle = kernel.start(RunSpec.builder().agent(AGENT_KEY).caller(CALLER).input(QUESTION).build());
        executor.runAll();

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
    }

    @Test
    void shouldRejectWhenTheSessionIsBusyAndThePolicyIsReject() {
        AtomicReference<AdmissionRejectedException> rejected = new AtomicReference<>();
        AtomicReference<AgentSession> session = new AtomicReference<>();
        scripted.willCallTools(List.of(new ToolCall("c1", "hook", ARGUMENTS)), new Usage(5, 2));
        scripted.willReply(FIRST_ANSWER);
        Kernel kernel = kernel(scripted, BusyPolicy.FOLLOW_UP);
        AgentSession opened = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.set(opened);
        tools.onHook(() -> {
            try {
                session.get().send(Message.of(INTERJECTION, BusyPolicy.REJECT));
            } catch (AdmissionRejectedException exception) {
                rejected.set(exception);
            }
        });

        RunHandle first = opened.send(Message.of(QUESTION));
        executor.runAll();

        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(rejected.get()).isNotNull();
        assertThat(rejected.get().reason()).isEqualTo(AdmissionRejectedException.Reason.SESSION_BUSY);
        assertThat(scripted.requests()).hasSize(2);
    }

    @Test
    void shouldOnlyAcceptWhenBusyForTheBusyOnlyPolicy() {
        Kernel kernel = kernel(scripted, BusyPolicy.FOLLOW_UP);
        AgentSession idle = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        assertThatThrownBy(() -> idle.send(Message.of(QUESTION, BusyPolicy.BUSY_ONLY)))
                .isInstanceOfSatisfying(AdmissionRejectedException.class,
                        rejected -> assertThat(rejected.reason())
                                .isEqualTo(AdmissionRejectedException.Reason.SESSION_IDLE));

        AtomicReference<RunHandle> steered = new AtomicReference<>();
        AtomicReference<AgentSession> session = new AtomicReference<>();
        scripted.willCallTools(List.of(new ToolCall("c1", "hook", ARGUMENTS)), new Usage(5, 2));
        scripted.willReply(FIRST_ANSWER);
        AgentSession busy = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.set(busy);
        tools.onHook(() -> steered.set(session.get().send(Message.of(INTERJECTION, BusyPolicy.BUSY_ONLY))));

        RunHandle first = busy.send(Message.of(QUESTION));
        executor.runAll();

        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(steered.get()).isNotNull();
        assertThat(steered.get().runId()).isEqualTo(first.runId());
        assertThat(busy.entries(FROM_START)).filteredOn(entry -> entry.type() == MESSAGE_USER)
                .anyMatch(entry -> entry.payload().equals(new EntryPayload.UserMessage(INTERJECTION, true)));
    }

    @Test
    void shouldUseTheAgentDefaultBusyPolicyWhenTheCallerDoesNotSpecify() {
        AtomicReference<AgentSession> session = new AtomicReference<>();
        scripted.willCallTools(List.of(new ToolCall("c1", "hook", ARGUMENTS)), new Usage(5, 2));
        scripted.willReply(FIRST_ANSWER);
        Kernel kernel = kernel(scripted, BusyPolicy.STEER);
        AgentSession opened = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.set(opened);
        tools.onHook(() -> session.get().send(Message.of(INTERJECTION)));

        RunHandle first = opened.send(Message.of(QUESTION));
        executor.runAll();

        assertThat(first.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(scripted.requests().get(1).messages())
                .contains(ModelMessage.user(ModelInputAssembler.withInterjectionSource(INTERJECTION)));

        Kernel idleOnly = kernel(scripted, BusyPolicy.BUSY_ONLY);
        AgentSession idle = idleOnly.open(SessionSpec.of(AGENT_KEY, CALLER));
        assertThatThrownBy(() -> idle.send(Message.of(QUESTION)))
                .isInstanceOfSatisfying(AdmissionRejectedException.class,
                        rejected -> assertThat(rejected.reason())
                                .isEqualTo(AdmissionRejectedException.Reason.SESSION_IDLE));
    }

    /**
     * 构造一个指定默认繁忙策略的内核。
     *
     * @param model       模型端口
     * @param defaultBusy 智能体的默认繁忙策略
     * @return 内核
     */
    private Kernel kernel(ModelPort model, BusyPolicy defaultBusy) {
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("hook")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .whenBusy(defaultBusy)
                .build();
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
    }
}
