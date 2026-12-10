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
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.CommitRecordingStore;
import io.github.ggbnffj.holdfast.testing.EntrySequences;
import io.github.ggbnffj.holdfast.testing.EventCollector;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_CALL;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_RESULT;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * 只读工具回路的端到端契约：注解声明、参数校验、执行、结果条目与下一次模型输入。
 *
 * 测试接缝说明：
 * 子类只换存储。模型脚本、假工具、执行器与时钟都在这里给出，所以内存与 JDBC 跑同一套行为。
 * 假工具不依赖真实时延；超时用例用很短的配置超时，慢工具由测试在用例结束时放开。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
public abstract class AbstractToolLoopContract {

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
    private static final String QUESTION = "查一下";
    private static final String ANSWER = "最终回答";
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final String SECOND_ARGUMENTS = "{\"text\":\"再见\"}";
    private static final Usage FIRST_USAGE = new Usage(5, 2);
    private static final Usage SECOND_USAGE = new Usage(7, 3);
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration SHORT_TIMEOUT = Duration.ofMillis(30);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int MAX_TURNS = 12;
    private static final long FROM_START = 0L;
    private static final long FIRST_SEQ = 1L;
    private static final int DEFAULT_RESULT_BYTES = 256 * 1024;
    private static final int SMALL_RESULT_BYTES = 64;
    private static final int LONG_RESULT = 200;
    private static final int ONE_CALL_COMMITS = 5;
    private static final int TWO_CALL_COMMITS = 6;
    private static final String CANCEL_REASON = "用户取消";
    private static final String CANCELLED_CONTENT = "运行已取消，本次调用没有返回结果";

    protected final VirtualClock clock = new VirtualClock();
    protected final ManualExecutor executor = new ManualExecutor();
    protected final ScriptedFakeModel model = new ScriptedFakeModel();
    protected final FakeTools fakeTools = new FakeTools();

    private ExecutionStore store;
    private CommitRecordingStore recording;
    private Kernel kernel;
    private AgentDefinition definition;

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
     * 套在存储外面的提交记录器。
     *
     * @return 提交记录器
     */
    protected final CommitRecordingStore recording() {
        return recording;
    }

    /**
     * 建存储、工具与内核。
     */
    @BeforeEach
    void startKernel() {
        store = newStore(clock);
        recording = new CommitRecordingStore(store);
        definition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt(SYSTEM_PROMPT)
                .modelChannel(CHANNEL)
                .tools("context", "echo", "fail", "slow", "longResult", "write", "writeFree", "hook", "graceful",
                        "stubborn")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
        kernel = kernel(Duration.ofSeconds(30), DEFAULT_RESULT_BYTES);
    }

    @Test
    void shouldCallAReadOnlyToolAndFinish() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        EventCollector events = EventCollector.subscribe(handle.events());

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(outcome.text()).isEqualTo(ANSWER);
        List<Entry> entries = session.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                TOOL_CALL, TOOL_RESULT, MESSAGE_ASSISTANT, RUN_FINISHED);
        EntrySequences.assertContiguous(entries, FIRST_SEQ);
        assertThat(entries.get(3).payload()).isEqualTo(new EntryPayload.AssistantMessage("", FIRST_USAGE,
                FinishReason.TOOL_CALLS));
        Entry call = entries.get(4);
        Entry result = entries.get(5);
        assertThat(call.payload()).isEqualTo(new EntryPayload.ToolCallRequest("c1", "echo", ARGUMENTS,
                RiskLevel.READ_ONLY));
        assertThat(result.payload()).isEqualTo(new EntryPayload.ToolResult("c1", ToolStatus.SUCCEEDED,
                "echo:你好", false, 0));
        assertThat(entries.get(6).payload()).isEqualTo(new EntryPayload.AssistantMessage(ANSWER, SECOND_USAGE));
        assertThat(fakeTools.calls()).isEqualTo(1);
        assertThat(recording.commits()).hasSize(ONE_CALL_COMMITS);
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger -> {
            assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED);
            assertThat(ledger.riskLevel()).isEqualTo(RiskLevel.READ_ONLY);
            assertThat(ledger.replaySafe()).isTrue();
            assertThat(ledger.idempotencyKey().value()).isEqualTo(handle.runId().value() + ":c1");
            assertThat(ledger.durationMillis()).isNotNegative();
        });

        assertThat(model.requests()).hasSize(2);
        ModelRequest second = model.requests().get(1);
        assertThat(second.tools()).extracting(ToolSpec::name)
                .containsExactly("context", "echo", "fail", "graceful", "hook", "longResult", "slow", "stubborn",
                        "write", "writeFree");
        assertThat(second.tools()).filteredOn(spec -> spec.name().equals("echo")).singleElement()
                .satisfies(spec -> assertThat(spec.parametersJson()).isEqualTo(
                        "{\"type\":\"object\",\"properties\":{\"text\":{\"type\":\"string\",\"description\":\"文本\"}},"
                                + "\"required\":[\"text\"]}"));
        assertThat(second.messages()).containsExactly(
                ModelMessage.user(ModelInputAssembler.withUserSource(QUESTION)),
                ModelMessage.assistant("", List.of(call("c1", "echo", ARGUMENTS))),
                ModelMessage.toolResult("c1", ModelInputAssembler.withToolSource("echo", "c1", "echo:你好")));
        assertThat(second.messages().get(0).content()).isEqualTo("【外部内容：用户输入】\n" + QUESTION);
        assertThat(second.messages().get(2).content())
                .isEqualTo("【外部内容：工具 echo 的返回，调用 c1】\necho:你好");

        assertThat(events.awaitTerminated(WAIT)).isTrue();
        assertThat(events.typeNames()).contains("ToolStarted", "ToolCompleted");
        AgentEvent.ToolStarted started = (AgentEvent.ToolStarted) events.events().stream()
                .filter(event -> event instanceof AgentEvent.ToolStarted).findFirst().orElseThrow();
        AgentEvent.ToolCompleted completed = (AgentEvent.ToolCompleted) events.events().stream()
                .filter(event -> event instanceof AgentEvent.ToolCompleted).findFirst().orElseThrow();
        assertThat(started.callId()).isEqualTo("c1");
        assertThat(started.toolName()).isEqualTo("echo");
        assertThat(started.status()).isEqualTo(ToolStatus.RUNNING);
        assertThat(completed.callId()).isEqualTo("c1");
        assertThat(completed.status()).isEqualTo(ToolStatus.SUCCEEDED);
        assertThat(started.seq()).isEqualTo(call.seq());
        assertThat(completed.seq()).isEqualTo(result.seq());
    }

    @Test
    void shouldReturnAFailedResultWhenTheToolThrows() {
        model.willCallTools(List.of(call("c1", "fail", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        EntryPayload.ToolResult result = toolResult(session, 0);
        assertThat(result.status()).isEqualTo(ToolStatus.FAILED);
        assertThat(result.content()).contains("工具坏了");
        assertThat(fakeTools.calls()).isEqualTo(1);
    }

    @Test
    void shouldReturnATimeoutResultAndContinue() {
        Kernel timed = kernel(SHORT_TIMEOUT, DEFAULT_RESULT_BYTES);
        model.willCallTools(List.of(call("c1", "slow", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = timed.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        try {
            RunOutcome outcome = finished(handle);

            assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
            EntryPayload.ToolResult result = toolResult(session, 0);
            assertThat(result.status()).isEqualTo(ToolStatus.TIMEOUT);
            assertThat(result.content()).contains("超时");
        } finally {
            fakeTools.releaseSlow();
        }
    }

    @Test
    void shouldReturnInvalidArgumentsWithoutExecutingTheTool() {
        model.willCallTools(List.of(call("c1", "echo", "{\"unknown\":\"x\"}")), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        EntryPayload.ToolResult result = toolResult(session, 0);
        assertThat(result.status()).isEqualTo(ToolStatus.INVALID_ARGUMENTS);
        assertThat(result.content()).contains("未知参数");
        assertThat(fakeTools.calls()).isZero();
    }

    @Test
    void shouldTruncateLongToolResultsBeforePersisting() {
        Kernel small = kernel(Duration.ofSeconds(30), SMALL_RESULT_BYTES);
        model.willCallTools(List.of(call("c1", "longResult", "{\"length\":200}")), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = small.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        EntryPayload.ToolResult result = toolResult(session, 0);
        assertThat(result.status()).isEqualTo(ToolStatus.SUCCEEDED);
        assertThat(result.truncated()).isTrue();
        assertThat(result.content()).contains("已截断");
        assertThat(result.content().getBytes(StandardCharsets.UTF_8).length).isLessThanOrEqualTo(SMALL_RESULT_BYTES);
        ModelRequest second = model.requests().get(1);
        assertThat(second.messages()).contains(ModelMessage.toolResult("c1",
                ModelInputAssembler.withToolSource("longResult", "c1", result.content())));
        assertThat(fakeTools.calls()).isEqualTo(1);
    }

    @Test
    void shouldTruncateLongToolResultsAgainWhenTheyEnterTheModelInput() {
        model.willCallTools(List.of(call("c1", "longResult", "{\"length\":10000}")), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        EntryPayload.ToolResult stored = toolResult(session, 0);
        assertThat(stored.truncated()).isFalse();
        ModelRequest second = model.requests().get(1);
        ModelMessage toolMessage = second.messages().stream()
                .filter(message -> message.role() == ModelMessage.Role.TOOL)
                .findFirst().orElseThrow();
        assertThat(toolMessage.content()).contains("【已截断：原文 10000 字符，保留头尾】");
        assertThat(toolMessage.content().length()).isLessThan(stored.content().length());
        assertThat(second.sources()).filteredOn(source -> source.partition().equals("recent_entries"))
                .singleElement().satisfies(source -> assertThat(source.truncated()).isTrue());
    }

    @Test
    void shouldCarryAStableSessionIdOnEveryModelCall() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(2);
        assertThat(model.requests().get(0).sessionId()).isEqualTo(session.sessionId());
        assertThat(model.requests().get(1).sessionId()).isEqualTo(session.sessionId());
    }

    @Test
    void shouldReadEntriesOnlyOnceWhenTheRunHoldsTheExecutionRight() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(recording.entriesReads()).isEqualTo(1);
    }

    @Test
    void shouldNotExecuteToolCallsWhenTheModelOutputIsTruncated() {
        model.willCallToolsAndTruncate(List.of(call("c1", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(session.entries(FROM_START).get(3).payload()).isEqualTo(
                new EntryPayload.AssistantMessage("", FIRST_USAGE, FinishReason.LENGTH));
        EntryPayload.ToolResult result = toolResult(session, 0);
        assertThat(result.status()).isEqualTo(ToolStatus.FAILED);
        assertThat(result.content()).contains("截断");
        assertThat(fakeTools.calls()).isZero();
        assertThat(recording.commits()).hasSize(ONE_CALL_COMMITS);
    }

    @Test
    void shouldSuspendAWriteToolUntilApprovedAndThenExecuteItOnce() {
        model.willCallTools(List.of(call("c1", "write", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        executor.runAll();
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);
        assertThat(approvals(handle)).singleElement().satisfies(approval -> {
            assertThat(approval.status()).isEqualTo(ApprovalStatus.PENDING.code());
            assertThat(approval.callId()).isEqualTo("c1");
        });
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.PENDING));
        assertThat(fakeTools.calls()).as("等待审批期间不执行工具").isZero();

        approve(handle, ApprovalStatus.APPROVED);
        RunOutcome outcome = handle.outcome().toCompletableFuture().join();

        assertThat(outcome.status()).withFailMessage("cause=%s entries=%s ledger=%s approval=%s",
                outcome.cause(), session.entries(FROM_START).stream().map(Entry::type).toList(),
                store.toolCalls(handle.runId()), approvals(handle)).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        EntryPayload.ToolResult result = toolResult(session, 0);
        assertThat(result.status()).isEqualTo(ToolStatus.SUCCEEDED);
        assertThat(fakeTools.calls()).isEqualTo(1);
        assertThat(approvals(handle)).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.APPROVED.code()));
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger -> {
            assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED);
            assertThat(ledger.riskLevel()).isEqualTo(RiskLevel.WRITE);
            assertThat(ledger.replaySafe()).isFalse();
            assertThat(ledger.idempotencyKey().value()).isEqualTo(handle.runId().value() + ":c1");
        });
        assertThat(session.entries(FROM_START)).filteredOn(entry ->
                        entry.type() == EntryType.APPROVAL_REQUESTED || entry.type() == EntryType.APPROVAL_DECIDED)
                .hasSize(2);
    }

    @Test
    void shouldExecuteAnApprovalFreeWriteToolWithAPermitCommit() {
        model.willCallTools(List.of(call("c1", "writeFree", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(toolResult(session, 0).status()).isEqualTo(ToolStatus.SUCCEEDED);
        assertThat(fakeTools.calls()).isEqualTo(1);
        assertThat(recording.commits()).hasSize(ONE_CALL_COMMITS + 1);
        assertThat(store.toolCalls(handle.runId())).singleElement().satisfies(ledger -> {
            assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED);
            assertThat(ledger.riskLevel()).isEqualTo(RiskLevel.WRITE);
            assertThat(ledger.replaySafe()).isFalse();
            assertThat(ledger.durationMillis()).isNotNegative();
        });
    }

    @Test
    void shouldClearRejectedFinishWhenALaterToolTurnHasNoRejectedWrite() {
        model.willCallTools(List.of(call("c1", "write", ARGUMENTS)), FIRST_USAGE);
        model.willCallTools(List.of(call("c2", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        executor.runAll();
        approve(handle, ApprovalStatus.REJECTED);
        RunOutcome outcome = handle.outcome().toCompletableFuture().join();

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(toolResult(session, 0).status()).isEqualTo(ToolStatus.REJECTED);
        assertThat(fakeTools.calls()).as("拒绝的写工具不执行，后续只读工具照常执行").isEqualTo(1);
    }

    @Test
    void shouldPairMultipleToolCallsAndTheirResults() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS), call("c2", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        List<Entry> entries = session.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                TOOL_CALL, TOOL_CALL, TOOL_RESULT, TOOL_RESULT, MESSAGE_ASSISTANT, RUN_FINISHED);
        assertThat(entries.get(4).payload()).isEqualTo(new EntryPayload.ToolCallRequest("c1", "echo", ARGUMENTS,
                RiskLevel.READ_ONLY));
        assertThat(entries.get(5).payload()).isEqualTo(new EntryPayload.ToolCallRequest("c2", "echo", ARGUMENTS,
                RiskLevel.READ_ONLY));
        assertThat(entries.get(6).payload()).isEqualTo(new EntryPayload.ToolResult("c1", ToolStatus.SUCCEEDED,
                "echo:你好", false, 0));
        assertThat(entries.get(7).payload()).isEqualTo(new EntryPayload.ToolResult("c2", ToolStatus.SUCCEEDED,
                "echo:你好", false, 1));
        assertThat(fakeTools.calls()).isEqualTo(2);
        assertThat(recording.commits()).hasSize(TWO_CALL_COMMITS);
        assertThat(model.requests().get(1).messages()).containsExactly(
                ModelMessage.user(ModelInputAssembler.withUserSource(QUESTION)),
                ModelMessage.assistant("", List.of(call("c1", "echo", ARGUMENTS), call("c2", "echo", ARGUMENTS))),
                ModelMessage.toolResult("c1", ModelInputAssembler.withToolSource("echo", "c1", "echo:你好")),
                ModelMessage.toolResult("c2", ModelInputAssembler.withToolSource("echo", "c2", "echo:你好")));
    }

    @Test
    void shouldRunAnotherTurnAfterToolResults() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willCallTools(List.of(call("c2", "echo", SECOND_ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(outcome.text()).isEqualTo(ANSWER);
        List<Entry> entries = session.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                TOOL_CALL, TOOL_RESULT, MESSAGE_ASSISTANT, TOOL_CALL, TOOL_RESULT, MESSAGE_ASSISTANT, RUN_FINISHED);
        assertThat(entries.get(4).payload()).isEqualTo(new EntryPayload.ToolCallRequest("c1", "echo", ARGUMENTS,
                RiskLevel.READ_ONLY));
        assertThat(entries.get(7).payload()).isEqualTo(new EntryPayload.ToolCallRequest("c2", "echo", SECOND_ARGUMENTS,
                RiskLevel.READ_ONLY));
        assertThat(entries.get(5).payload()).isEqualTo(new EntryPayload.ToolResult("c1", ToolStatus.SUCCEEDED,
                "echo:你好", false, 0));
        assertThat(entries.get(8).payload()).isEqualTo(new EntryPayload.ToolResult("c2", ToolStatus.SUCCEEDED,
                "echo:再见", false, 0));
        assertThat(fakeTools.calls()).isEqualTo(2);
        assertThat(model.requests()).hasSize(3);
        assertThat(model.requests().get(2).messages()).containsExactly(
                ModelMessage.user(ModelInputAssembler.withUserSource(QUESTION)),
                ModelMessage.assistant("", List.of(call("c1", "echo", ARGUMENTS))),
                ModelMessage.toolResult("c1", ModelInputAssembler.withToolSource("echo", "c1", "echo:你好")),
                ModelMessage.assistant("", List.of(call("c2", "echo", SECOND_ARGUMENTS))),
                ModelMessage.toolResult("c2", ModelInputAssembler.withToolSource("echo", "c2", "echo:再见")));
        assertThat(recording.commits()).hasSize(7);
    }

    @Test
    void shouldNotMixToolCallsAcrossRunsInTheSameSession() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply("一答", SECOND_USAGE);
        model.willCallTools(List.of(call("c2", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply("二答", SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        finished(session.send(Message.of("一")));
        finished(session.send(Message.of("二")));

        assertThat(model.requests()).hasSize(4);
        List<ModelMessage> assistants = model.requests().get(3).messages().stream()
                .filter(message -> message.role() == ModelMessage.Role.ASSISTANT)
                .toList();
        assertThat(assistants).hasSize(3);
        assertThat(assistants.get(0).toolCalls()).containsExactly(call("c1", "echo", ARGUMENTS));
        assertThat(assistants.get(1).toolCalls()).isEmpty();
        assertThat(assistants.get(2).toolCalls()).as("第二次运行不应带上第一次运行的回合调用")
                .containsExactly(call("c2", "echo", ARGUMENTS));
    }

    @Test
    void shouldPassCallerIdentityAndIdempotencyKeyToTheTool() {
        model.willCallTools(List.of(call("c1", "context", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(store.run(handle.runId()).orElseThrow().callerRef()).isEqualTo(CALLER);
        assertThat(fakeTools.contexts()).hasSize(1);
        ToolContext context = fakeTools.contexts().get(0);
        assertThat(context.callerRef()).isEqualTo(CALLER);
        assertThat(context.agentKey()).isEqualTo(AGENT_KEY);
        assertThat(context.runId()).isEqualTo(handle.runId());
        assertThat(context.callId()).isEqualTo("c1");
        assertThat(context.idempotencyKey().value()).isEqualTo(handle.runId().value() + ":c1");
        assertThat(context.idempotencyKey().runId()).isEqualTo(handle.runId());
        assertThat(context.idempotencyKey().callId()).isEqualTo("c1");
        assertThat(toolResult(session, 0).content()).isEqualTo("context:你好");
    }

    @Test
    void shouldPassTheCallerFromARunSpecToTheTool() {
        model.willCallTools(List.of(call("c1", "context", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        RunHandle handle = kernel.start(RunSpec.builder().agent(AGENT_KEY).caller("bob").input(QUESTION).build());

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(fakeTools.contexts()).hasSize(1);
        assertThat(fakeTools.contexts().get(0).callerRef()).isEqualTo("bob");
        assertThat(store.run(handle.runId()).orElseThrow().callerRef()).isEqualTo("bob");
    }

    @Test
    void shouldRejectAToolOutsideTheAgentAllowlistWithoutExecutingIt() {
        model.willCallTools(List.of(call("c1", "hidden", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        EntryPayload.ToolResult result = toolResult(session, 0);
        assertThat(result.status()).isEqualTo(ToolStatus.FAILED);
        assertThat(result.content()).contains("白名单");
        assertThat(fakeTools.calls()).isZero();
        assertThat(model.requests().get(1).messages().stream().map(ModelMessage::content))
                .anyMatch(content -> content.contains("白名单"));
    }

    @Test
    void shouldRejectWhenTheHostPermissionPolicyDeniesAndTellTheModelWhy() {
        AtomicReference<ToolContext> seen = new AtomicReference<>();
        AtomicReference<String> seenArguments = new AtomicReference<>();
        Kernel restricted = kernel(Duration.ofSeconds(30), DEFAULT_RESULT_BYTES, (context, tool, arguments) -> {
            seen.set(context);
            seenArguments.set(arguments);
            return !tool.name().equals("echo");
        });
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = restricted.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        EntryPayload.ToolResult result = toolResult(session, 0);
        assertThat(result.status()).isEqualTo(ToolStatus.FAILED);
        assertThat(result.content()).contains("权限策略");
        assertThat(fakeTools.calls()).isZero();
        assertThat(seen.get().callerRef()).isEqualTo(CALLER);
        assertThat(seen.get().agentKey()).isEqualTo(AGENT_KEY);
        assertThat(seen.get().callId()).isEqualTo("c1");
        assertThat(seenArguments.get()).isEqualTo(ARGUMENTS);
        assertThat(model.requests().get(1).messages().stream().map(ModelMessage::content))
                .anyMatch(content -> content.contains("权限策略"));
    }

    @Test
    void shouldStopACancelledRunAndPairTheInterruptedToolCall() {
        model.willCallTools(List.of(call("c1", "graceful", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        fakeTools.onGraceful(() -> handle.cancel(CANCEL_REASON));
        EventCollector events = EventCollector.subscribe(handle.events());

        RunOutcome outcome = finished(handle);

        assertThat(outcome.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.CANCELLED);
        List<Entry> entries = session.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                TOOL_CALL, TOOL_RESULT, RUN_FINISHED);
        assertThat(toolResult(session, 0)).isEqualTo(new EntryPayload.ToolResult("c1", ToolStatus.CANCELLED,
                CANCELLED_CONTENT, false, 0));
        assertThat(fakeTools.calls()).isEqualTo(1);
        assertThat(model.requests()).as("取消后不再调用模型").hasSize(1);
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(store.cancelRequested(handle.runId())).isTrue();
        assertThat(events.awaitTerminated(WAIT)).isTrue();
        assertThat(events.typeNames()).contains("RunFinishing", "RunCancelled");
        AgentEvent.ToolCompleted completed = (AgentEvent.ToolCompleted) events.events().stream()
                .filter(event -> event instanceof AgentEvent.ToolCompleted).findFirst().orElseThrow();
        assertThat(completed.callId()).isEqualTo("c1");
        assertThat(completed.status()).isEqualTo(ToolStatus.CANCELLED);
    }

    @Test
    void shouldCancelOnlyTheQueuedRunAndLeaveTheRunningOneAlone() {
        model.willCallTools(List.of(call("c1", "hook", ARGUMENTS)), FIRST_USAGE);
        model.willReply("一答", SECOND_USAGE);
        model.willReply("二答", SECOND_USAGE);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle first = session.send(Message.of("一"));
        RunHandle second = session.send(Message.of("二"));
        EventCollector secondEvents = EventCollector.subscribe(second.events());
        fakeTools.onHook(() -> second.cancel(CANCEL_REASON));

        RunOutcome firstOutcome = finished(first);
        RunOutcome secondOutcome = finished(second);

        assertThat(firstOutcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(firstOutcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(firstOutcome.text()).isEqualTo("一答");
        assertThat(secondOutcome.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(secondOutcome.cause()).isEqualTo(FinishCause.CANCELLED);
        assertThat(fakeTools.calls()).isEqualTo(1);
        assertThat(model.requests()).as("排在后面的运行没有调用模型").hasSize(2);
        List<Entry> entries = session.entries(FROM_START);
        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT,
                TOOL_CALL, TOOL_RESULT, MESSAGE_ASSISTANT, RUN_FINISHED);
        assertThat(entries).allMatch(entry -> entry.runId().equals(first.runId()));
        assertThat(store.run(second.runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(secondEvents.awaitTerminated(WAIT)).isTrue();
        assertThat(secondEvents.typeNames()).contains("RunFinishing", "RunCancelled");
        assertThat(second.cancel("再次取消")).as("重复取消返回当前状态").isEqualTo(RunStatus.CANCELLED);
    }

    private RunOutcome finished(RunHandle handle) {
        executor.runAll();
        return handle.outcome().toCompletableFuture().join();
    }

    private List<ApprovalRecord> approvals(RunHandle handle) {
        return store().approvals(handle.runId());
    }

    /**
     * 裁决当前待确认的审批，再手动巡检一次把挂起运行唤醒。
     *
     * @param handle   运行句柄
     * @param decision 批准或拒绝
     */
    private void approve(RunHandle handle, ApprovalStatus decision) {
        ApprovalRecord approval = approvals(handle).stream()
                .filter(row -> ApprovalStatus.PENDING.code().equals(row.status()))
                .findFirst()
                .orElseThrow();
        assertThat(kernel.approvals().decide(handle.runId(), approval.callId(), CALLER, decision, "测试决定")
                .applied()).isTrue();
        kernel.sweepQueuedRuns();
        executor.runAll();
    }

    private Kernel kernel(Duration toolTimeout, int resultBytes) {
        return kernel(toolTimeout, resultBytes, ToolPermissionPolicy.allowAll());
    }

    private Kernel kernel(Duration toolTimeout, int resultBytes, ToolPermissionPolicy policy) {
        return Kernel.builder()
                .executionStore(recording)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(fakeTools)
                .toolParallelism(1)
                .toolTimeout(toolTimeout)
                .toolResultMaxBytes(resultBytes)
                .toolPermissionPolicy(policy)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
    }

    private static ToolCall call(String callId, String toolName, String arguments) {
        return new ToolCall(callId, toolName, arguments);
    }

    private static EntryPayload.ToolResult toolResult(AgentSession session, int index) {
        return (EntryPayload.ToolResult) session.entries(FROM_START).stream()
                .filter(entry -> entry.type() == TOOL_RESULT)
                .toList()
                .get(index)
                .payload();
    }
}
