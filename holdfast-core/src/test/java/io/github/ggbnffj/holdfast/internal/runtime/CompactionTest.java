package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 压缩两档的端到端契约：回合末阻塞档、上下文超长后的溢出档、摘要用量与检查顺序。
 *
 * 测试接缝说明：
 * 上下文窗口按渠道配置，用例把它压到很小，让一次工具回合之后的估算规模超过阈值，从而在脚本里
 * 排一次摘要回复。摘要调用与正常回合共用同一个模型端口，所以脚本顺序就是调用顺序。
 * 用量里的输入 token 记为零，避免锚点校准改变用例依赖的字符与 token 比例。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class CompactionTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "你好";
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final String ANSWER = "答";
    private static final String SUMMARY = "短期摘要";
    private static final String SUMMARY_ONE = "摘要一";
    private static final String SUMMARY_TWO = "摘要二";
    private static final String OLD_QUESTION = "旧问题";
    private static final String OLD_ANSWER = "旧回答";
    private static final String LONG_OLD_ANSWER = OLD_ANSWER.repeat(30);
    private static final String SECOND_QUESTION = "第二轮的问题";
    private static final String BIG_QUESTION = "长".repeat(200);
    private static final int CONTEXT_WINDOW = 100;
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final Usage SMALL_USAGE = new Usage(0, 1);

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor executor = new ManualExecutor();
    private final ScriptedFakeModel model = new ScriptedFakeModel();
    private final FakeTools tools = new FakeTools();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    @Test
    void shouldCompactBeforeTheNextRequestWhenTheEstimateExceedsTheWindow() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), SMALL_USAGE);
        model.willReply(SUMMARY, SMALL_USAGE);
        model.willReply(ANSWER, SMALL_USAGE);
        Kernel kernel = kernel(budget());
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome outcome = finished(session.send(Message.of(QUESTION)));

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(outcome.usage()).isEqualTo(new Usage(0, 3));
        assertThat(model.requests()).hasSize(3);
        ModelRequest summaryRequest = model.requests().get(1);
        assertThat(summaryRequest.tools()).isEmpty();
        assertThat(summaryRequest.messages())
                .anyMatch(message -> message.content().contains(QUESTION));
        assertThat(model.requests().get(2).messages().get(0).content())
                .isEqualTo(ModelInputAssembler.withSummarySource(SUMMARY));

        List<Entry> entries = session.entries(0L);
        List<Entry> summaries = summaries(entries);
        assertThat(summaries).hasSize(1);
        EntryPayload.SummaryCompaction payload =
                (EntryPayload.SummaryCompaction) summaries.get(0).payload();
        assertThat(payload.text()).isEqualTo(SUMMARY);
        assertThat(payload.sizeBefore()).isPositive();
        assertThat(payload.usage()).isEqualTo(SMALL_USAGE);
        assertThat(payload.firstRetainedSeq()).isEqualTo(firstAssistantSeq(entries));
        assertThat(entries).filteredOn(entry -> entry.type() == EntryType.MESSAGE_USER)
                .anyMatch(entry -> ((EntryPayload.UserMessage) entry.payload()).text().equals(QUESTION));
    }

    @Test
    void shouldNotSendTheNextRequestWhenBlockingCompactionFails() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), SMALL_USAGE);
        model.willFail(ModelErrorCategory.TIMEOUT);
        Kernel kernel = kernel(budget());
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome outcome = finished(session.send(Message.of(QUESTION)));

        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.CALL_FAILED);
        assertThat(model.requests()).hasSize(2);
        assertThat(summaries(session.entries(0L))).isEmpty();
    }

    @Test
    void shouldCompactAndRetryOnceWhenTheModelReportsContextOverflow() {
        model.willReply(LONG_OLD_ANSWER, SMALL_USAGE);
        model.willFail(ModelErrorCategory.CONTEXT_OVERFLOW);
        model.willReply(SUMMARY, SMALL_USAGE);
        model.willReply(ANSWER, SMALL_USAGE);
        Kernel kernel = kernel(budget());
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome first = finished(session.send(Message.of(OLD_QUESTION)));
        RunOutcome second = finished(session.send(Message.of(SECOND_QUESTION)));

        assertThat(first.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(second.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(second.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(second.usage()).isEqualTo(new Usage(0, 2));
        assertThat(model.requests()).hasSize(4);
        assertThat(model.requests().get(2).tools()).isEmpty();
        assertThat(model.requests().get(3).messages().get(0).content())
                .isEqualTo(ModelInputAssembler.withSummarySource(SUMMARY));

        List<Entry> entries = session.entries(0L);
        List<Entry> summaries = summaries(entries);
        assertThat(summaries).hasSize(1);
        EntryPayload.SummaryCompaction payload =
                (EntryPayload.SummaryCompaction) summaries.get(0).payload();
        assertThat(payload.firstRetainedSeq()).isEqualTo(lastUserSeq(entries));
    }

    @Test
    void shouldFailWithoutASecondRetryWhenTheCompactedRequestStillOverflows() {
        model.willReply(LONG_OLD_ANSWER, SMALL_USAGE);
        model.willFail(ModelErrorCategory.CONTEXT_OVERFLOW);
        model.willReply(SUMMARY, SMALL_USAGE);
        model.willFail(ModelErrorCategory.CONTEXT_OVERFLOW);
        Kernel kernel = kernel(budget());
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        finished(session.send(Message.of(OLD_QUESTION)));
        RunOutcome second = finished(session.send(Message.of(SECOND_QUESTION)));

        assertThat(second.status()).isEqualTo(RunStatus.FAILED);
        assertThat(second.cause()).isEqualTo(FinishCause.CALL_FAILED);
        assertThat(model.requests()).hasSize(4);
        assertThat(summaries(session.entries(0L))).hasSize(1);
    }

    @Test
    void shouldGenerateTwoSummariesWhenTheLastUserSegmentExceedsTheRetentionBudget() {
        model.willReply(OLD_ANSWER, SMALL_USAGE);
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), SMALL_USAGE);
        model.willReply(SUMMARY_ONE, SMALL_USAGE);
        model.willReply(SUMMARY_TWO, SMALL_USAGE);
        model.willReply(ANSWER, SMALL_USAGE);
        Kernel kernel = kernel(budget());
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        finished(session.send(Message.of(OLD_QUESTION)));
        RunOutcome outcome = finished(session.send(Message.of(BIG_QUESTION)));

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(outcome.usage()).isEqualTo(new Usage(0, 4));
        assertThat(model.requests()).hasSize(5);
        assertThat(model.requests().get(3).messages())
                .anyMatch(message -> message.content().contains(SUMMARY_ONE));
        assertThat(model.requests().get(4).messages().get(0).content())
                .isEqualTo(ModelInputAssembler.withSummarySource(SUMMARY_TWO));

        List<Entry> entries = session.entries(0L);
        List<Entry> summaries = summaries(entries);
        assertThat(summaries).hasSize(2);
        assertThat(((EntryPayload.SummaryCompaction) summaries.get(0).payload()).firstRetainedSeq())
                .isEqualTo(lastUserSeq(entries));
        assertThat(((EntryPayload.SummaryCompaction) summaries.get(1).payload()).firstRetainedSeq())
                .isEqualTo(firstAssistantAfterLastUser(entries));
    }

    @Test
    void shouldFillTheCompactionItemBeforeTheBudgetCheck() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), SMALL_USAGE);
        model.willReply(SUMMARY, SMALL_USAGE);
        Kernel kernel = kernel(new Budget(1, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome outcome = finished(session.send(Message.of(QUESTION)));

        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
        assertThat(model.requests()).hasSize(2);
        List<Entry> entries = session.entries(0L);
        assertThat(summaries(entries)).hasSize(1);
        assertThat(entries.get(entries.size() - 1).type()).isEqualTo(EntryType.RUN_FINISHED);
    }

    @Test
    void shouldContinueRepeatedCompactionFromTheLastRetentionBoundary() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), SMALL_USAGE);
        model.willReply(SUMMARY_ONE, SMALL_USAGE);
        model.willReply(ANSWER, SMALL_USAGE);
        model.willCallTools(List.of(call("c2", "echo", ARGUMENTS)), SMALL_USAGE);
        model.willReply(SUMMARY_TWO, SMALL_USAGE);
        model.willReply(ANSWER, SMALL_USAGE);
        Kernel kernel = kernel(budget());
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome first = finished(session.send(Message.of(QUESTION)));
        RunOutcome second = finished(session.send(Message.of(SECOND_QUESTION)));

        assertThat(first.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(second.cause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(model.requests()).hasSize(6);
        assertThat(model.requests().get(4).messages())
                .anyMatch(message -> message.content().contains(SUMMARY_ONE));
        List<Entry> summaries = summaries(session.entries(0L));
        assertThat(summaries).hasSize(2);
        long firstBoundary = ((EntryPayload.SummaryCompaction) summaries.get(0).payload()).firstRetainedSeq();
        long secondBoundary = ((EntryPayload.SummaryCompaction) summaries.get(1).payload()).firstRetainedSeq();
        assertThat(secondBoundary).isGreaterThan(firstBoundary);
    }

    @Test
    void shouldCompactBeforeTheNoProgressCheck() {
        model.willCallTools(List.of(call("c1", "fail", ARGUMENTS)), SMALL_USAGE);
        model.willReply(SUMMARY, SMALL_USAGE);
        Kernel kernel = builder(budget(), 1, 200).build();
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunOutcome outcome = finished(session.send(Message.of(QUESTION)));

        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
        assertThat(outcome.cause()).isEqualTo(FinishCause.NO_PROGRESS);
        assertThat(model.requests()).hasSize(2);
        assertThat(summaries(session.entries(0L))).hasSize(1);
    }

    @Test
    void shouldRejectANonPositiveContextWindow() {
        assertThatThrownBy(() -> Kernel.builder().contextWindow(CHANNEL, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldRejectAContextWindowForAnUnregisteredChannel() {
        Kernel.Builder builder = builder(budget()).contextWindow("other", CONTEXT_WINDOW);

        assertThatThrownBy(builder::build).isInstanceOf(IllegalStateException.class);
    }

    /**
     * 造一个内核，上下文窗口固定，预算由用例给出。
     *
     * @param budget 预算
     * @return 内核
     */
    private Kernel kernel(Budget budget) {
        return builder(budget).build();
    }

    /**
     * 造一个配置好的构建器，上下文窗口固定。
     *
     * @param budget 预算
     * @return 构建器
     */
    private Kernel.Builder builder(Budget budget) {
        return builder(budget, AgentDefinition.DEFAULT_NO_PROGRESS_TURNS, CONTEXT_WINDOW);
    }

    /**
     * 造一个配置好的构建器，上下文窗口与无进展阈值固定。
     *
     * @param budget          预算
     * @param noProgressTurns 无进展阈值
     * @param contextWindow   上下文窗口
     * @return 构建器
     */
    private Kernel.Builder builder(Budget budget, int noProgressTurns, int contextWindow) {
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("echo", "fail")
                .budget(budget)
                .noProgressTurns(noProgressTurns)
                .build();
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, model)
                .contextWindow(CHANNEL, contextWindow)
                .agent(definition);
    }

    /**
     * 一套默认预算。
     *
     * @return 预算
     */
    private static Budget budget() {
        return new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK);
    }

    /**
     * 跑完执行器里的任务，等运行收尾。
     *
     * @param handle 运行句柄
     * @return 最终结果
     */
    private RunOutcome finished(RunHandle handle) {
        executor.runAll();
        return handle.outcome().toCompletableFuture().join();
    }

    /**
     * 取出全部摘要条目。
     *
     * @param entries 会话条目
     * @return 摘要条目
     */
    private static List<Entry> summaries(List<Entry> entries) {
        return entries.stream().filter(entry -> entry.type() == EntryType.SUMMARY_COMPACTION).toList();
    }

    /**
     * 第一条助手条目的顺序号。
     *
     * @param entries 会话条目
     * @return 顺序号
     */
    private static long firstAssistantSeq(List<Entry> entries) {
        return entries.stream().filter(entry -> entry.type() == EntryType.MESSAGE_ASSISTANT)
                .findFirst().orElseThrow().seq();
    }

    /**
     * 最后一条用户条目的顺序号。
     *
     * @param entries 会话条目
     * @return 顺序号
     */
    private static long lastUserSeq(List<Entry> entries) {
        long seq = 0L;
        for (Entry entry : entries) {
            if (entry.type() == EntryType.MESSAGE_USER) {
                seq = entry.seq();
            }
        }
        return seq;
    }

    /**
     * 最后一条用户条目之后的第一条助手条目的顺序号。
     *
     * @param entries 会话条目
     * @return 顺序号
     */
    private static long firstAssistantAfterLastUser(List<Entry> entries) {
        long lastUser = lastUserSeq(entries);
        return entries.stream()
                .filter(entry -> entry.type() == EntryType.MESSAGE_ASSISTANT && entry.seq() > lastUser)
                .findFirst().orElseThrow().seq();
    }

    /**
     * 造一个工具调用。
     *
     * @param callId    调用标识
     * @param toolName  工具名
     * @param arguments 参数
     * @return 工具调用
     */
    private static ToolCall call(String callId, String toolName, String arguments) {
        return new ToolCall(callId, toolName, arguments);
    }
}
