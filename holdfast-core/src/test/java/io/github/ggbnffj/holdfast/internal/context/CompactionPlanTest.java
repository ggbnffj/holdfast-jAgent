package io.github.ggbnffj.holdfast.internal.context;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 压缩切点的规划规则：切在消息边界、不拆工具配对、大段用户消息生成两份摘要、重复压缩接着上次的边界。
 *
 * 测试接缝说明：
 * 规划器只做纯计算，不调用模型，所以这里直接列出条目并给出保留预算，核对切点与摘要段。
 * 摘要调用与运行集成在运行层的压缩用例里验证。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class CompactionPlanTest {

    private static final SessionId SESSION = new SessionId("s1");
    private static final RunId RUN = new RunId("r1");
    private static final String PERSONA = "你是助理。";
    private static final long TOKEN_BUDGET = 10000L;
    private static final int MAX_TURNS = 5;
    private static final int MAX_TOOL_CALLS = 5;
    private static final Usage SUMMARY_USAGE = new Usage(20, 10);

    @Test
    void shouldCutAtAMessageBoundaryAndKeepToolPairsWhole() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage("问题一")),
                entry(2L, 1, new EntryPayload.AssistantMessage("", Usage.NONE)),
                entry(3L, 1, new EntryPayload.ToolCallRequest("c1", "echo", "{}", RiskLevel.READ_ONLY)),
                entry(4L, 1, new EntryPayload.ToolResult("c1", ToolStatus.SUCCEEDED, "结果", false)),
                entry(5L, 2, new EntryPayload.AssistantMessage("回答一", Usage.NONE)),
                entry(6L, 3, new EntryPayload.UserMessage("问题二")),
                entry(7L, 3, new EntryPayload.AssistantMessage("回答二", Usage.NONE)));

        CompactionPlan plan = assembler.planCompaction(definition(), SESSION, entries, List.of(), 12);

        assertThat(plan.sizeBefore()).isGreaterThan(0);
        assertThat(plan.segments()).singleElement().satisfies(segment -> {
            assertThat(segment.firstRetainedSeq()).isEqualTo(5L);
            assertThat(segment.messages()).extracting(ModelMessage::role)
                    .containsExactly(ModelMessage.Role.USER, ModelMessage.Role.ASSISTANT, ModelMessage.Role.TOOL);
            assertThat(segment.messages().get(1).toolCalls())
                    .containsExactly(new ToolCall("c1", "echo", "{}"));
            assertThat(segment.messages().get(2).toolCallId()).isEqualTo("c1");
        });
        assertThat(plan.segments().get(0).messages())
                .noneMatch(message -> message.content().contains("问题二"));
    }

    @Test
    void shouldGenerateTwoSummariesWhenTheLastUserSegmentExceedsTheRetentionBudget() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        String big = "长".repeat(100);
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage("旧问题")),
                entry(2L, 1, new EntryPayload.AssistantMessage("旧回答", Usage.NONE)),
                entry(3L, 2, new EntryPayload.UserMessage(big)),
                entry(4L, 2, new EntryPayload.AssistantMessage("新回答", Usage.NONE)));

        CompactionPlan plan = assembler.planCompaction(definition(), SESSION, entries, List.of(), 10);

        assertThat(plan.segments()).hasSize(2);
        assertThat(plan.segments().get(0).firstRetainedSeq()).isEqualTo(3L);
        assertThat(plan.segments().get(0).messages())
                .extracting(ModelMessage::content)
                .containsExactly(ModelInputAssembler.withUserSource("旧问题"), "旧回答");
        assertThat(plan.segments().get(1).firstRetainedSeq()).isEqualTo(4L);
        assertThat(plan.segments().get(1).messages()).singleElement()
                .satisfies(message -> assertThat(message.content()).contains(big));
    }

    @Test
    void shouldContinueFromTheLatestRetentionBoundaryAndCarryThePreviousSummary() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage("更早的问题")),
                entry(2L, 0, new EntryPayload.SummaryCompaction("第一次摘要", 3L, 120, SUMMARY_USAGE)),
                entry(3L, 2, new EntryPayload.UserMessage("新问题")),
                entry(4L, 2, new EntryPayload.AssistantMessage("新回答", Usage.NONE)));

        CompactionPlan plan = assembler.planCompaction(definition(), SESSION, entries, List.of(), 2);

        assertThat(plan.previousSummary()).isEqualTo("第一次摘要");
        assertThat(plan.segments()).singleElement().satisfies(segment -> {
            assertThat(segment.firstRetainedSeq()).isEqualTo(4L);
            assertThat(segment.messages()).extracting(ModelMessage::content)
                    .containsExactly(ModelInputAssembler.withUserSource("新问题"));
        });
        assertThat(plan.segments().get(0).messages())
                .noneMatch(message -> message.content().contains("更早的问题"));
    }

    @Test
    void shouldNotCompactWhenThereIsNoCutAfterTheBoundary() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage("问题")));

        CompactionPlan plan = assembler.planCompaction(definition(), SESSION, entries, List.of(), 1000);

        assertThat(plan.segments()).isEmpty();
    }

    @Test
    void shouldReportNoPlanWhenTheOnlyMessageCannotBeCut() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage("长".repeat(100))));

        CompactionPlan plan = assembler.planCompaction(definition(), SESSION, entries, List.of(), 2);

        assertThat(plan.segments()).isEmpty();
    }

    /**
     * 一套最小可用的智能体定义。
     *
     * @return 智能体定义
     */
    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key("assistant")
                .systemPrompt(PERSONA)
                .modelChannel("default")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, Duration.ofMinutes(5)))
                .build();
    }

    /**
     * 造一条属于固定会话与运行的条目。
     *
     * @param seq     顺序号
     * @param turnNo  回合序号
     * @param payload 内容
     * @return 条目
     */
    private static Entry entry(long seq, int turnNo, EntryPayload payload) {
        return new Entry(SESSION, RUN, seq, turnNo, payload);
    }
}
