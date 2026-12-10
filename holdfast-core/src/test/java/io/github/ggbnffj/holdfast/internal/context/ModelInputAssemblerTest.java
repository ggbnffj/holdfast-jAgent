package io.github.ggbnffj.holdfast.internal.context;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.internal.skill.SkillCatalog;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 分区装配的契约：分区顺序、预算裁剪、摘要边界、工具配对与规模估算。
 *
 * 测试接缝说明：
 * 装配器是内核内部部件，业务对象快照与摘要在一期还没有门面上的注入路径，
 * 所以这里直接从装配器驱动；门面上的会话标识、单次读取与工具截断另在运行契约里验证。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class ModelInputAssemblerTest {

    private static final SessionId SESSION = new SessionId("s1");
    private static final RunId RUN = new RunId("r1");
    private static final String PERSONA = "你是助理。";
    private static final String QUESTION = "你好";
    private static final String ANSWER = "答";
    private static final Usage SUMMARY_USAGE = new Usage(20, 10);
    private static final long TOKEN_BUDGET = 10000L;
    private static final int MAX_TURNS = 5;
    private static final int MAX_TOOL_CALLS = 5;

    @Test
    void shouldKeepStablePartitionsBeforeVolatileOnesAndRecordSources() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage(QUESTION)),
                entry(2L, 1, new EntryPayload.AssistantMessage(ANSWER, Usage.NONE)));

        ModelRequest request = assembler.assemble(definition(), SESSION, entries, List.of(tool()), "订单 42");

        assertThat(request.sessionId()).isEqualTo(SESSION);
        assertThat(request.sources()).extracting(source -> source.partition())
                .containsExactly("system", "persona", "business_snapshot", "recent_entries");
        assertThat(request.systemPrompt().indexOf("【系统指令】"))
                .isLessThan(request.systemPrompt().indexOf("【人设与规则】"));
        assertThat(request.systemPrompt()).doesNotContain("【业务对象快照】");
        assertThat(request.messages().get(0).content())
                .isEqualTo(ModelInputAssembler.withBusinessSource("订单 42"));
        assertThat(request.messages()).hasSize(3);
        assertThat(ContextPartition.values()).extracting(ContextPartition::code).containsExactly(
                "system", "persona", "skill_catalog", "loaded_skills", "output_contract", "business_snapshot",
                "summary", "long_term_memory", "recent_entries");
        assertThat(ContextPartition.SYSTEM.required()).isTrue();
        assertThat(ContextPartition.PERSONA.required()).isTrue();
        assertThat(ContextPartition.SUMMARY.required()).isTrue();
        assertThat(ContextPartition.RECENT_ENTRIES.required()).isTrue();
        assertThat(ContextPartition.BUSINESS_SNAPSHOT.required()).isFalse();
    }

    @Test
    void shouldLeaveReservedPartitionsEmpty() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        List<Entry> entries = List.of(entry(1L, 1, new EntryPayload.UserMessage(QUESTION)));

        ModelRequest request = assembler.assemble(definition(), SESSION, entries, List.of(), null);

        assertThat(request.sources()).extracting(source -> source.partition())
                .doesNotContain("skill_catalog", "loaded_skills", "output_contract", "long_term_memory");
    }

    @Test
    void shouldTruncateTheBusinessSnapshotButKeepRequiredPartitionsWhole() {
        ModelInputAssembler assembler = new ModelInputAssembler(800);
        List<Entry> entries = List.of(entry(1L, 1, new EntryPayload.UserMessage(QUESTION)));
        String snapshot = "头" + "中".repeat(5000) + "尾";

        ModelRequest request = assembler.assemble(definition(), SESSION, entries, List.of(), snapshot);

        assertThat(request.systemPrompt()).contains("【系统指令】").contains("【人设与规则】\n" + PERSONA);
        assertThat(request.messages().get(0).content())
                .startsWith("【外部内容：业务对象快照】")
                .contains("【已截断：原文 5002 字符，保留头尾】");
        assertThat(request.messages().get(1))
                .isEqualTo(ModelMessage.user(ModelInputAssembler.withUserSource(QUESTION)));
        assertThat(request.sources()).filteredOn(source -> source.partition().equals("business_snapshot"))
                .singleElement().satisfies(source -> assertThat(source.truncated()).isTrue());
    }

    @Test
    void shouldStartRecentEntriesFromTheLatestSummaryBoundary() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage("旧问题")),
                entry(2L, 1, new EntryPayload.AssistantMessage("旧回答", Usage.NONE)),
                entry(3L, 0, new EntryPayload.SummaryCompaction("旧对话摘要", 4L, 120, SUMMARY_USAGE)),
                entry(4L, 2, new EntryPayload.UserMessage("新问题")),
                entry(5L, 2, new EntryPayload.AssistantMessage("新回答", Usage.NONE)));

        ModelRequest request = assembler.assemble(definition(), SESSION, entries, List.of(), null);

        assertThat(request.messages()).containsExactly(
                ModelMessage.user(ModelInputAssembler.withSummarySource("旧对话摘要")),
                ModelMessage.user(ModelInputAssembler.withUserSource("新问题")),
                ModelMessage.assistant("新回答", List.of()));
        assertThat(request.systemPrompt()).doesNotContain("旧对话摘要").doesNotContain("旧问题");
        assertThat(request.messages()).noneMatch(message -> message.content().contains("旧问题"));
        assertThat(request.sources()).extracting(source -> source.partition())
                .containsExactly("system", "persona", "summary", "recent_entries");
    }

    @Test
    void shouldUseTheLatestSummaryWhenThereAreSeveral() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage("更旧的问题")),
                entry(2L, 0, new EntryPayload.SummaryCompaction("第一次摘要", 3L, 100, SUMMARY_USAGE)),
                entry(3L, 2, new EntryPayload.UserMessage("中间的问题")),
                entry(4L, 0, new EntryPayload.SummaryCompaction("第二次摘要", 5L, 80, SUMMARY_USAGE)),
                entry(5L, 3, new EntryPayload.UserMessage("最新的问题")));

        ModelRequest request = assembler.assemble(definition(), SESSION, entries, List.of(), null);

        assertThat(request.messages()).contains(
                ModelMessage.user(ModelInputAssembler.withSummarySource("第二次摘要")),
                ModelMessage.user(ModelInputAssembler.withUserSource("最新的问题")));
        assertThat(request.messages()).noneMatch(message -> message.content().contains("第一次摘要"));
    }

    @Test
    void shouldNotSplitAToolCallAndItsResultAtTheSummaryBoundary() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage("旧问题")),
                entry(2L, 1, new EntryPayload.AssistantMessage("", Usage.NONE)),
                entry(3L, 1, new EntryPayload.ToolCallRequest("c1", "echo", "{}", RiskLevel.READ_ONLY)),
                entry(4L, 1, new EntryPayload.ToolResult("c1", ToolStatus.SUCCEEDED, "结果", false)),
                entry(5L, 0, new EntryPayload.SummaryCompaction("摘要", 4L, 90, SUMMARY_USAGE)),
                entry(6L, 2, new EntryPayload.AssistantMessage("新回答", Usage.NONE)));

        ModelRequest request = assembler.assemble(definition(), SESSION, entries, List.of(), null);

        assertThat(request.messages()).hasSize(4);
        assertThat(request.messages().get(0)).isEqualTo(
                ModelMessage.user(ModelInputAssembler.withSummarySource("摘要")));
        assertThat(request.messages().get(1).toolCalls())
                .containsExactly(new ToolCall("c1", "echo", "{}"));
        assertThat(request.messages().get(2).toolCallId()).isEqualTo("c1");
        assertThat(request.messages().get(3)).isEqualTo(ModelMessage.assistant("新回答", List.of()));
        assertThat(request.messages()).noneMatch(message -> message.content().contains("旧问题"));
    }

    @Test
    void shouldReplayTheLoadedSkillBodyAfterACompactionBoundary() {
        SkillCatalog.Skill skill = new SkillCatalog.Skill("alpha", "alpha 描述", "alpha-body", List.of(), "hash-1");
        ModelInputAssembler assembler = new ModelInputAssembler(ModelInputAssembler.DEFAULT_INPUT_CHAR_BUDGET,
                List.of(skill));
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage("旧问题")),
                entry(2L, 1, new EntryPayload.SkillLoaded("alpha", "alpha-body", "hash-1")),
                entry(3L, 0, new EntryPayload.SummaryCompaction("旧对话摘要", 4L, 120, SUMMARY_USAGE)),
                entry(4L, 2, new EntryPayload.UserMessage("新问题")));

        ModelRequest request = assembler.assemble(definition(), SESSION, entries, List.of(), null);

        assertThat(request.systemPrompt()).contains("【已加载技能】").contains("alpha-body").contains("alpha 描述");
        assertThat(request.messages().get(0))
                .isEqualTo(ModelMessage.user(ModelInputAssembler.withSummarySource("旧对话摘要")));
        assertThat(request.messages()).noneMatch(message -> message.content().contains("旧问题"));
    }

    @Test
    void shouldTruncateLongToolResultsKeepingTheHeadAndTheTail() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        String content = "头" + "中".repeat(5000) + "尾";
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage(QUESTION)),
                entry(2L, 1, new EntryPayload.AssistantMessage("", Usage.NONE)),
                entry(3L, 1, new EntryPayload.ToolCallRequest("c1", "echo", "{}", RiskLevel.READ_ONLY)),
                entry(4L, 1, new EntryPayload.ToolResult("c1", ToolStatus.SUCCEEDED, content, false)));

        ModelRequest request = assembler.assemble(definition(), SESSION, entries, List.of(), null);

        String result = request.messages().stream()
                .filter(message -> message.role() == ModelMessage.Role.TOOL)
                .findFirst().orElseThrow().content();
        assertThat(result).contains("【外部内容：工具 echo 的返回，调用 c1】");
        assertThat(result).contains("头").contains("尾");
        assertThat(result).contains("【已截断：原文 5002 字符，保留头尾】");
        assertThat(result.length()).isLessThan(content.length());
        assertThat(request.sources()).filteredOn(source -> source.partition().equals("recent_entries"))
                .singleElement().satisfies(source -> assertThat(source.truncated()).isTrue());
    }

    @Test
    void shouldEstimateTokensAndAnchorToReportedInputUsage() {
        ModelInputAssembler assembler = new ModelInputAssembler();
        ModelRequest request = assembler.assemble(definition(), SESSION,
                List.of(entry(1L, 1, new EntryPayload.UserMessage(QUESTION))), List.of(tool()), null);

        assertThat(assembler.estimateChars(request)).isGreaterThan(0);
        assertThat(assembler.estimateTokens(2000)).isEqualTo(1000);

        assembler.anchor(2000, new Usage(500, 100));
        assertThat(assembler.charsPerToken()).isEqualTo(4.0D);
        assertThat(assembler.estimateTokens(2000)).isEqualTo(500);

        assembler.anchor(0, new Usage(500, 100));
        assembler.anchor(2000, new Usage(0, 100));
        assertThat(assembler.charsPerToken()).isEqualTo(4.0D);

        assembler.anchor(2000, new Usage(10000, 100));
        assertThat(assembler.charsPerToken()).isEqualTo(0.5D);
        assembler.anchor(200000, new Usage(100, 100));
        assertThat(assembler.charsPerToken()).isEqualTo(8.0D);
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
     * 一个模型可见的工具描述。
     *
     * @return 工具描述
     */
    private static ToolSpec tool() {
        return new ToolSpec("echo", "回显文本", "{\"type\":\"object\"}");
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
