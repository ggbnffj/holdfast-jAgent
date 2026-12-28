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
import java.util.ArrayList;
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
    private static final String TOOL_NAME = "echo";
    private static final String CALL_ID = "c1";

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

    /**
     * 单条工具结果字符预算随整体输入预算分档：默认 4000，大预算按八分之一向下取整并封顶 32000。
     */
    @Test
    void shouldScaleToolResultBudgetWithTheInputBudget() {
        String original = longContent(100000);
        List<Entry> entries = toolEntries(original);
        int[][] cases = {
                {32000, 4000},
                {32001, 4000},
                {32007, 4000},
                {32008, 4001},
                {40000, 5000},
                {40001, 5000},
                {40007, 5000},
                {40008, 5001},
                {63999, 7999},
                {64000, 8000},
                {64001, 8000},
                {255999, 31999},
                {256000, 32000},
                {256001, 32000},
                {512000, 32000}
        };
        for (int[] item : cases) {
            ModelRequest request = new ModelInputAssembler(item[0])
                    .assemble(definition(), SESSION, entries, List.of(), null);
            String truncated = toolResultPayload(request);

            assertThat(truncated).as("输入预算 %d", item[0]).hasSize(item[1]);
            assertThat(truncated).as("输入预算 %d", item[0])
                    .startsWith("头")
                    .endsWith("尾")
                    .contains("【已截断：原文 100000 字符，保留头尾】");
        }
        assertThat(storedToolResult(entries)).isEqualTo(original);
    }

    /**
     * 整体输入预算仍优先：单条工具结果按上限截断后，业务对象快照只能使用剩余预算。
     */
    @Test
    void shouldLetTheOverallInputBudgetBoundOptionalSections() {
        int inputBudget = 32000;
        String original = longContent(100000);
        List<Entry> entries = multipleToolEntries(7, original);
        ModelInputAssembler assembler = new ModelInputAssembler(inputBudget);

        ModelRequest withoutSnapshot = assembler.assemble(definition(), SESSION, entries, List.of(), null);
        int available = inputBudget - assembler.estimateChars(withoutSnapshot);
        assertThat(available).isGreaterThan(200).isLessThan(ContextPartition.BUSINESS_SNAPSHOT.budgetChars());
        for (ModelMessage message : withoutSnapshot.messages()) {
            if (message.role() == ModelMessage.Role.TOOL) {
                assertThat(payloadOf(message)).hasSize(4000);
            }
        }

        String snapshot = "快照头" + "中".repeat(20000) + "快照尾";
        ModelRequest withSnapshot = assembler.assemble(definition(), SESSION, entries, List.of(), snapshot);
        String business = withSnapshot.messages().get(0).content();
        String businessPrefix = ModelInputAssembler.withBusinessSource("");
        assertThat(business).startsWith(businessPrefix);
        String shown = business.substring(businessPrefix.length());
        assertThat(shown).hasSize(available);
        assertThat(shown).startsWith("快照头").endsWith("快照尾")
                .contains("【已截断：原文 20006 字符，保留头尾】");
        assertThat(withSnapshot.sources()).filteredOn(source -> source.partition().equals("business_snapshot"))
                .singleElement().satisfies(source -> {
                    assertThat(source.truncated()).isTrue();
                    assertThat(source.chars()).isEqualTo(available);
                });
        assertThat(assembler.estimateChars(withSnapshot)).isEqualTo(inputBudget + businessPrefix.length());
    }

    /**
     * 截断保留头尾标识，条目的工具结果原文不被改写，工具调用与结果保持相邻配对。
     */
    @Test
    void shouldKeepTruncationMarkersOriginalEntriesAndToolPairsIntact() {
        String original = longContent(30000);
        List<Entry> entries = toolEntries(original);
        ModelInputAssembler assembler = new ModelInputAssembler(64000);

        ModelRequest request = assembler.assemble(definition(), SESSION, entries, List.of(), null);

        String payload = toolResultPayload(request);
        assertThat(payload).hasSize(8000).startsWith("头").endsWith("尾")
                .contains("【已截断：原文 30000 字符，保留头尾】");
        int assistantIndex = indexOfAssistantWithToolCall(request);
        assertThat(request.messages().get(assistantIndex).toolCalls())
                .containsExactly(new ToolCall(CALL_ID, TOOL_NAME, "{}"));
        assertThat(request.messages().get(assistantIndex + 1).toolCallId()).isEqualTo(CALL_ID);
        assertThat(storedToolResult(entries)).isEqualTo(original).hasSize(30000);
        assertThat(request.sources()).filteredOn(source -> source.partition().equals("recent_entries"))
                .singleElement().satisfies(source -> assertThat(source.truncated()).isTrue());
    }

    /**
     * 压缩规划与压缩前后的装配使用同一份工具结果投影，保留的工具调用与结果不被拆散。
     */
    @Test
    void shouldKeepTheRetainedToolProjectionConsistentBeforeAndAfterCompaction() {
        String original = longContent(30000);
        List<Entry> entries = compactionEntries(original);
        ModelInputAssembler assembler = new ModelInputAssembler(64000);

        ModelRequest before = assembler.assemble(definition(), SESSION, entries, List.of(), null);
        String beforePayload = toolResultPayload(before);
        assertThat(beforePayload).hasSize(8000);

        CompactionPlan plan = assembler.planCompaction(definition(), SESSION, entries, List.of(), 10);
        assertThat(plan.segments()).isNotEmpty();
        CompactionPlan.Segment toolSegment = plan.segments().stream()
                .filter(segment -> segment.messages().stream()
                        .anyMatch(message -> message.role() == ModelMessage.Role.TOOL))
                .findFirst().orElseThrow();
        ModelMessage planTool = toolSegment.messages().stream()
                .filter(message -> message.role() == ModelMessage.Role.TOOL)
                .findFirst().orElseThrow();
        assertThat(payloadOf(planTool)).isEqualTo(beforePayload);
        assertThat(toolSegment.messages()).anyMatch(message ->
                message.toolCalls().contains(new ToolCall(CALL_ID, TOOL_NAME, "{}")));

        Entry summary = new Entry(SESSION, RUN, 9L, 0,
                new EntryPayload.SummaryCompaction("摘要", 3L, 100, SUMMARY_USAGE));
        List<Entry> compacted = new ArrayList<>(entries);
        compacted.add(summary);
        ModelRequest after = assembler.assemble(definition(), SESSION, compacted, List.of(), null);

        assertThat(after.messages().get(0))
                .isEqualTo(ModelMessage.user(ModelInputAssembler.withSummarySource("摘要")));
        assertThat(after.messages().subList(1, after.messages().size()))
                .isEqualTo(before.messages().subList(2, before.messages().size()));
        assertThat(toolResultPayload(after)).isEqualTo(beforePayload);
        assertThat(storedToolResult(entries)).isEqualTo(original);
    }

    /**
     * 压缩边界落在工具结果上时回退到同一回合的助手消息，调用与结果仍成对出现。
     */
    @Test
    void shouldPullBackToTheAssistantWhenTheCompactionBoundaryLandsOnAToolResult() {
        String original = longContent(30000);
        List<Entry> entries = List.of(
                entry(1L, 1, new EntryPayload.UserMessage("旧问题")),
                entry(2L, 2, new EntryPayload.UserMessage("问题")),
                entry(3L, 2, new EntryPayload.AssistantMessage("", Usage.NONE)),
                entry(4L, 2, new EntryPayload.ToolCallRequest(CALL_ID, TOOL_NAME, "{}", RiskLevel.READ_ONLY)),
                entry(5L, 2, new EntryPayload.ToolResult(CALL_ID, ToolStatus.SUCCEEDED, original, false)),
                new Entry(SESSION, RUN, 6L, 0,
                        new EntryPayload.SummaryCompaction("摘要", 5L, 100, SUMMARY_USAGE)));
        ModelInputAssembler assembler = new ModelInputAssembler(64000);

        ModelRequest request = assembler.assemble(definition(), SESSION, entries, List.of(), null);

        assertThat(request.messages()).hasSize(3);
        assertThat(request.messages().get(0))
                .isEqualTo(ModelMessage.user(ModelInputAssembler.withSummarySource("摘要")));
        assertThat(request.messages().get(1).toolCalls())
                .containsExactly(new ToolCall(CALL_ID, TOOL_NAME, "{}"));
        assertThat(request.messages().get(2).toolCallId()).isEqualTo(CALL_ID);
        assertThat(toolResultPayload(request)).hasSize(8000).startsWith("头").endsWith("尾")
                .contains("【已截断：原文 30000 字符，保留头尾】");
        assertThat(storedToolResult(entries)).isEqualTo(original);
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
     * 造一个以头尾可辨认字符填充的长正文。
     *
     * @param length 总字符数
     * @return 长正文
     */
    private static String longContent(int length) {
        return "头" + "中".repeat(length - 2) + "尾";
    }

    /**
     * 一轮带单次工具调用与结果的条目。
     *
     * @param content 工具结果原文
     * @return 条目列表
     */
    private static List<Entry> toolEntries(String content) {
        return List.of(
                entry(1L, 1, new EntryPayload.UserMessage(QUESTION)),
                entry(2L, 1, new EntryPayload.AssistantMessage("", Usage.NONE)),
                entry(3L, 1, new EntryPayload.ToolCallRequest(CALL_ID, TOOL_NAME, "{}", RiskLevel.READ_ONLY)),
                entry(4L, 1, new EntryPayload.ToolResult(CALL_ID, ToolStatus.SUCCEEDED, content, false)));
    }

    /**
     * 一轮带多次工具调用与结果的条目。
     *
     * @param count   调用次数
     * @param content 每条工具结果原文
     * @return 条目列表
     */
    private static List<Entry> multipleToolEntries(int count, String content) {
        List<Entry> entries = new ArrayList<>(count * 2 + 2);
        entries.add(entry(1L, 1, new EntryPayload.UserMessage(QUESTION)));
        entries.add(entry(2L, 1, new EntryPayload.AssistantMessage("", Usage.NONE)));
        long seq = 3L;
        for (int index = 0; index < count; index++) {
            entries.add(entry(seq++, 1, new EntryPayload.ToolCallRequest("c" + index, TOOL_NAME, "{}",
                    RiskLevel.READ_ONLY)));
        }
        for (int index = 0; index < count; index++) {
            entries.add(entry(seq++, 1, new EntryPayload.ToolResult("c" + index, ToolStatus.SUCCEEDED, content,
                    false)));
        }
        return List.copyOf(entries);
    }

    /**
     * 可压缩的多轮条目：旧对话、带长工具结果的一轮与最后一轮追问。
     *
     * @param content 工具结果原文
     * @return 条目列表
     */
    private static List<Entry> compactionEntries(String content) {
        return List.of(
                entry(1L, 1, new EntryPayload.UserMessage("旧问题")),
                entry(2L, 1, new EntryPayload.AssistantMessage("旧回答", Usage.NONE)),
                entry(3L, 2, new EntryPayload.UserMessage("问题")),
                entry(4L, 2, new EntryPayload.AssistantMessage("", Usage.NONE)),
                entry(5L, 2, new EntryPayload.ToolCallRequest(CALL_ID, TOOL_NAME, "{}", RiskLevel.READ_ONLY)),
                entry(6L, 2, new EntryPayload.ToolResult(CALL_ID, ToolStatus.SUCCEEDED, content, false)),
                entry(7L, 3, new EntryPayload.UserMessage("追问")),
                entry(8L, 3, new EntryPayload.AssistantMessage("回答", Usage.NONE)));
    }

    /**
     * 取第一条工具结果消息里去掉来源标记后的正文。
     *
     * @param request 模型输入
     * @return 工具结果正文
     */
    private static String toolResultPayload(ModelRequest request) {
        ModelMessage message = request.messages().stream()
                .filter(candidate -> candidate.role() == ModelMessage.Role.TOOL)
                .findFirst().orElseThrow();
        return payloadOf(message);
    }

    /**
     * 去掉工具结果来源标记，只留正文。
     *
     * @param message 工具结果消息
     * @return 正文
     */
    private static String payloadOf(ModelMessage message) {
        String content = message.content();
        int markerEnd = content.indexOf('\n');
        assertThat(markerEnd).isGreaterThanOrEqualTo(0);
        return content.substring(markerEnd + 1);
    }

    /**
     * 条目里保存的工具结果原文。
     *
     * @param entries 条目列表
     * @return 原文
     */
    private static String storedToolResult(List<Entry> entries) {
        return entries.stream()
                .filter(entry -> entry.payload() instanceof EntryPayload.ToolResult)
                .map(entry -> ((EntryPayload.ToolResult) entry.payload()).content())
                .findFirst().orElseThrow();
    }

    /**
     * 找到第一条带工具调用的助手消息下标。
     *
     * @param request 模型输入
     * @return 下标
     */
    private static int indexOfAssistantWithToolCall(ModelRequest request) {
        for (int index = 0; index < request.messages().size(); index++) {
            if (!request.messages().get(index).toolCalls().isEmpty()) {
                return index;
            }
        }
        throw new AssertionError("模型输入里找不到工具调用");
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
