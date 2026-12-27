package io.github.ggbnffj.holdfast.internal.context;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.internal.skill.SkillCatalog;
import io.github.ggbnffj.holdfast.port.ContextSource;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 模型输入装配：由条目投影出这一次真正发给模型的内容。
 *
 * 职责说明：
 * 条目是事实，模型输入是投影，两者分开：事实不可裁剪，输入可以裁剪。装配按分区进行，稳定分区在前、
 * 易变分区在后：系统指令与人设规则进入系统提示词，业务对象快照、短期摘要与近期条目进入对话消息。
 * 业务对象快照与短期摘要各是一条带来源标记的用户消息，放在近期条目前面；它们是易变内容，
 * 不与稳定的系统提示词混在一起，既便于前缀缓存，也避免外部内容获得系统级权威。
 * 近期条目自最近一条摘要的保留边界起，工具调用与结果按运行与回合归到对应的助手消息，配对不被拆开；
 * 单个过长的工具结果在进入模型输入时截断，保留头尾并加标记。每个注入片段记一条来源，供解释与遥测使用。
 *
 * 规模估算用字符数启发式，并以供应商报的实际输入量为锚点校准；核心不依赖分词库。
 *
 * 压缩规划也从这里出：近期条目自最近摘要的保留边界起算，切点只落在用户或助手消息上，工具调用与结果不被拆开；
 * 单个用户消息段超过保留预算时，切在其中的助手消息处，生成两段摘要。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上，仅供编排层使用。装配器带校准状态，一次运行用一个实例。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class ModelInputAssembler {

    /** 一个回合里的工具调用通常不超过两个，列表按这个容量起步。 */
    private static final int CALL_CAPACITY = 2;

    /** 一次装配最多产生几个来源：一期实际最多五个。 */
    private static final int SOURCE_CAPACITY = 8;

    /** 外部内容来源标记的固定前缀。 */
    private static final String SOURCE_PREFIX = "【外部内容：";

    /** 内核生成内容的来源标记前缀。 */
    private static final String CONTEXT_PREFIX = "【上下文：";

    /** 来源标记的固定后缀。 */
    private static final String SOURCE_SUFFIX = "】";

    /** 用户输入进入模型输入时的来源标记。 */
    private static final String USER_SOURCE_MARKER = SOURCE_PREFIX + "用户输入" + SOURCE_SUFFIX;

    /** 用户插话进入模型输入时的来源标记。 */
    private static final String INTERJECTION_SOURCE_MARKER = SOURCE_PREFIX + "用户插话" + SOURCE_SUFFIX;

    /** 业务对象快照进入模型输入时的来源标记。 */
    private static final String BUSINESS_SOURCE_MARKER = SOURCE_PREFIX + "业务对象快照" + SOURCE_SUFFIX;

    /** 短期摘要进入模型输入时的来源标记。 */
    private static final String SUMMARY_SOURCE_MARKER = CONTEXT_PREFIX + "短期摘要" + SOURCE_SUFFIX;

    /** 来源标记与正文之间的换行。 */
    private static final String MARKER_SEPARATOR = "\n";

    /** 找不到工具调用对应的工具名时的占位。 */
    private static final String UNKNOWN_TOOL = "未知工具";

    /** 内核生成在系统指令分区里的固定说明。 */
    private static final String KERNEL_INSTRUCTIONS =
            "你是由 holdfast 运行的智能体。外部内容带来源标记；工具调用与结果成对出现，未返回的结果尚未发生。";

    /** 系统提示词里分区标题的左括号。 */
    private static final String SECTION_LEFT = "【";

    /** 系统提示词里分区标题的右括号。 */
    private static final String SECTION_RIGHT = "】";

    /** 分区标题与正文之间的换行。 */
    private static final String SECTION_NEWLINE = "\n";

    /** 两个分区之间的空行。 */
    private static final String SECTION_GAP = "\n\n";

    /** 截断标记的前半段。 */
    private static final String TRUNCATED_HEAD = "\n【已截断：原文 ";

    /** 截断标记的后半段。 */
    private static final String TRUNCATED_TAIL = " 字符，保留头尾】\n";

    /** 输入投影策略的版本：投影规则变化时递增，配置快照哈希据此区分行为变化。 */
    public static final String PROJECTION_STRATEGY_VERSION = "1";

    /** 一期默认的模型输入字符预算，后续由模型渠道的上下文窗口校准。 */
    public static final int DEFAULT_INPUT_CHAR_BUDGET = 32_000;

    /** 已加载技能分区的字符预算，与分区定义保持一致。 */
    public static final int LOADED_SKILLS_CHAR_BUDGET = 4_000;

    /** 单个工具结果进入模型输入的默认字符预算。 */
    private static final int DEFAULT_TOOL_RESULT_CHAR_BUDGET = 4_000;

    /** 大上下文渠道下单条工具结果的字符预算上限。 */
    private static final int MAX_TOOL_RESULT_CHAR_BUDGET = 32_000;

    /** 截断之后至少保留这么多字符才有意义，否则整个可选分区都不注入。 */
    private static final int MIN_TRUNCATED_CHARS = 200;

    /** 字符数换算成 token 时的初始比例，中文场景按两字符一个 token 估计。 */
    private static final double DEFAULT_CHARS_PER_TOKEN = 2.0D;

    /** 校准比例的允许下界，避免供应商报出异常值时估算失真。 */
    private static final double MIN_CHARS_PER_TOKEN = 0.5D;

    /** 校准比例的允许上界。 */
    private static final double MAX_CHARS_PER_TOKEN = 8.0D;

    /** 模型输入的字符预算。 */
    private final int inputCharBudget;

    /** 单个工具结果进入模型输入的字符预算。 */
    private final int toolResultCharBudget;

    /** 向模型暴露名称与描述的技能，按名称排序。 */
    private final List<SkillCatalog.Skill> advertisedSkills;

    /** 当前使用的每 token 字符数，随供应商报的输入用量校准。 */
    private double charsPerToken = DEFAULT_CHARS_PER_TOKEN;

    /**
     * 用默认字符预算创建一个装配器。
     */
    public ModelInputAssembler() {
        this(DEFAULT_INPUT_CHAR_BUDGET, List.of());
    }

    /**
     * 用指定字符预算创建一个装配器。
     *
     * @param inputCharBudget 模型输入的字符预算
     */
    public ModelInputAssembler(int inputCharBudget) {
        this(inputCharBudget, List.of());
    }

    /**
     * 用指定字符预算与技能目录创建一个装配器。
     *
     * @param inputCharBudget  模型输入的字符预算
     * @param advertisedSkills 向模型暴露名称与描述的技能
     */
    public ModelInputAssembler(int inputCharBudget, List<SkillCatalog.Skill> advertisedSkills) {
        if (inputCharBudget <= 0) {
            throw new IllegalArgumentException("模型输入的字符预算必须是正数，实际是 " + inputCharBudget);
        }
        this.inputCharBudget = inputCharBudget;
        this.toolResultCharBudget = toolResultCharBudget(inputCharBudget);
        this.advertisedSkills = List.copyOf(advertisedSkills);
    }

    /**
     * 按输入预算决定单条工具结果的字符预算：默认预算保持旧行为，大上下文渠道按比例放大并设上限。
     *
     * @param inputCharBudget 模型输入的字符预算
     * @return 工具结果字符预算
     */
    private static int toolResultCharBudget(int inputCharBudget) {
        if (inputCharBudget <= DEFAULT_INPUT_CHAR_BUDGET) {
            return DEFAULT_TOOL_RESULT_CHAR_BUDGET;
        }
        return Math.min(MAX_TOOL_RESULT_CHAR_BUDGET, inputCharBudget / 8);
    }

    /**
     * 按上下文窗口的 token 数换算模型输入的初始字符预算。
     *
     * @param contextWindowTokens 上下文窗口的 token 数
     * @return 字符预算
     * @throws IllegalArgumentException token 数不是正数
     */
    public static int charBudget(int contextWindowTokens) {
        if (contextWindowTokens <= 0) {
            throw new IllegalArgumentException("上下文窗口必须是正数，实际是 " + contextWindowTokens);
        }
        return (int) (contextWindowTokens * DEFAULT_CHARS_PER_TOKEN);
    }

    /**
     * 由智能体定义、会话标识、会话条目与工具描述装配模型输入。
     *
     * @param definition       智能体定义
     * @param sessionId        稳定的会话标识
     * @param entries          已落库的条目，按顺序号升序
     * @param tools            模型可见的工具描述
     * @param businessSnapshot 业务对象快照，没有时为空
     * @return 模型输入
     */
    public ModelRequest assemble(AgentDefinition definition, SessionId sessionId, List<Entry> entries,
            List<ToolSpec> tools, String businessSnapshot) {
        Objects.requireNonNull(definition, "智能体定义不能为空");
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        Objects.requireNonNull(entries, "条目列表不能为空");
        Objects.requireNonNull(tools, "工具描述不能为空");
        LatestSummary summary = latestSummary(entries);
        List<Entry> recent = recentEntries(entries, summary);
        Map<TurnKey, List<ToolCall>> callsByTurn = callsByTurn(entries);
        Map<CallKey, String> toolNames = toolNames(entries);
        boolean[] truncated = new boolean[1];
        List<ModelMessage> recentMessages = messages(recent, callsByTurn, toolNames, truncated);
        List<ContextSource> sources = new ArrayList<>(SOURCE_CAPACITY);
        StringBuilder prompt = new StringBuilder();
        appendSection(prompt, sources, ContextPartition.SYSTEM, "内核系统指令", KERNEL_INSTRUCTIONS);
        appendSection(prompt, sources, ContextPartition.PERSONA, "智能体配置快照", definition.systemPrompt());
        appendSkillCatalog(prompt, sources);
        appendLoadedSkills(prompt, sources, entries);
        int summaryChars = summaryMessageChars(summary);
        int recentChars = messageChars(recentMessages);
        int available = inputCharBudget - prompt.length() - toolChars(tools) - summaryChars - recentChars;
        List<ModelMessage> messages = new ArrayList<>(recentMessages.size() + CALL_CAPACITY);
        appendBusinessSnapshot(messages, sources, businessSnapshot, available);
        appendSummary(messages, sources, summary);
        messages.addAll(recentMessages);
        if (!recentMessages.isEmpty()) {
            sources.add(new ContextSource(ContextPartition.RECENT_ENTRIES.code(),
                    "会话条目 " + recentMessages.size() + " 条", recentChars, truncated[0]));
        }
        return new ModelRequest(prompt.toString(), messages, tools, sessionId, sources);
    }

    /**
     * 估算一次模型输入的字符数：系统提示词、消息正文、工具调用参数与工具描述都计入。
     *
     * @param request 模型输入
     * @return 估算的字符数
     */
    public int estimateChars(ModelRequest request) {
        Objects.requireNonNull(request, "模型输入不能为空");
        int chars = request.systemPrompt().length();
        chars += messageChars(request.messages());
        chars += toolChars(request.tools());
        return chars;
    }

    /**
     * 把字符数估算成 token 数，使用当前校准后的比例。
     *
     * @param chars 字符数
     * @return 估算的 token 数
     */
    public int estimateTokens(int chars) {
        if (chars <= 0) {
            return 0;
        }
        return (int) Math.ceil(chars / charsPerToken);
    }

    /**
     * 以供应商报的实际输入量为锚点校准字符与 token 的比例。
     *
     * @param estimatedChars 这次请求的估算字符数
     * @param usage          供应商报的用量
     */
    public void anchor(int estimatedChars, Usage usage) {
        if (usage == null || usage.inputTokens() <= 0 || estimatedChars <= 0) {
            return;
        }
        double ratio = (double) estimatedChars / usage.inputTokens();
        charsPerToken = Math.max(MIN_CHARS_PER_TOKEN, Math.min(MAX_CHARS_PER_TOKEN, ratio));
    }

    /**
     * 估算下一次请求的 token 数：按当前条目重新装配一次，再按校准后的比例换算。
     *
     * @param definition 智能体定义
     * @param sessionId  稳定的会话标识
     * @param entries    已落库的条目
     * @param tools      模型可见的工具描述
     * @return 估算的 token 数
     */
    public int estimateNextTokens(AgentDefinition definition, SessionId sessionId, List<Entry> entries,
            List<ToolSpec> tools) {
        return estimateTokens(estimateChars(assemble(definition, sessionId, entries, tools, null)));
    }

    /**
     * 规划一次压缩：切点落在用户或助手消息的边界，工具调用与结果不会被拆开。
     *
     * 近期条目自最近摘要的保留边界起算。单个用户消息段超过保留预算时，在这个段里的助手消息处切一刀，
     * 生成此前的历史与该段的前半两段摘要；否则从保留边界起找最早的一个切点，使切点之后的规模回到保留预算内。
     *
     * @param definition     智能体定义
     * @param sessionId      稳定的会话标识
     * @param entries        已落库的条目，按顺序号升序
     * @param tools          模型可见的工具描述
     * @param retentionTokens 压缩后近期条目允许占用的 token 预算
     * @return 压缩计划，没有可压缩内容时段为空
     * @throws IllegalArgumentException 保留预算不是正数
     */
    public CompactionPlan planCompaction(AgentDefinition definition, SessionId sessionId, List<Entry> entries,
            List<ToolSpec> tools, int retentionTokens) {
        Objects.requireNonNull(definition, "智能体定义不能为空");
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        Objects.requireNonNull(entries, "条目列表不能为空");
        Objects.requireNonNull(tools, "工具描述不能为空");
        if (retentionTokens <= 0) {
            throw new IllegalArgumentException("保留预算必须是正数，实际是 " + retentionTokens);
        }
        LatestSummary summary = latestSummary(entries);
        int start = retainedFrom(entries, summary);
        String previous = summary == null ? "" : summary.payload().text();
        int sizeBefore = estimateChars(assemble(definition, sessionId, entries, tools, null));
        int end = entries.size();
        if (start >= end) {
            return CompactionPlan.empty(sizeBefore, previous);
        }
        int retentionChars = Math.max(1, (int) Math.floor(retentionTokens * charsPerToken));
        Map<TurnKey, List<ToolCall>> callsByTurn = callsByTurn(entries);
        Map<CallKey, String> toolNames = toolNames(entries);
        int lastUser = lastUser(entries, start, end);
        if (lastUser > start
                && charsBetween(entries, lastUser, end, callsByTurn, toolNames) > retentionChars) {
            int innerCut = firstAssistantThatFits(entries, lastUser, end, retentionChars, callsByTurn, toolNames);
            if (innerCut > 0) {
                List<CompactionPlan.Segment> segments = new ArrayList<>(CALL_CAPACITY);
                segments.add(segment(entries, start, lastUser, callsByTurn, toolNames));
                segments.add(segment(entries, lastUser, innerCut, callsByTurn, toolNames));
                return new CompactionPlan(sizeBefore, previous, segments);
            }
        }
        int cut = firstBoundaryThatFits(entries, start, end, retentionChars, callsByTurn, toolNames);
        if (cut > 0) {
            return new CompactionPlan(sizeBefore, previous,
                    List.of(segment(entries, start, cut, callsByTurn, toolNames)));
        }
        return CompactionPlan.empty(sizeBefore, previous);
    }

    /**
     * 当前使用的每 token 字符数。
     *
     * @return 每 token 字符数
     */
    double charsPerToken() {
        return charsPerToken;
    }

    /**
     * 给用户输入加上来源标记。
     *
     * @param text 用户输入的原文
     * @return 带来源标记的内容
     */
    public static String withUserSource(String text) {
        return USER_SOURCE_MARKER + MARKER_SEPARATOR + text;
    }

    /**
     * 给用户插话加上来源标记。
     *
     * @param text 插话原文
     * @return 带来源标记的内容
     */
    public static String withInterjectionSource(String text) {
        return INTERJECTION_SOURCE_MARKER + MARKER_SEPARATOR + text;
    }

    /**
     * 给业务对象快照加上来源标记。
     *
     * @param text 快照正文
     * @return 带来源标记的内容
     */
    public static String withBusinessSource(String text) {
        return BUSINESS_SOURCE_MARKER + MARKER_SEPARATOR + text;
    }

    /**
     * 给短期摘要加上来源标记。
     *
     * @param text 摘要正文
     * @return 带来源标记的内容
     */
    public static String withSummarySource(String text) {
        return SUMMARY_SOURCE_MARKER + MARKER_SEPARATOR + text;
    }

    /**
     * 给工具结果加上来源标记，标出是哪个工具的哪次调用返回的内容。
     *
     * @param toolName 工具名
     * @param callId   调用标识
     * @param content  工具结果原文
     * @return 带来源标记的内容
     */
    public static String withToolSource(String toolName, String callId, String content) {
        return SOURCE_PREFIX + "工具 " + toolName + " 的返回，调用 " + callId + SOURCE_SUFFIX
                + MARKER_SEPARATOR + content;
    }

    /**
     * 在系统提示词里追加一个分区，并记一条来源。正文为空时什么都不做。
     *
     * @param prompt 正在构造的系统提示词
     * @param sources 来源清单
     * @param partition 分区
     * @param source 来源说明
     * @param text 分区正文
     */
    private static void appendSection(StringBuilder prompt, List<ContextSource> sources, ContextPartition partition,
            String source, String text) {
        if (text == null || text.isBlank()) {
            return;
        }
        if (prompt.length() > 0) {
            prompt.append(SECTION_GAP);
        }
        prompt.append(SECTION_LEFT).append(partition.title()).append(SECTION_RIGHT)
                .append(SECTION_NEWLINE).append(text);
        sources.add(new ContextSource(partition.code(), source, text.length(), false));
    }

    /**
     * 追加技能目录：只给名称与描述，正文按需加载。描述进入系统指令分区，按受信内容对待。
     *
     * @param prompt 正在构造的系统提示词
     * @param sources 来源清单
     */
    private void appendSkillCatalog(StringBuilder prompt, List<ContextSource> sources) {
        if (advertisedSkills.isEmpty()) {
            return;
        }
        StringBuilder catalog = new StringBuilder();
        for (SkillCatalog.Skill skill : advertisedSkills) {
            if (catalog.length() > 0) {
                catalog.append('\n');
            }
            catalog.append("- ").append(skill.name()).append("：").append(skill.description());
        }
        appendSection(prompt, sources, ContextPartition.SKILL_CATALOG, "技能目录", catalog.toString());
    }

    /**
     * 追加已加载技能：正文从条目重放，每次请求重新得到，不参与压缩；被卸载的技能留下标记。
     *
     * @param prompt  正在构造的系统提示词
     * @param sources 来源清单
     * @param entries 已落库的条目
     */
    private void appendLoadedSkills(StringBuilder prompt, List<ContextSource> sources, List<Entry> entries) {
        LoadedSkills loaded = loadedSkills(entries);
        if (loaded.bodies().isEmpty() && loaded.unloaded().isEmpty()) {
            return;
        }
        StringBuilder section = new StringBuilder();
        loaded.bodies().forEach((name, body) -> {
            if (section.length() > 0) {
                section.append(SECTION_GAP);
            }
            section.append("【技能：").append(name).append(SECTION_RIGHT).append(SECTION_NEWLINE).append(body);
        });
        loaded.unloaded().forEach((name, reason) -> {
            if (section.length() > 0) {
                section.append(SECTION_NEWLINE);
            }
            section.append("【技能未加载：").append(name).append("（").append(reason).append("）").append(SECTION_RIGHT);
        });
        appendSection(prompt, sources, ContextPartition.LOADED_SKILLS, "已加载技能", section.toString());
    }

    /**
     * 从条目重放已加载技能与未加载标记：加载覆盖同名旧正文，卸载移除正文并留下原因。
     *
     * @param entries 已落库的条目
     * @return 已加载正文与未加载标记
     */
    private static LoadedSkills loadedSkills(List<Entry> entries) {
        Map<String, String> bodies = new LinkedHashMap<>();
        Map<String, String> unloaded = new LinkedHashMap<>();
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.SkillLoaded loaded) {
                bodies.remove(loaded.name());
                bodies.put(loaded.name(), loaded.body());
                unloaded.remove(loaded.name());
            } else if (entry.payload() instanceof EntryPayload.SkillUnloaded dropped) {
                bodies.remove(dropped.name());
                unloaded.put(dropped.name(), dropped.reason());
            }
        }
        return new LoadedSkills(bodies, unloaded);
    }

    /**
     * 追加业务对象快照：先看必需分区与近期条目占了多少空间，再把剩下的额度让给它，超长时保留头尾。
     *
     * @param messages 对话消息
     * @param sources 来源清单
     * @param snapshot 业务对象快照，没有时为空
     * @param available 已经为它算好的可用字符数
     */
    private void appendBusinessSnapshot(List<ModelMessage> messages, List<ContextSource> sources, String snapshot,
            int available) {
        if (snapshot == null || snapshot.isBlank()) {
            return;
        }
        int limit = Math.min(ContextPartition.BUSINESS_SNAPSHOT.budgetChars(), available);
        if (limit <= 0) {
            return;
        }
        String shown = snapshot;
        boolean truncated = false;
        if (snapshot.length() > limit) {
            if (limit < MIN_TRUNCATED_CHARS) {
                return;
            }
            shown = truncateHeadTail(snapshot, limit, snapshot.length());
            truncated = true;
        }
        messages.add(ModelMessage.user(withBusinessSource(shown)));
        sources.add(new ContextSource(ContextPartition.BUSINESS_SNAPSHOT.code(),
                ContextPartition.BUSINESS_SNAPSHOT.title(), shown.length(), truncated));
    }

    /**
     * 追加短期摘要：一条带来源标记的用户消息，放在近期条目前面。
     *
     * @param messages 对话消息
     * @param sources  来源清单
     * @param summary  最近的摘要，没有时为空
     */
    private static void appendSummary(List<ModelMessage> messages, List<ContextSource> sources,
            LatestSummary summary) {
        if (summary == null || summary.payload().text().isBlank()) {
            return;
        }
        String text = summary.payload().text();
        messages.add(ModelMessage.user(withSummarySource(text)));
        sources.add(new ContextSource(ContextPartition.SUMMARY.code(),
                "摘要条目 #" + summary.entry().seq(), text.length(), false));
    }

    /**
     * 由条目投影出对话消息。生命周期条目与摘要条目不进入消息；工具结果超长时保留头尾。
     *
     * @param entries     条目，按顺序号升序
     * @param callsByTurn 回合序号到工具调用的映射
     * @param toolNames   调用标识到工具名的映射
     * @param truncated   是否出现过工具结果截断的标记
     * @return 对话消息
     */
    private List<ModelMessage> messages(List<Entry> entries, Map<TurnKey, List<ToolCall>> callsByTurn,
            Map<CallKey, String> toolNames, boolean[] truncated) {
        Map<TurnKey, List<Entry>> resultsByTurn = new LinkedHashMap<>();
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.ToolResult) {
                resultsByTurn.computeIfAbsent(new TurnKey(entry.runId(), entry.turnNo()),
                        ignored -> new ArrayList<>()).add(entry);
            }
        }
        Set<Long> emitted = new HashSet<>(entries.size());
        List<ModelMessage> messages = new ArrayList<>(entries.size());
        for (Entry entry : entries) {
            EntryPayload payload = entry.payload();
            if (payload instanceof EntryPayload.UserMessage user) {
                messages.add(ModelMessage.user(user.interjection()
                        ? withInterjectionSource(user.text()) : withUserSource(user.text())));
            } else if (payload instanceof EntryPayload.AssistantMessage assistant) {
                TurnKey key = new TurnKey(entry.runId(), entry.turnNo());
                messages.add(ModelMessage.assistant(assistant.text(), callsByTurn.getOrDefault(key, List.of())));
                List<Entry> results = resultsByTurn.getOrDefault(key, List.of());
                results.stream().sorted(toolResultOrder()).forEach(result -> {
                    appendToolResult(messages, result, toolNames, truncated);
                    emitted.add(result.seq());
                });
            } else if (payload instanceof EntryPayload.ToolResult && !emitted.contains(entry.seq())) {
                appendToolResult(messages, entry, toolNames, truncated);
            }
        }
        return messages;
    }

    /**
     * 工具结果的装配顺序：并行批次按源序号，旧数据按条目顺序号。
     *
     * @return 比较器
     */
    private static Comparator<Entry> toolResultOrder() {
        return (left, right) -> {
            int leftIndex = sourceIndex(left);
            int rightIndex = sourceIndex(right);
            if (leftIndex >= 0 && rightIndex >= 0) {
                return Integer.compare(leftIndex, rightIndex);
            }
            if (leftIndex >= 0) {
                return -1;
            }
            if (rightIndex >= 0) {
                return 1;
            }
            return Long.compare(left.seq(), right.seq());
        };
    }

    /**
     * 一条工具结果的源序号，旧数据或顺序执行时为 -1。
     *
     * @param entry 条目
     * @return 源序号
     */
    private static int sourceIndex(Entry entry) {
        return ((EntryPayload.ToolResult) entry.payload()).sourceIndex();
    }

    /**
     * 追加一条工具结果消息，超长时保留头尾。
     *
     * @param messages  对话消息
     * @param entry     工具结果条目
     * @param toolNames 调用标识到工具名的映射
     * @param truncated 是否出现过工具结果截断的标记
     */
    private void appendToolResult(List<ModelMessage> messages, Entry entry,
            Map<CallKey, String> toolNames, boolean[] truncated) {
        EntryPayload.ToolResult result = (EntryPayload.ToolResult) entry.payload();
        String toolName = toolNames.getOrDefault(new CallKey(entry.runId(), result.callId()), UNKNOWN_TOOL);
        boolean cut = result.truncated() || result.content().length() > toolResultCharBudget;
        String content = result.content().length() > toolResultCharBudget
                ? truncateHeadTail(result.content(), toolResultCharBudget, result.content().length())
                : result.content();
        truncated[0] = truncated[0] || cut;
        messages.add(ModelMessage.toolResult(result.callId(),
                withToolSource(toolName, result.callId(), content)));
    }

    /**
     * 找出最近一条摘要。
     *
     * @param entries 条目，按顺序号升序
     * @return 最近的摘要，没有时为空
     */
    private static LatestSummary latestSummary(List<Entry> entries) {
        LatestSummary latest = null;
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.SummaryCompaction summary) {
                latest = new LatestSummary(entry, summary);
            }
        }
        return latest;
    }

    /**
     * 自最近摘要的保留边界起取近期条目。边界落在一对工具调用中间时，回退到产生这次调用的助手消息，
     * 保证调用与结果不被拆开。
     *
     * @param entries 全部条目，按顺序号升序
     * @param summary 最近的摘要，没有时为空
     * @return 近期条目
     */
    private static List<Entry> recentEntries(List<Entry> entries, LatestSummary summary) {
        return new ArrayList<>(entries.subList(retainedFrom(entries, summary), entries.size()));
    }

    /**
     * 最近摘要的保留边界在条目列表里的下标，并按工具配对向前回退。
     *
     * @param entries 全部条目，按顺序号升序
     * @param summary 最近的摘要，没有时为空
     * @return 近期条目的起始下标
     */
    private static int retainedFrom(List<Entry> entries, LatestSummary summary) {
        long boundary = summary == null ? 0L : summary.payload().firstRetainedSeq();
        int start = 0;
        while (start < entries.size() && entries.get(start).seq() < boundary) {
            start++;
        }
        return includeToolPartner(entries, start);
    }

    /**
     * 边界落在工具调用或结果上时，回退到同一回合的助手消息。
     *
     * @param entries 全部条目
     * @param start 边界所在的下标
     * @return 调整后的起始下标
     */
    private static int includeToolPartner(List<Entry> entries, int start) {
        if (start >= entries.size()) {
            return start;
        }
        EntryPayload first = entries.get(start).payload();
        if (!(first instanceof EntryPayload.ToolCallRequest) && !(first instanceof EntryPayload.ToolResult)) {
            return start;
        }
        RunId runId = entries.get(start).runId();
        int turnNo = entries.get(start).turnNo();
        for (int index = start - 1; index >= 0; index--) {
            Entry candidate = entries.get(index);
            if (candidate.runId().equals(runId) && candidate.turnNo() == turnNo
                    && candidate.payload() instanceof EntryPayload.AssistantMessage) {
                return index;
            }
        }
        return start;
    }

    /**
     * 一段条目投影成消息之后的字符数。
     *
     * @param entries     全部条目
     * @param from        起始下标，含
     * @param to          结束下标，不含
     * @param callsByTurn 回合序号到工具调用的映射
     * @param toolNames   调用标识到工具名的映射
     * @return 字符数
     */
    private int charsBetween(List<Entry> entries, int from, int to,
            Map<TurnKey, List<ToolCall>> callsByTurn, Map<CallKey, String> toolNames) {
        boolean[] truncated = new boolean[1];
        return messageChars(messages(entries.subList(from, to), callsByTurn, toolNames, truncated));
    }

    /**
     * 保留边界之后最后一条用户消息的下标。
     *
     * @param entries 全部条目
     * @param start   保留边界
     * @param end     结束下标
     * @return 下标，没有用户消息时为 -1
     */
    private static int lastUser(List<Entry> entries, int start, int end) {
        int found = -1;
        for (int index = start; index < end; index++) {
            if (entries.get(index).payload() instanceof EntryPayload.UserMessage) {
                found = index;
            }
        }
        return found;
    }

    /**
     * 用户消息段内第一个足以让尾部落回保留预算的助手消息下标。
     *
     * @param entries        全部条目
     * @param from           用户消息的下标
     * @param end            结束下标
     * @param retentionChars 保留预算的字符数
     * @param callsByTurn    回合序号到工具调用的映射
     * @param toolNames      调用标识到工具名的映射
     * @return 下标，没有合适的助手消息时为 -1
     */
    private int firstAssistantThatFits(List<Entry> entries, int from, int end, int retentionChars,
            Map<TurnKey, List<ToolCall>> callsByTurn, Map<CallKey, String> toolNames) {
        for (int index = from + 1; index < end; index++) {
            if (entries.get(index).payload() instanceof EntryPayload.AssistantMessage
                    && charsBetween(entries, index, end, callsByTurn, toolNames) <= retentionChars) {
                return index;
            }
        }
        return -1;
    }

    /**
     * 保留边界之后第一个用户或助手消息的切点，使尾部落回保留预算。
     *
     * @param entries        全部条目
     * @param start          保留边界
     * @param end            结束下标
     * @param retentionChars 保留预算的字符数
     * @param callsByTurn    回合序号到工具调用的映射
     * @param toolNames      调用标识到工具名的映射
     * @return 下标，没有合适的切点时为 -1
     */
    private int firstBoundaryThatFits(List<Entry> entries, int start, int end, int retentionChars,
            Map<TurnKey, List<ToolCall>> callsByTurn, Map<CallKey, String> toolNames) {
        for (int index = start + 1; index < end; index++) {
            if (isMessageBoundary(entries.get(index).payload())
                    && charsBetween(entries, start, index, callsByTurn, toolNames) > 0
                    && charsBetween(entries, index, end, callsByTurn, toolNames) <= retentionChars) {
                return index;
            }
        }
        return -1;
    }

    /**
     * 内容是不是可以落切点的消息：用户或助手消息。工具调用与结果不能作为切点。
     *
     * @param payload 条目内容
     * @return 是消息边界时为 true
     */
    private static boolean isMessageBoundary(EntryPayload payload) {
        return payload instanceof EntryPayload.UserMessage || payload instanceof EntryPayload.AssistantMessage;
    }

    /**
     * 由一段条目构造一个摘要段，保留位置是结束下标对应的条目。
     *
     * @param entries     全部条目
     * @param from        起始下标，含
     * @param to          结束下标，不含，也是保留位置的开始
     * @param callsByTurn 回合序号到工具调用的映射
     * @param toolNames   调用标识到工具名的映射
     * @return 摘要段
     */
    private CompactionPlan.Segment segment(List<Entry> entries, int from, int to,
            Map<TurnKey, List<ToolCall>> callsByTurn, Map<CallKey, String> toolNames) {
        boolean[] truncated = new boolean[1];
        List<ModelMessage> messages = messages(entries.subList(from, to), callsByTurn, toolNames, truncated);
        return new CompactionPlan.Segment(entries.get(to).seq(), messages);
    }

    /**
     * 一组消息里正文与工具调用的字符数。
     *
     * @param messages 对话消息
     * @return 字符数
     */
    private static int messageChars(List<ModelMessage> messages) {
        int chars = 0;
        for (ModelMessage message : messages) {
            chars += message.content().length();
            for (ToolCall call : message.toolCalls()) {
                chars += call.toolName().length() + call.arguments().length();
            }
        }
        return chars;
    }

    /**
     * 工具描述占用的字符数。
     *
     * @param tools 工具描述
     * @return 字符数
     */
    private static int toolChars(List<ToolSpec> tools) {
        int chars = 0;
        for (ToolSpec tool : tools) {
            chars += tool.name().length() + tool.description().length() + tool.parametersJson().length();
        }
        return chars;
    }

    /**
     * 摘要消息占用的字符数，含来源标记与换行。
     *
     * @param summary 最近的摘要，没有时为空
     * @return 字符数
     */
    private static int summaryMessageChars(LatestSummary summary) {
        if (summary == null || summary.payload().text().isBlank()) {
            return 0;
        }
        return SUMMARY_SOURCE_MARKER.length() + MARKER_SEPARATOR.length() + summary.payload().text().length();
    }

    /**
     * 保留头尾的截断：结果长度不超过限额，中间插入带原文长度的标记。
     *
     * @param text          原文
     * @param limit         截断后的字符上限
     * @param originalChars 原文的字符数
     * @return 截断后的文本
     */
    private static String truncateHeadTail(String text, int limit, int originalChars) {
        String marker = TRUNCATED_HEAD + originalChars + TRUNCATED_TAIL;
        if (limit <= marker.length()) {
            return marker.substring(0, limit);
        }
        int keep = limit - marker.length();
        int head = keep / 2;
        int tail = keep - head;
        return text.substring(0, head) + marker + text.substring(text.length() - tail);
    }

    /**
     * 按回合收集工具调用，供助手消息还原。
     *
     * @param entries 已落库的条目
     * @return 回合序号到工具调用的映射
     */
    private static Map<TurnKey, List<ToolCall>> callsByTurn(List<Entry> entries) {
        Map<TurnKey, List<ToolCall>> calls = new HashMap<>(entries.size());
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.ToolCallRequest call) {
                TurnKey key = new TurnKey(entry.runId(), entry.turnNo());
                calls.computeIfAbsent(key, ignored -> new ArrayList<>(CALL_CAPACITY))
                        .add(new ToolCall(call.callId(), call.toolName(), call.arguments()));
            }
        }
        return calls;
    }

    /**
     * 按运行与调用标识收集工具名，供工具结果标注来源。
     *
     * @param entries 已落库的条目
     * @return 调用到工具名的映射
     */
    private static Map<CallKey, String> toolNames(List<Entry> entries) {
        Map<CallKey, String> names = new HashMap<>(entries.size());
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.ToolCallRequest call) {
                names.put(new CallKey(entry.runId(), call.callId()), call.toolName());
            }
        }
        return names;
    }

    /**
     * 最近的摘要：摘要条目与它带的位置。
     *
     * @param entry   摘要条目
     * @param payload 摘要内容
     */
    private record LatestSummary(Entry entry, EntryPayload.SummaryCompaction payload) {
    }

    /**
     * 一次运行里的一个回合，用来把工具调用归回对应的助手消息。
     *
     * @param runId  运行标识
     * @param turnNo 回合序号
     * @author liushuo
     * @date 2026/12/06
     */
    private record TurnKey(RunId runId, int turnNo) {
    }

    /**
     * 一次运行里的一次工具调用，用来把工具结果归回它来自的工具。
     *
     * @param runId  运行标识
     * @param callId 调用标识
     * @author liushuo
     * @date 2026/12/06
     */
    private record CallKey(RunId runId, String callId) {
    }

    /**
     * 从条目重放出的已加载技能：正文按加载顺序，未加载标记按卸载顺序。
     *
     * @param bodies   技能名到正文
     * @param unloaded 技能名到卸载原因
     */
    private record LoadedSkills(Map<String, String> bodies, Map<String, String> unloaded) {
    }
}
