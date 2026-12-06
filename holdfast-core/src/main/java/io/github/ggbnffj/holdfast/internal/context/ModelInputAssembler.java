package io.github.ggbnffj.holdfast.internal.context;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolSpec;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 模型输入装配：由条目投影出这一次真正发给模型的内容。
 *
 * 职责说明：
 * 条目是事实，模型输入是投影，两者分开：事实不可裁剪，输入可以裁剪。目前把系统提示词、工具描述与按顺序排列的
 * 用户条目、助手条目、工具调用与工具结果交给模型，生命周期条目不进入模型输入。工具调用按运行与回合归到对应的
 * 助手消息，工具结果按调用标识与调用配对；同一会话里不同运行的回合不会混在一起。
 * 用户输入与工具结果属于外部内容，进入模型输入时加来源标记，条目本身保持原样。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上，仅供编排层使用。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class ModelInputAssembler {

    /** 一个回合里的工具调用通常不超过两个，列表按这个容量起步。 */
    private static final int CALL_CAPACITY = 2;

    /** 外部内容来源标记的固定前缀。 */
    private static final String SOURCE_PREFIX = "【外部内容：";

    /** 外部内容来源标记的固定后缀。 */
    private static final String SOURCE_SUFFIX = "】";

    /** 用户输入进入模型输入时的来源标记。 */
    private static final String USER_SOURCE_MARKER = SOURCE_PREFIX + "用户输入" + SOURCE_SUFFIX;

    /** 用户插话进入模型输入时的来源标记。 */
    private static final String INTERJECTION_SOURCE_MARKER = SOURCE_PREFIX + "用户插话" + SOURCE_SUFFIX;

    /** 来源标记与正文之间的换行。 */
    private static final String MARKER_SEPARATOR = "\n";

    /** 找不到工具调用对应的工具名时的占位。 */
    private static final String UNKNOWN_TOOL = "未知工具";

    /**
     * 创建一个装配器，它不带状态，可以复用。
     */
    public ModelInputAssembler() {
    }

    /**
     * 由智能体定义、会话条目与工具描述装配模型输入。
     *
     * @param definition 智能体定义
     * @param entries    已落库的条目，按顺序号升序
     * @param tools      模型可见的工具描述
     * @return 模型输入
     */
    public ModelRequest assemble(AgentDefinition definition, List<Entry> entries, List<ToolSpec> tools) {
        Map<TurnKey, List<ToolCall>> callsByTurn = callsByTurn(entries);
        Map<CallKey, String> toolNames = toolNames(entries);
        List<ModelMessage> messages = new ArrayList<>(entries.size());
        for (Entry entry : entries) {
            EntryPayload payload = entry.payload();
            if (payload instanceof EntryPayload.UserMessage user) {
                messages.add(ModelMessage.user(user.interjection()
                        ? withInterjectionSource(user.text()) : withUserSource(user.text())));
            } else if (payload instanceof EntryPayload.AssistantMessage assistant) {
                TurnKey key = new TurnKey(entry.runId(), entry.turnNo());
                messages.add(ModelMessage.assistant(assistant.text(), callsByTurn.getOrDefault(key, List.of())));
            } else if (payload instanceof EntryPayload.ToolResult result) {
                String toolName = toolNames.getOrDefault(new CallKey(entry.runId(), result.callId()), UNKNOWN_TOOL);
                messages.add(ModelMessage.toolResult(result.callId(),
                        withToolSource(toolName, result.callId(), result.content())));
            }
        }
        return new ModelRequest(definition.systemPrompt(), messages, tools);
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
}
