package io.github.ggbnffj.holdfast.model.openai.internal;

import io.github.ggbnffj.holdfast.model.openai.ModelDiagnostics;
import io.github.ggbnffj.holdfast.model.openai.ModelLeniency;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * 事件内容归一器：把一条条事件数据拼成内核认识的片段。
 *
 * 职责说明：
 * 文本增量立即输出；工具调用的分片按调用下标累积，标识、名称与参数可以在不同事件里到达，流结束时
 * 才输出完整调用；结束原因与用量归一成完成片段。宽进严出：缺字段取默认值，未知事件忽略，
 * 每一处宽容经模型诊断接口报一条计数。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。一个实例只处理一条流，不做线程安全保护，由订阅方串行调用。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class OpenAiChunkNormalizer {

    /** 流结束标记。 */
    private static final String DONE_MARKER = "[DONE]";

    /** 事件里表示错误的对象键。 */
    private static final String ERROR_KEY = "error";

    /** 事件里的用量键。 */
    private static final String USAGE_KEY = "usage";

    /** 事件里的选择键。 */
    private static final String CHOICES_KEY = "choices";

    /** 事件里的增量键。 */
    private static final String DELTA_KEY = "delta";

    /** 事件里的内容键。 */
    private static final String CONTENT_KEY = "content";

    /** 事件里的工具调用键。 */
    private static final String TOOL_CALLS_KEY = "tool_calls";

    /** 事件里的结束原因键。 */
    private static final String FINISH_REASON_KEY = "finish_reason";

    /** 事件里的下标键。 */
    private static final String INDEX_KEY = "index";

    /** 工具调用里的标识键。 */
    private static final String ID_KEY = "id";

    /** 工具调用里的函数键。 */
    private static final String FUNCTION_KEY = "function";

    /** 工具调用里的名称键。 */
    private static final String NAME_KEY = "name";

    /** 工具调用里的参数键。 */
    private static final String ARGUMENTS_KEY = "arguments";

    /** 输入 token 的键。 */
    private static final String PROMPT_TOKENS_KEY = "prompt_tokens";

    /** 输出 token 的键。 */
    private static final String COMPLETION_TOKENS_KEY = "completion_tokens";

    /** 正常结束的原因文本。 */
    private static final String STOP_VALUE = "stop";

    /** 长度截断的原因文本。 */
    private static final String LENGTH_VALUE = "length";

    /** 工具调用的原因文本。 */
    private static final String TOOL_CALLS_VALUE = "tool_calls";

    /** 旧版工具调用的原因文本。 */
    private static final String FUNCTION_CALL_VALUE = "function_call";

    /** 内容过滤的原因文本。 */
    private static final String CONTENT_FILTER_VALUE = "content_filter";

    /** 补出来的调用标识前缀。 */
    private static final String SYNTHETIC_ID_PREFIX = "call_";

    /** 缺参数时使用的空对象。 */
    private static final String EMPTY_ARGUMENTS = "{}";

    /** 零 token 数。 */
    private static final int ZERO_TOKENS = 0;

    /** 第一个调用下标。 */
    private static final int FIRST_INDEX = 0;

    /** JSON 编解码端口。 */
    private final JsonCodec codec;

    /** 宽容事件接收方。 */
    private final ModelDiagnostics diagnostics;

    /** 按下标累积的工具调用。 */
    private final Map<Integer, PartialCall> calls = new TreeMap<>();

    /** 调用标识到下标，用来把缺下标的后续分片并到已有调用上。 */
    private final Map<String, Integer> indexes = new TreeMap<>();

    /** 下一个可用的调用下标。 */
    private int nextIndex = FIRST_INDEX;

    /** 累计用量。 */
    private Usage usage = Usage.NONE;

    /** 是否见过可用用量。 */
    private boolean usageSeen;

    /** 是否已经为用量记过宽容。 */
    private boolean usageCounted;

    /** 是否见过非空的结束原因值。 */
    private boolean finishReasonValueSeen;

    /** 归一后的结束原因。 */
    private FinishReason reason = FinishReason.STOP;

    /** 是否见过至少一个可解析事件。 */
    private boolean sawEvent;

    /** 流是否已经归一完毕。 */
    private boolean finished;

    /**
     * 用 JSON 编解码端口与宽容事件接收方构造。
     *
     * @param codec       JSON 编解码端口
     * @param diagnostics 宽容事件接收方
     */
    OpenAiChunkNormalizer(JsonCodec codec, ModelDiagnostics diagnostics) {
        this.codec = codec;
        this.diagnostics = diagnostics;
    }

    /**
     * 处理一条事件数据。
     *
     * @param data 事件数据
     * @return 已经可以输出的片段，以及流是否到此结束
     */
    @SuppressWarnings("unchecked")
    Result accept(String data) {
        if (finished) {
            return Result.EMPTY;
        }
        if (data.isBlank()) {
            diagnostics.lenient(ModelLeniency.UNKNOWN_EVENT);
            return Result.EMPTY;
        }
        if (DONE_MARKER.equals(data.strip())) {
            if (!sawEvent) {
                throw new ModelException(ModelErrorCategory.UNPARSEABLE_RESPONSE, "模型流里没有可解析的事件");
            }
            finished = true;
            return new Result(finalChunks(), true);
        }
        Map<String, Object> payload;
        try {
            payload = codec.decode(data, Map.class);
        } catch (IllegalArgumentException exception) {
            throw new ModelException(ModelErrorCategory.UNPARSEABLE_RESPONSE, "模型流的事件不是合法 JSON",
                    exception);
        }
        if (payload == null) {
            throw new ModelException(ModelErrorCategory.UNPARSEABLE_RESPONSE, "模型流的事件不是对象");
        }
        sawEvent = true;
        Object error = payload.get(ERROR_KEY);
        if (error != null) {
            throw OpenAiErrors.fromStreamError(error);
        }
        boolean hasUsage = payload.containsKey(USAGE_KEY);
        if (hasUsage) {
            updateUsage(payload.get(USAGE_KEY));
        }
        List<ModelChunk> chunks = new ArrayList<>(1);
        Object choicesValue = payload.get(CHOICES_KEY);
        if (choicesValue instanceof List<?> choices && !choices.isEmpty()) {
            Map<String, Object> choice = mainChoice(choices);
            if (choice != null) {
                updateFinishReason(choice);
                updateDelta(choice, chunks);
            } else {
                diagnostics.lenient(ModelLeniency.UNKNOWN_EVENT);
            }
        } else if (!hasUsage) {
            diagnostics.lenient(ModelLeniency.UNKNOWN_EVENT);
        }
        return new Result(chunks, false);
    }

    /**
     * 流在结束原因出现之前就断了时，判断还能不能按完整响应收尾。
     *
     * @return 已经见过非空结束原因时为 true
     */
    boolean canCompleteAfterBreak() {
        return !finished && finishReasonValueSeen;
    }

    /**
     * 流在结束原因之后断开时，补出剩余的片段。
     *
     * @return 剩余的片段
     */
    List<ModelChunk> finishAfterBreak() {
        if (finished) {
            return List.of();
        }
        finished = true;
        return finalChunks();
    }

    /**
     * 流正常关闭但没有结束标记时收尾：见过结束原因就补齐片段，否则以连接失败终止。
     *
     * @return 剩余的片段
     */
    List<ModelChunk> finishAtEndOfStream() {
        if (finished) {
            return List.of();
        }
        if (!sawEvent) {
            throw new ModelException(ModelErrorCategory.UNPARSEABLE_RESPONSE, "模型流里没有可解析的事件");
        }
        if (!finishReasonValueSeen) {
            throw new ModelException(ModelErrorCategory.CONNECTION_FAILED, "模型流在完成片段之前中断");
        }
        finished = true;
        return finalChunks();
    }

    /**
     * 流是否已经归一完毕。
     *
     * @return 完毕时为 true
     */
    boolean isFinished() {
        return finished;
    }

    /**
     * 取主选择：优先下标为零的选择，没有时取第一个。
     *
     * @param choices 选择列表
     * @return 主选择，列表里没有对象时为空
     */
    private static Map<String, Object> mainChoice(List<?> choices) {
        Map<String, Object> first = null;
        for (Object element : choices) {
            if (!(element instanceof Map<?, ?> raw)) {
                continue;
            }
            Map<String, Object> choice = objectMap(raw);
            if (first == null) {
                first = choice;
            }
            Object index = choice.get(INDEX_KEY);
            if (index instanceof Number number && number.intValue() == FIRST_INDEX) {
                return choice;
            }
        }
        return first;
    }

    /**
     * 更新结束原因。
     *
     * @param choice 主选择
     */
    private void updateFinishReason(Map<String, Object> choice) {
        if (!choice.containsKey(FINISH_REASON_KEY)) {
            return;
        }
        Object value = choice.get(FINISH_REASON_KEY);
        if (value == null) {
            return;
        }
        finishReasonValueSeen = true;
        if (!(value instanceof String text)) {
            reason = FinishReason.UNKNOWN;
            diagnostics.lenient(ModelLeniency.UNKNOWN_FINISH_REASON);
            return;
        }
        switch (text.toLowerCase(Locale.ROOT)) {
            case STOP_VALUE -> reason = FinishReason.STOP;
            case LENGTH_VALUE -> reason = FinishReason.LENGTH;
            case TOOL_CALLS_VALUE, FUNCTION_CALL_VALUE -> reason = FinishReason.TOOL_CALLS;
            case CONTENT_FILTER_VALUE -> reason = FinishReason.CONTENT_FILTER;
            default -> {
                reason = FinishReason.UNKNOWN;
                diagnostics.lenient(ModelLeniency.UNKNOWN_FINISH_REASON);
            }
        }
    }

    /**
     * 处理增量里的文本与工具调用。
     *
     * @param choice 主选择
     * @param chunks 输出片段
     */
    private void updateDelta(Map<String, Object> choice, List<ModelChunk> chunks) {
        Object deltaValue = choice.get(DELTA_KEY);
        if (!(deltaValue instanceof Map<?, ?> raw)) {
            return;
        }
        Map<String, Object> delta = objectMap(raw);
        Object content = delta.get(CONTENT_KEY);
        if (content instanceof String text && !text.isEmpty()) {
            chunks.add(new ModelChunk.TextDelta(text));
        }
        Object callsValue = delta.get(TOOL_CALLS_KEY);
        if (callsValue instanceof List<?> fragments) {
            for (Object element : fragments) {
                if (element instanceof Map<?, ?> fragment) {
                    updateToolCall(objectMap(fragment));
                } else {
                    diagnostics.lenient(ModelLeniency.UNKNOWN_EVENT);
                }
            }
        }
    }

    /**
     * 累积一个工具调用分片。
     *
     * @param fragment 分片
     */
    private void updateToolCall(Map<String, Object> fragment) {
        String id = text(fragment.get(ID_KEY));
        Integer index = integer(fragment.get(INDEX_KEY));
        if (index == null) {
            if (id != null && indexes.containsKey(id)) {
                index = indexes.get(id);
            } else {
                index = nextIndex;
                diagnostics.lenient(ModelLeniency.MISSING_TOOL_INDEX);
            }
        }
        if (index >= nextIndex) {
            nextIndex = index + 1;
        }
        PartialCall call = calls.computeIfAbsent(index, key -> new PartialCall());
        if (id != null) {
            if (call.id.length() == 0) {
                call.id.append(id);
            }
            indexes.putIfAbsent(id, index);
        }
        Object functionValue = fragment.get(FUNCTION_KEY);
        if (!(functionValue instanceof Map<?, ?> rawFunction)) {
            return;
        }
        Map<String, Object> function = objectMap(rawFunction);
        String name = text(function.get(NAME_KEY));
        if (name != null && call.name.length() == 0) {
            call.name.append(name);
        }
        Object arguments = function.get(ARGUMENTS_KEY);
        if (arguments instanceof String text && !text.isEmpty()) {
            call.arguments.append(text);
            call.argumentsSeen = true;
        }
    }

    /**
     * 更新用量；结构不完整时取默认值并记一条宽容。
     *
     * @param value 用量对象
     */
    private void updateUsage(Object value) {
        if (!(value instanceof Map<?, ?> raw)) {
            countMissingUsage();
            return;
        }
        Map<String, Object> map = objectMap(raw);
        Object inputValue = map.get(PROMPT_TOKENS_KEY);
        Object outputValue = map.get(COMPLETION_TOKENS_KEY);
        Integer input = integer(inputValue);
        Integer output = integer(outputValue);
        usage = new Usage(input == null ? ZERO_TOKENS : Math.max(ZERO_TOKENS, input),
                output == null ? ZERO_TOKENS : Math.max(ZERO_TOKENS, output));
        usageSeen = true;
        if (input == null || output == null) {
            countMissingUsage();
        }
    }

    /**
     * 记一条缺用量的宽容，只记一次。
     */
    private void countMissingUsage() {
        if (!usageCounted) {
            diagnostics.lenient(ModelLeniency.MISSING_USAGE);
            usageCounted = true;
        }
    }

    /**
     * 生成收尾片段：拼接完整的工具调用，最后是完成片段。
     *
     * @return 收尾片段
     */
    private List<ModelChunk> finalChunks() {
        if (!finishReasonValueSeen) {
            diagnostics.lenient(ModelLeniency.MISSING_FINISH_REASON);
        }
        if (!usageSeen) {
            countMissingUsage();
            usage = Usage.NONE;
        }
        List<ModelChunk> chunks = new ArrayList<>(calls.size() + 1);
        for (Map.Entry<Integer, PartialCall> entry : calls.entrySet()) {
            PartialCall call = entry.getValue();
            if (call.name.length() == 0) {
                diagnostics.lenient(ModelLeniency.INCOMPLETE_TOOL_CALL);
                continue;
            }
            String callId = call.id.toString();
            if (callId.isEmpty()) {
                callId = SYNTHETIC_ID_PREFIX + entry.getKey();
                diagnostics.lenient(ModelLeniency.MISSING_TOOL_ID);
            }
            String arguments = call.argumentsSeen ? call.arguments.toString() : EMPTY_ARGUMENTS;
            if (!call.argumentsSeen) {
                diagnostics.lenient(ModelLeniency.INCOMPLETE_TOOL_CALL);
            }
            chunks.add(new ModelChunk.ToolCallRequest(new ToolCall(callId, call.name.toString(), arguments)));
        }
        chunks.add(new ModelChunk.Completed(usage, reason));
        return chunks;
    }

    /**
     * 取非空白字符串。
     *
     * @param value 值
     * @return 非空白字符串，否则为空
     */
    private static String text(Object value) {
        if (value instanceof String string && !string.isBlank()) {
            return string;
        }
        return null;
    }

    /**
     * 取整数值。
     *
     * @param value 值
     * @return 整数值，不是数字时为空
     */
    private static Integer integer(Object value) {
        return value instanceof Number number ? Integer.valueOf(number.intValue()) : null;
    }

    /**
     * 把已经确认是对象的值转成字符串键的对象。
     *
     * @param value 值
     * @return 对象
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> objectMap(Object value) {
        return (Map<String, Object>) value;
    }

    /**
     * 一次事件的处理结果。
     *
     * @param chunks 可以输出的片段
     * @param done   流是否到此结束
     */
    record Result(List<ModelChunk> chunks, boolean done) {

        /** 没有片段、流未结束的结果。 */
        static final Result EMPTY = new Result(List.of(), false);
    }

    /**
     * 一路工具调用的累积状态。
     */
    private static final class PartialCall {

        /** 调用标识。 */
        private final StringBuilder id = new StringBuilder();

        /** 工具名。 */
        private final StringBuilder name = new StringBuilder();

        /** 参数片段。 */
        private final StringBuilder arguments = new StringBuilder();

        /** 是否见过非空参数。 */
        private boolean argumentsSeen;
    }
}
