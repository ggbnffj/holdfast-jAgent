package io.github.ggbnffj.holdfast.testing;

import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 轻量 JSON 编解码器：只用 JDK，实现条目内容、配置快照与用量的互转，供存储契约测试使用。
 *
 * 职责说明：
 * 实现 JSON 端口。编码支持条目内容、配置快照、用量，以及键为字符串的对象、数组、字符串、数字、布尔与 null，
 * 后一组供适配器的协议请求体使用；解码支持条目内容、配置快照、用量、配置快照哈希、运行状态、结束原因与对象。
 * 解析器只覆盖这些载荷需要的 JSON 子集：对象、数组、字符串、数字、布尔与 null。
 *
 * 约束说明：
 * 这是测试替身，不追求通用性；遇到不支持的类会抛出 IllegalArgumentException 并说明类型。
 * 生产环境由 spring-boot-starter 中的 Jackson 2 适配提供实现。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class SimpleJsonCodec implements JsonCodec {

    /** 不支持的类型。 */
    private static final String UNSUPPORTED = "轻量 JSON 编解码器不支持这个类型：";

    /** JSON 文本不合法。 */
    private static final String INVALID = "JSON 文本不合法：";

    /** 对象里键值对的初始容量。 */
    private static final int OBJECT_CAPACITY = 8;

    /** 字段分隔符。 */
    private static final char FIELD_SEPARATOR = ',';

    /**
     * 把条目内容、用量、配置快照或通用的 JSON 值编码成 JSON 文本。
     *
     * @param value 要编码的对象
     * @return JSON 文本
     * @throws IllegalArgumentException 不支持该类型
     */
    @Override
    public String encode(Object value) {
        if (value instanceof EntryPayload payload) {
            return encodePayload(payload);
        }
        if (value instanceof ConfigSnapshot snapshot) {
            return encodeConfigSnapshot(snapshot);
        }
        if (value instanceof Usage usage) {
            return encodeUsage(usage);
        }
        return encodeValue(value);
    }

    /**
     * 把通用的 JSON 值编码成文本：对象、数组、字符串、数字、布尔与 null。
     *
     * @param value 要编码的值
     * @return JSON 文本
     * @throws IllegalArgumentException 值的类型不在 JSON 的子集里，或对象的键不是字符串
     */
    private static String encodeValue(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof String text) {
            return quote(text);
        }
        if (value instanceof Boolean || value instanceof Number) {
            return String.valueOf(value);
        }
        if (value instanceof Map<?, ?> map) {
            List<String> fields = new ArrayList<>(map.size());
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (!(entry.getKey() instanceof String name)) {
                    throw new IllegalArgumentException(UNSUPPORTED + "对象的键必须是字符串");
                }
                fields.add(field(name, entry.getValue()));
            }
            return "{" + String.join(",", fields) + "}";
        }
        if (value instanceof List<?> list) {
            List<String> items = new ArrayList<>(list.size());
            for (Object element : list) {
                items.add(encodeValue(element));
            }
            return "[" + String.join(",", items) + "]";
        }
        throw new IllegalArgumentException(UNSUPPORTED + value.getClass().getName());
    }

    /**
     * 一个键值对，值递归编码。
     *
     * @param name  字段名
     * @param value 字段值
     * @return JSON 片段
     */
    private static String field(String name, Object value) {
        return quote(name) + ":" + encodeValue(value);
    }

    /**
     * 把 JSON 文本解码成指定类型的对象。
     *
     * @param json JSON 文本
     * @param type 目标类型
     * @param <T>  目标类型
     * @return 解码后的对象
     * @throws IllegalArgumentException JSON 不合法，或不支持该类型
     */
    @Override
    public <T> T decode(String json, Class<T> type) {
        Map<String, Object> object = new Parser(json).parseObject();
        Object decoded;
        if (type == EntryPayload.SessionCreated.class) {
            decoded = new EntryPayload.SessionCreated(text(object, "agentKey"));
        } else if (type == EntryPayload.RunStarted.class) {
            decoded = new EntryPayload.RunStarted(new ConfigSnapshotHash(text(object, "configHash")));
        } else if (type == EntryPayload.RunResumed.class) {
            decoded = new EntryPayload.RunResumed();
        } else if (type == EntryPayload.UserMessage.class) {
            decoded = new EntryPayload.UserMessage(text(object, "text"),
                    Boolean.TRUE.equals(object.get("interjection")));
        } else if (type == EntryPayload.AssistantMessage.class) {
            decoded = new EntryPayload.AssistantMessage(text(object, "text"), usage(object), finishReason(object));
        } else if (type == EntryPayload.ToolCallRequest.class) {
            decoded = new EntryPayload.ToolCallRequest(text(object, "callId"), text(object, "toolName"),
                    text(object, "arguments"), RiskLevel.valueOf(text(object, "riskLevel")));
        } else if (type == EntryPayload.ToolResult.class) {
            decoded = new EntryPayload.ToolResult(text(object, "callId"),
                    ToolStatus.valueOf(text(object, "status")), text(object, "content"),
                    bool(object, "truncated"));
        } else if (type == EntryPayload.RunFinished.class) {
            RunStatus status = RunStatus.valueOf(text(object, "status"));
            FinishCause cause = FinishCause.valueOf(text(object, "cause"));
            decoded = new EntryPayload.RunFinished(status, cause, usage(object));
        } else if (type == EntryPayload.SummaryCompaction.class) {
            decoded = new EntryPayload.SummaryCompaction(text(object, "text"), number(object, "firstRetainedSeq"),
                    number(object, "sizeBefore"), usage(object));
        } else if (type == ConfigSnapshot.class) {
            decoded = configSnapshot(object);
        } else if (type == Usage.class) {
            decoded = usage(object);
        } else if (type == Map.class) {
            decoded = object;
        } else {
            throw new IllegalArgumentException(UNSUPPORTED + type.getName());
        }
        return type.cast(decoded);
    }

    /**
     * 编码一种条目内容。
     *
     * @param payload 条目内容
     * @return JSON 文本
     */
    private static String encodePayload(EntryPayload payload) {
        List<String> fields = new ArrayList<>(OBJECT_CAPACITY);
        if (payload instanceof EntryPayload.SessionCreated created) {
            fields.add(field("agentKey", created.agentKey()));
        } else if (payload instanceof EntryPayload.RunStarted started) {
            fields.add(field("configHash", started.configHash().value()));
        } else if (payload instanceof EntryPayload.RunResumed) {
            return "{}";
        } else if (payload instanceof EntryPayload.UserMessage message) {
            fields.add(field("text", message.text()));
            fields.add("\"interjection\":" + message.interjection());
        } else if (payload instanceof EntryPayload.AssistantMessage message) {
            fields.add(field("text", message.text()));
            fields.add("\"usage\":" + encodeUsage(message.usage()));
            fields.add(field("finishReason", message.finishReason().name()));
        } else if (payload instanceof EntryPayload.ToolCallRequest call) {
            fields.add(field("callId", call.callId()));
            fields.add(field("toolName", call.toolName()));
            fields.add(field("arguments", call.arguments()));
            fields.add(field("riskLevel", call.riskLevel().name()));
        } else if (payload instanceof EntryPayload.ToolResult result) {
            fields.add(field("callId", result.callId()));
            fields.add(field("status", result.status().name()));
            fields.add(field("content", result.content()));
            fields.add("\"truncated\":" + result.truncated());
        } else if (payload instanceof EntryPayload.RunFinished finished) {
            fields.add(field("status", finished.status().name()));
            fields.add(field("cause", finished.cause().name()));
            fields.add("\"usage\":" + encodeUsage(finished.usage()));
        } else if (payload instanceof EntryPayload.SummaryCompaction summary) {
            fields.add(field("text", summary.text()));
            fields.add("\"firstRetainedSeq\":" + summary.firstRetainedSeq());
            fields.add("\"sizeBefore\":" + summary.sizeBefore());
            fields.add("\"usage\":" + encodeUsage(summary.usage()));
        } else {
            throw new IllegalArgumentException(UNSUPPORTED + payload.getClass().getName());
        }
        return "{" + String.join(",", fields) + "}";
    }

    /**
     * 编码一份配置快照。
     *
     * @param snapshot 配置快照
     * @return JSON 文本
     */
    private static String encodeConfigSnapshot(ConfigSnapshot snapshot) {
        List<String> fields = new ArrayList<>(OBJECT_CAPACITY + 8);
        fields.add(field("hash", snapshot.hash().value()));
        fields.add(field("agentKey", snapshot.agentKey()));
        fields.add(field("systemPrompt", snapshot.systemPrompt()));
        fields.add(field("modelChannel", snapshot.modelChannel()));
        fields.add("\"tools\":" + encodeStringArray(snapshot.tools()));
        fields.add(field("mode", snapshot.mode()));
        fields.add("\"maxTurns\":" + snapshot.maxTurns());
        fields.add("\"maxToolCalls\":" + snapshot.maxToolCalls());
        fields.add("\"maxTokens\":" + snapshot.maxTokens());
        fields.add(field("maxWallClock", snapshot.maxWallClock().toString()));
        fields.add(field("defaultBusyPolicy", snapshot.defaultBusyPolicy()));
        fields.add("\"noProgressTurns\":" + snapshot.noProgressTurns());
        fields.add("\"toolSchemaHashes\":" + encodeStringMap(snapshot.toolSchemaHashes()));
        return "{" + String.join(",", fields) + "}";
    }

    /**
     * 编码一个字符串数组。
     *
     * @param values 字符串
     * @return JSON 数组文本
     */
    private static String encodeStringArray(List<String> values) {
        List<String> items = new ArrayList<>(values.size());
        for (String value : values) {
            items.add(quote(value));
        }
        return "[" + String.join(",", items) + "]";
    }

    /**
     * 编码一个字符串到字符串的对象。
     *
     * @param values 键值对
     * @return JSON 对象文本
     */
    private static String encodeStringMap(Map<String, String> values) {
        List<String> items = new ArrayList<>(values.size());
        for (Map.Entry<String, String> entry : values.entrySet()) {
            items.add(field(entry.getKey(), entry.getValue()));
        }
        return "{" + String.join(",", items) + "}";
    }

    /**
     * 编码用量。
     *
     * @param usage 用量
     * @return JSON 文本
     */
    private static String encodeUsage(Usage usage) {
        return "{\"inputTokens\":" + usage.inputTokens() + ",\"outputTokens\":" + usage.outputTokens() + "}";
    }

    /**
     * 一个字符串字段。
     *
     * @param name  字段名
     * @param value 字段值
     * @return JSON 片段
     */
    private static String field(String name, String value) {
        return quote(name) + ":" + quote(value);
    }

    /**
     * 把字符串写成带引号的 JSON 文本，转义控制字符与引号。
     *
     * @param value 原字符串
     * @return JSON 字符串
     */
    private static String quote(String value) {
        StringBuilder escaped = new StringBuilder(value.length() + 2);
        escaped.append('"');
        for (int index = 0; index < value.length(); index++) {
            char character = value.charAt(index);
            switch (character) {
                case '"' -> escaped.append("\\\"");
                case '\\' -> escaped.append("\\\\");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                default -> appendCharacter(escaped, character);
            }
        }
        escaped.append('"');
        return escaped.toString();
    }

    /**
     * 追加一个普通字符，控制字符写成四位的 Unicode 转义。
     *
     * @param escaped   正在构造的文本
     * @param character 字符
     */
    private static void appendCharacter(StringBuilder escaped, char character) {
        if (character < ' ') {
            escaped.append(String.format("\\u%04x", (int) character));
        } else {
            escaped.append(character);
        }
    }

    /**
     * 从对象里取字符串字段。
     *
     * @param object 对象
     * @param key    字段名
     * @return 字段值
     */
    private static String text(Map<String, Object> object, String key) {
        Object value = object.get(key);
        if (value instanceof String string) {
            return string;
        }
        throw new IllegalArgumentException(INVALID + "缺少字符串字段 " + key);
    }

    /**
     * 从对象里取结束原因；旧数据没有这个字段时按正常结束。
     *
     * @param object 对象
     * @return 结束原因
     */
    private static FinishReason finishReason(Map<String, Object> object) {
        Object value = object.get("finishReason");
        return value instanceof String name ? FinishReason.valueOf(name) : FinishReason.STOP;
    }

    /**
     * 从对象里取布尔字段。
     *
     * @param object 对象
     * @param key    字段名
     * @return 布尔值
     */
    private static boolean bool(Map<String, Object> object, String key) {
        Object value = object.get(key);
        if (value instanceof Boolean flag) {
            return flag;
        }
        throw new IllegalArgumentException(INVALID + "缺少布尔字段 " + key);
    }

    /**
     * 从对象里取用量字段。
     *
     * @param object 对象
     * @return 用量
     */
    private static Usage usage(Map<String, Object> object) {
        Object value = object.get("usage");
        if (value instanceof Map<?, ?> nested) {
            return new Usage(number(nested, "inputTokens"), number(nested, "outputTokens"));
        }
        return new Usage(number(object, "inputTokens"), number(object, "outputTokens"));
    }

    /**
     * 从一个对象里解析配置快照。
     *
     * @param object 对象
     * @return 配置快照
     */
    private static ConfigSnapshot configSnapshot(Map<String, Object> object) {
        Object toolsValue = object.get("tools");
        if (!(toolsValue instanceof List<?> list)) {
            throw new IllegalArgumentException(INVALID + "缺少数组字段 tools");
        }
        List<String> tools = new ArrayList<>(list.size());
        for (Object element : list) {
            if (!(element instanceof String name)) {
                throw new IllegalArgumentException(INVALID + "tools 里的元素必须是字符串");
            }
            tools.add(name);
        }
        Object hashesValue = object.get("toolSchemaHashes");
        if (!(hashesValue instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(INVALID + "缺少对象字段 toolSchemaHashes");
        }
        Map<String, String> hashes = new LinkedHashMap<>(map.size());
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String name) || !(entry.getValue() instanceof String hash)) {
                throw new IllegalArgumentException(INVALID + "toolSchemaHashes 的键与值必须是字符串");
            }
            hashes.put(name, hash);
        }
        return new ConfigSnapshot(new ConfigSnapshotHash(text(object, "hash")), text(object, "agentKey"),
                text(object, "systemPrompt"), text(object, "modelChannel"), tools, text(object, "mode"),
                number(object, "maxTurns"), number(object, "maxToolCalls"), longNumber(object, "maxTokens"),
                Duration.parse(text(object, "maxWallClock")), text(object, "defaultBusyPolicy"),
                number(object, "noProgressTurns"), hashes);
    }

    /**
     * 从对象里取长整数字段。
     *
     * @param object 对象
     * @param key    字段名
     * @return 长整数值
     */
    private static long longNumber(Map<?, ?> object, String key) {
        Object value = object.get(key);
        if (value instanceof Long number) {
            return number;
        }
        throw new IllegalArgumentException(INVALID + "缺少长整数字段 " + key);
    }

    /**
     * 从对象里取整数字段。
     *
     * @param object 对象
     * @param key    字段名
     * @return 整数值
     */
    private static int number(Map<?, ?> object, String key) {
        Object value = object.get(key);
        if (value instanceof Long number) {
            return Math.toIntExact(number);
        }
        throw new IllegalArgumentException(INVALID + "缺少整数字段 " + key);
    }

    /**
     * 递归下降的 JSON 解析器，只覆盖测试载荷需要的子集。
     */
    private static final class Parser {

        /** 待解析的文本。 */
        private final String json;

        /** 当前读到的位置。 */
        private int index;

        /**
         * 用一个 JSON 文本构造解析器。
         *
         * @param json JSON 文本
         */
        Parser(String json) {
            this.json = json;
        }

        /**
         * 解析一个对象。
         *
         * @return 键值对
         */
        Map<String, Object> parseObject() {
            skipSpaces();
            expect('{');
            Map<String, Object> object = new LinkedHashMap<>(OBJECT_CAPACITY);
            skipSpaces();
            if (peek() == '}') {
                index++;
                return object;
            }
            while (true) {
                skipSpaces();
                String key = parseString();
                skipSpaces();
                expect(':');
                object.put(key, parseValue());
                skipSpaces();
                char next = next();
                if (next == '}') {
                    return object;
                }
                if (next != FIELD_SEPARATOR) {
                    throw invalid("对象里缺少逗号或右大括号");
                }
            }
        }

        /**
         * 解析任意值。
         *
         * @return 解析结果
         */
        private Object parseValue() {
            skipSpaces();
            char next = peek();
            if (next == '"') {
                return parseString();
            }
            if (next == '{') {
                return parseObject();
            }
            if (next == '[') {
                return parseArray();
            }
            if (next == 't') {
                expectWord("true");
                return Boolean.TRUE;
            }
            if (next == 'f') {
                expectWord("false");
                return Boolean.FALSE;
            }
            if (next == 'n') {
                expectWord("null");
                return null;
            }
            return parseNumber();
        }

        /**
         * 解析一个数组。
         *
         * @return 元素列表
         */
        private List<Object> parseArray() {
            expect('[');
            List<Object> values = new ArrayList<>(OBJECT_CAPACITY);
            skipSpaces();
            if (peek() == ']') {
                index++;
                return values;
            }
            while (true) {
                values.add(parseValue());
                skipSpaces();
                char next = next();
                if (next == ']') {
                    return values;
                }
                if (next != FIELD_SEPARATOR) {
                    throw invalid("数组里缺少逗号或右中括号");
                }
            }
        }

        /**
         * 解析一个字符串。
         *
         * @return 字符串
         */
        private String parseString() {
            expect('"');
            StringBuilder value = new StringBuilder();
            while (true) {
                char character = next();
                if (character == '"') {
                    return value.toString();
                }
                if (character != '\\') {
                    value.append(character);
                    continue;
                }
                char escaped = next();
                switch (escaped) {
                    case '"', '\\', '/' -> value.append(escaped);
                    case 'b' -> value.append('\b');
                    case 'f' -> value.append('\f');
                    case 'n' -> value.append('\n');
                    case 'r' -> value.append('\r');
                    case 't' -> value.append('\t');
                    case 'u' -> value.append(parseUnicode());
                    default -> throw invalid("不支持的转义字符 " + escaped);
                }
            }
        }

        /**
         * 解析四位的 Unicode 转义。
         *
         * @return 字符
         */
        private char parseUnicode() {
            if (index + 4 > json.length()) {
                throw invalid("Unicode 转义不完整");
            }
            String digits = json.substring(index, index + 4);
            index += 4;
            try {
                return (char) Integer.parseInt(digits, 16);
            } catch (NumberFormatException exception) {
                throw invalid("Unicode 转义不是十六进制：" + digits);
            }
        }

        /**
         * 解析一个数字，没有小数与指数时按长整数。
         *
         * @return 长整数或双精度数
         */
        private Number parseNumber() {
            int start = index;
            while (index < json.length()) {
                char character = json.charAt(index);
                boolean digit = character >= '0' && character <= '9';
                boolean part = digit || character == '-' || character == '+' || character == '.'
                        || character == 'e' || character == 'E';
                if (!part) {
                    break;
                }
                index++;
            }
            String number = json.substring(start, index);
            try {
                if (number.contains(".") || number.contains("e") || number.contains("E")) {
                    return Double.parseDouble(number);
                }
                return Long.parseLong(number);
            } catch (NumberFormatException exception) {
                throw invalid("数字不合法：" + number);
            }
        }

        /**
         * 匹配一个固定单词。
         *
         * @param word 单词
         */
        private void expectWord(String word) {
            if (!json.startsWith(word, index)) {
                throw invalid("缺少 " + word);
            }
            index += word.length();
        }

        /**
         * 期待一个字符。
         *
         * @param expected 期望的字符
         */
        private void expect(char expected) {
            if (next() != expected) {
                throw invalid("缺少 " + expected);
            }
        }

        /**
         * 读下一个字符。
         *
         * @return 字符
         */
        private char next() {
            if (index >= json.length()) {
                throw invalid("文本提前结束");
            }
            char character = json.charAt(index);
            index++;
            return character;
        }

        /**
         * 查看下一个字符。
         *
         * @return 字符
         */
        private char peek() {
            if (index >= json.length()) {
                throw invalid("文本提前结束");
            }
            return json.charAt(index);
        }

        /**
         * 跳过空白。
         */
        private void skipSpaces() {
            while (index < json.length() && Character.isWhitespace(json.charAt(index))) {
                index++;
            }
        }

        /**
         * 构造一个带位置的非法文本异常。
         *
         * @param detail 说明
         * @return 异常
         */
        private IllegalArgumentException invalid(String detail) {
            return new IllegalArgumentException(INVALID + detail + "，位置 " + index);
        }
    }
}
