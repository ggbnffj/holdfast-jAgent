package io.github.ggbnffj.holdfast.testing;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ResumeCause;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayChannelConfig;
import io.github.ggbnffj.holdfast.replay.ReplayConfigSource;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;

import java.time.Duration;
import java.time.Instant;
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
        if (value instanceof ReplayReport report) {
            return encodeReplayReport(report);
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
        if (value instanceof Instant instant) {
            return quote(instant.toString());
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
            String cause = object.get("cause") instanceof String value ? value : "";
            decoded = new EntryPayload.RunResumed(cause.isEmpty()
                    ? ResumeCause.TAKEOVER : ResumeCause.valueOf(cause));
        } else if (type == EntryPayload.UserMessage.class) {
            decoded = new EntryPayload.UserMessage(text(object, "text"),
                    Boolean.TRUE.equals(object.get("interjection")));
        } else if (type == EntryPayload.AssistantMessage.class) {
            decoded = new EntryPayload.AssistantMessage(text(object, "text"), usage(object), finishReason(object));
        } else if (type == EntryPayload.ToolCallRequest.class) {
            decoded = new EntryPayload.ToolCallRequest(text(object, "callId"), text(object, "toolName"),
                    text(object, "arguments"), RiskLevel.valueOf(text(object, "riskLevel")));
        } else if (type == EntryPayload.ToolResult.class) {
            int sourceIndex = object.containsKey("sourceIndex") ? number(object, "sourceIndex") : -1;
            decoded = new EntryPayload.ToolResult(text(object, "callId"),
                    ToolStatus.valueOf(text(object, "status")), text(object, "content"),
                    bool(object, "truncated"), sourceIndex);
        } else if (type == EntryPayload.RunFinished.class) {
            RunStatus status = RunStatus.valueOf(text(object, "status"));
            FinishCause cause = FinishCause.valueOf(text(object, "cause"));
            decoded = new EntryPayload.RunFinished(status, cause, usage(object));
        } else if (type == EntryPayload.SummaryCompaction.class) {
            decoded = new EntryPayload.SummaryCompaction(text(object, "text"), number(object, "firstRetainedSeq"),
                    number(object, "sizeBefore"), usage(object));
        } else if (type == EntryPayload.ApprovalRequested.class) {
            decoded = new EntryPayload.ApprovalRequested(text(object, "callId"), text(object, "toolName"),
                    text(object, "parameters"), RiskLevel.valueOf(text(object, "riskLevel")),
                    optionalText(object, "suggestion"), optionalText(object, "scopeRef"),
                    optionalInstant(object, "deadline"));
        } else if (type == EntryPayload.ApprovalDecided.class) {
            decoded = new EntryPayload.ApprovalDecided(text(object, "callId"),
                    ApprovalStatus.valueOf(text(object, "status")), text(object, "approverRef"),
                    optionalText(object, "reason"), optionalInstant(object, "decidedAt"));
        } else if (type == EntryPayload.ReconciliationDecided.class) {
            decoded = new EntryPayload.ReconciliationDecided(text(object, "callId"),
                    ReconciliationDecision.valueOf(text(object, "decision")), text(object, "decidedBy"),
                    optionalText(object, "reason"), optionalInstant(object, "decidedAt"),
                    new RunId(text(object, "originalRunId")));
        } else if (type == EntryPayload.StageStarted.class) {
            decoded = new EntryPayload.StageStarted(text(object, "stage"), usageAt(object, "usageAtStart"),
                    optionalInstant(object, "startedAt"));
        } else if (type == EntryPayload.StageFinished.class) {
            decoded = new EntryPayload.StageFinished(text(object, "stage"), text(object, "transition"),
                    text(object, "reason"), usage(object), optionalInstant(object, "finishedAt"),
                    optionalText(object, "nextStage"));
        } else if (type == EntryPayload.NodeStarted.class) {
            decoded = new EntryPayload.NodeStarted(text(object, "nodeId"),
                    optionalStringMap(object.get("inputs")), optionalInstant(object, "startedAt"));
        } else if (type == EntryPayload.NodeFinished.class) {
            decoded = new EntryPayload.NodeFinished(text(object, "nodeId"),
                    ToolStatus.valueOf(text(object, "status")), text(object, "outputKey"),
                    text(object, "outputRef"), optionalText(object, "output"), usage(object),
                    optionalText(object, "error"), optionalInstant(object, "finishedAt"));
        } else if (type == EntryPayload.RouteDecided.class) {
            decoded = new EntryPayload.RouteDecided(text(object, "agentKey"), optionalText(object, "configVersion"),
                    optionalText(object, "variant"), optionalText(object, "reason"));
        } else if (type == EntryPayload.SkillLoaded.class) {
            decoded = new EntryPayload.SkillLoaded(text(object, "name"), text(object, "body"),
                    text(object, "hash"));
        } else if (type == EntryPayload.SkillUnloaded.class) {
            decoded = new EntryPayload.SkillUnloaded(text(object, "name"), text(object, "reason"));
        } else if (type == ConfigSnapshot.class) {
            decoded = configSnapshot(object);
        } else if (type == Usage.class) {
            decoded = usage(object);
        } else if (type == ReplayReport.class) {
            decoded = replayReport(object);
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
        } else if (payload instanceof EntryPayload.RunResumed resumed) {
            fields.add(field("cause", resumed.cause().name()));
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
            fields.add("\"sourceIndex\":" + result.sourceIndex());
        } else if (payload instanceof EntryPayload.RunFinished finished) {
            fields.add(field("status", finished.status().name()));
            fields.add(field("cause", finished.cause().name()));
            fields.add("\"usage\":" + encodeUsage(finished.usage()));
        } else if (payload instanceof EntryPayload.SummaryCompaction summary) {
            fields.add(field("text", summary.text()));
            fields.add("\"firstRetainedSeq\":" + summary.firstRetainedSeq());
            fields.add("\"sizeBefore\":" + summary.sizeBefore());
            fields.add("\"usage\":" + encodeUsage(summary.usage()));
        } else if (payload instanceof EntryPayload.ApprovalRequested requested) {
            fields.add(field("callId", requested.callId()));
            fields.add(field("toolName", requested.toolName()));
            fields.add(field("parameters", requested.parameters()));
            fields.add(field("riskLevel", requested.riskLevel().name()));
            fields.add(optionalField("suggestion", requested.suggestion()));
            fields.add(optionalField("scopeRef", requested.scopeRef()));
            fields.add(optionalField("deadline", requested.deadline()));
        } else if (payload instanceof EntryPayload.ApprovalDecided decided) {
            fields.add(field("callId", decided.callId()));
            fields.add(field("status", decided.status().name()));
            fields.add(field("approverRef", decided.approverRef()));
            fields.add(field("reason", decided.reason()));
            fields.add(field("decidedAt", decided.decidedAt()));
        } else if (payload instanceof EntryPayload.ReconciliationDecided decided) {
            fields.add(field("callId", decided.callId()));
            fields.add(field("decision", decided.decision().name()));
            fields.add(field("decidedBy", decided.decidedBy()));
            fields.add(field("reason", decided.reason()));
            fields.add(field("decidedAt", decided.decidedAt()));
            fields.add(field("originalRunId", decided.originalRunId().value()));
        } else if (payload instanceof EntryPayload.StageStarted started) {
            fields.add(field("stage", started.stage()));
            fields.add("\"usageAtStart\":" + encodeUsage(started.usageAtStart()));
            fields.add(field("startedAt", started.startedAt()));
        } else if (payload instanceof EntryPayload.StageFinished finished) {
            fields.add(field("stage", finished.stage()));
            fields.add(field("transition", finished.transition()));
            fields.add(field("reason", finished.reason()));
            fields.add("\"usage\":" + encodeUsage(finished.usage()));
            fields.add(field("finishedAt", finished.finishedAt()));
            fields.add(optionalField("nextStage", finished.nextStage()));
        } else if (payload instanceof EntryPayload.NodeStarted started) {
            fields.add(field("nodeId", started.nodeId()));
            fields.add("\"inputs\":" + encodeStringMap(started.inputs()));
            fields.add(field("startedAt", started.startedAt()));
        } else if (payload instanceof EntryPayload.NodeFinished finished) {
            fields.add(field("nodeId", finished.nodeId()));
            fields.add(field("status", finished.status().name()));
            fields.add(field("outputKey", finished.outputKey()));
            fields.add(field("outputRef", finished.outputRef()));
            fields.add(field("output", finished.output()));
            fields.add("\"usage\":" + encodeUsage(finished.usage()));
            fields.add(field("error", finished.error()));
            fields.add(field("finishedAt", finished.finishedAt()));
        } else if (payload instanceof EntryPayload.RouteDecided route) {
            fields.add(field("agentKey", route.agentKey()));
            fields.add(optionalField("configVersion", route.configVersion()));
            fields.add(optionalField("variant", route.variant()));
            fields.add(field("reason", route.reason()));
        } else if (payload instanceof EntryPayload.SkillLoaded skill) {
            fields.add(field("name", skill.name()));
            fields.add(field("body", skill.body()));
            fields.add(field("hash", skill.hash()));
        } else if (payload instanceof EntryPayload.SkillUnloaded dropped) {
            fields.add(field("name", dropped.name()));
            fields.add(field("reason", dropped.reason()));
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
        fields.add("\"parallelism\":" + snapshot.parallelism());
        fields.add("\"toolSchemaHashes\":" + encodeStringMap(snapshot.toolSchemaHashes()));
        fields.add("\"skillHashes\":" + encodeStringMap(snapshot.skillHashes()));
        fields.add(field("chainedPlan", snapshot.chainedPlan()));
        fields.add(field("dagPlan", snapshot.dagPlan()));
        fields.add("\"formatVersion\":" + snapshot.formatVersion());
        fields.add("\"channelConfigs\":" + encodeChannelConfigs(snapshot.channelConfigs()));
        return "{" + String.join(",", fields) + "}";
    }

    /**
     * 编码渠道名到有效配置描述符的映射。
     *
     * @param configs 渠道配置映射
     * @return JSON 对象文本
     */
    private static String encodeChannelConfigs(Map<String, ModelChannelConfig> configs) {
        List<String> items = new ArrayList<>(configs.size());
        for (Map.Entry<String, ModelChannelConfig> entry : configs.entrySet()) {
            items.add(quote(entry.getKey()) + ":" + encodeModelChannelConfig(entry.getValue()));
        }
        return "{" + String.join(",", items) + "}";
    }

    /**
     * 编码一份渠道有效配置描述符。
     *
     * @param config 渠道有效配置
     * @return JSON 对象文本
     */
    private static String encodeModelChannelConfig(ModelChannelConfig config) {
        List<String> fields = new ArrayList<>(OBJECT_CAPACITY);
        fields.add(field("channel", config.channel()));
        fields.add(optionalField("model", config.model()));
        fields.add(optionalField("reasoningEffort", config.reasoningEffort()));
        fields.add(optionalField("temperature", config.temperature()));
        fields.add(optionalField("maxOutputTokens", config.maxOutputTokens()));
        fields.add(optionalField("contextWindowTokens", config.contextWindowTokens()));
        fields.add(optionalField("inputCharBudget", config.inputCharBudget()));
        fields.add(optionalField("projectionStrategyVersion", config.projectionStrategyVersion()));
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
     * 编码一份回放报告。
     *
     * @param report 回放报告
     * @return JSON 文本
     */
    private static String encodeReplayReport(ReplayReport report) {
        List<String> fields = new ArrayList<>(OBJECT_CAPACITY + 8);
        fields.add(field("originalRunId", report.originalRunId().value()));
        fields.add(optionalField("replayRunId",
                report.replayRunId() == null ? null : report.replayRunId().value()));
        fields.add(optionalField("replaySessionId",
                report.replaySessionId() == null ? null : report.replaySessionId().value()));
        fields.add(field("mode", report.mode().name()));
        fields.add(field("status", report.status().name()));
        fields.add(field("finishCause", report.finishCause().name()));
        fields.add("\"usage\":" + encodeUsage(report.usage()));
        fields.add("\"configHashMatched\":" + report.configHashMatched());
        fields.add("\"skillHashMatched\":" + report.skillHashMatched());
        fields.add("\"entriesMatch\":" + report.entriesMatch());
        fields.add("\"entryDifferences\":" + encodeEntryDifferences(report.entryDifferences()));
        fields.add("\"toolCalls\":" + encodeToolReplays(report.toolCalls()));
        fields.add("\"elapsedMillis\":" + report.elapsedMillis());
        fields.add(optionalField("failureReason", report.failureReason()));
        fields.add("\"channelConfigs\":" + encodeReplayChannelConfigs(report.channelConfigs()));
        fields.add("\"limitations\":" + encodeStringArray(report.limitations()));
        return "{" + String.join(",", fields) + "}";
    }

    /**
     * 编码回放报告里的渠道配置来源数组。
     *
     * @param configs 渠道配置来源
     * @return JSON 数组文本
     */
    private static String encodeReplayChannelConfigs(List<ReplayChannelConfig> configs) {
        List<String> items = new ArrayList<>(configs.size());
        for (ReplayChannelConfig config : configs) {
            items.add("{" + field("channel", config.channel()) + "," + field("source", config.source().name()) + ","
                    + "\"config\":" + encodeModelChannelConfig(config.config()) + "}");
        }
        return "[" + String.join(",", items) + "]";
    }

    /**
     * 编码条目差异数组。
     *
     * @param differences 条目差异
     * @return JSON 数组文本
     */
    private static String encodeEntryDifferences(List<ReplayReport.EntryDifference> differences) {
        List<String> items = new ArrayList<>(differences.size());
        for (ReplayReport.EntryDifference difference : differences) {
            items.add("{\"index\":" + difference.index() + "," + field("recorded", difference.recorded()) + ","
                    + field("replayed", difference.replayed()) + "}");
        }
        return "[" + String.join(",", items) + "]";
    }

    /**
     * 编码工具调用对比数组。
     *
     * @param replays 工具调用对比
     * @return JSON 数组文本
     */
    private static String encodeToolReplays(List<ReplayReport.ToolReplay> replays) {
        List<String> items = new ArrayList<>(replays.size());
        for (ReplayReport.ToolReplay replay : replays) {
            List<String> fields = new ArrayList<>(OBJECT_CAPACITY);
            fields.add(field("callId", replay.callId()));
            fields.add(field("toolName", replay.toolName()));
            fields.add(field("arguments", replay.arguments()));
            fields.add(field("source", replay.source().name()));
            fields.add(optionalField("recordedStatus",
                    replay.recordedStatus() == null ? null : replay.recordedStatus().name()));
            fields.add(field("replayedStatus", replay.replayedStatus().name()));
            fields.add("\"paired\":" + replay.paired());
            items.add("{" + String.join(",", fields) + "}");
        }
        return "[" + String.join(",", items) + "]";
    }

    /**
     * 一个可能为空的字段，值递归编码。
     *
     * @param name  字段名
     * @param value 字段值，可以为空
     * @return JSON 片段
     */
    private static String optionalField(String name, Object value) {
        return quote(name) + ":" + encodeValue(value);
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
    private static String text(Map<?, ?> object, String key) {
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
     * 从对象里取可能为空的字符串字段。
     *
     * @param object 对象
     * @param key    字段名
     * @return 字段值，缺失或为 null 时为空
     */
    private static String optionalText(Map<?, ?> object, String key) {
        Object value = object.get(key);
        return value instanceof String string ? string : null;
    }

    /**
     * 从对象里取可能为空的时间字段。
     *
     * @param object 对象
     * @param key    字段名
     * @return 时间，缺失或为 null 时为空
     */
    private static Instant optionalInstant(Map<String, Object> object, String key) {
        String text = optionalText(object, key);
        return text == null ? null : Instant.parse(text);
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
     * 从对象里取指定名称的嵌套用量字段。
     *
     * @param object 对象
     * @param key    字段名
     * @return 用量
     */
    private static Usage usageAt(Map<String, Object> object, String key) {
        Object value = object.get(key);
        if (value instanceof Map<?, ?> nested) {
            return new Usage(number(nested, "inputTokens"), number(nested, "outputTokens"));
        }
        throw new IllegalArgumentException(INVALID + "缺少对象字段 " + key);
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
     * 从一个对象里解析回放报告。
     *
     * @param object 对象
     * @return 回放报告
     */
    private static ReplayReport replayReport(Map<String, Object> object) {
        String replayRunId = optionalText(object, "replayRunId");
        String replaySessionId = optionalText(object, "replaySessionId");
        return new ReplayReport(new RunId(text(object, "originalRunId")),
                replayRunId == null ? null : new RunId(replayRunId),
                replaySessionId == null ? null : new SessionId(replaySessionId),
                ReplayMode.valueOf(text(object, "mode")), RunStatus.valueOf(text(object, "status")),
                FinishCause.valueOf(text(object, "finishCause")), usage(object), bool(object, "configHashMatched"),
                bool(object, "skillHashMatched"), bool(object, "entriesMatch"),
                entryDifferences(object.get("entryDifferences")), toolReplays(object.get("toolCalls")),
                longNumber(object, "elapsedMillis"), optionalText(object, "failureReason"),
                replayChannelConfigs(object.get("channelConfigs")), optionalStringList(object.get("limitations")));
    }

    /**
     * 解析回放报告里的渠道配置来源数组；旧报告没有这个字段时为空列表。
     *
     * @param value 字段值
     * @return 渠道配置来源
     */
    private static List<ReplayChannelConfig> replayChannelConfigs(Object value) {
        List<ReplayChannelConfig> configs = new ArrayList<>();
        for (Object element : listOf(value, "channelConfigs")) {
            Map<String, Object> item = objectOf(element);
            Object nested = item.get("config");
            if (!(nested instanceof Map<?, ?> fields)) {
                throw new IllegalArgumentException(INVALID + "channelConfigs 的 config 必须是对象");
            }
            configs.add(new ReplayChannelConfig(text(item, "channel"),
                    ReplayConfigSource.valueOf(text(item, "source")), modelChannelConfig(fields)));
        }
        return configs;
    }

    /**
     * 解析字符串数组；缺失或为 null 时为空列表。
     *
     * @param value 字段值
     * @return 字符串列表
     */
    private static List<String> optionalStringList(Object value) {
        List<String> values = new ArrayList<>();
        for (Object element : listOf(value, "limitations")) {
            if (!(element instanceof String text)) {
                throw new IllegalArgumentException(INVALID + "limitations 里的元素必须是字符串");
            }
            values.add(text);
        }
        return values;
    }

    /**
     * 解析条目差异数组。
     *
     * @param value 字段值
     * @return 条目差异
     */
    private static List<ReplayReport.EntryDifference> entryDifferences(Object value) {
        List<ReplayReport.EntryDifference> differences = new ArrayList<>();
        for (Object element : listOf(value, "entryDifferences")) {
            Map<String, Object> item = objectOf(element);
            differences.add(new ReplayReport.EntryDifference(number(item, "index"), text(item, "recorded"),
                    text(item, "replayed")));
        }
        return differences;
    }

    /**
     * 解析工具调用对比数组。
     *
     * @param value 字段值
     * @return 工具调用对比
     */
    private static List<ReplayReport.ToolReplay> toolReplays(Object value) {
        List<ReplayReport.ToolReplay> replays = new ArrayList<>();
        for (Object element : listOf(value, "toolCalls")) {
            Map<String, Object> item = objectOf(element);
            String recordedStatus = optionalText(item, "recordedStatus");
            replays.add(new ReplayReport.ToolReplay(text(item, "callId"), text(item, "toolName"),
                    text(item, "arguments"), ReplayReport.ToolResultSource.valueOf(text(item, "source")),
                    recordedStatus == null ? null : ToolStatus.valueOf(recordedStatus),
                    ToolStatus.valueOf(text(item, "replayedStatus")), bool(item, "paired")));
        }
        return replays;
    }

    /**
     * 取数组字段，缺失或为 null 时为空列表。
     *
     * @param value 字段值
     * @param key   字段名
     * @return 数组元素
     */
    private static List<?> listOf(Object value, String key) {
        if (value == null) {
            return List.of();
        }
        if (value instanceof List<?> list) {
            return list;
        }
        throw new IllegalArgumentException(INVALID + key + " 必须是数组");
    }

    /**
     * 把解析结果里的对象字段转成字符串键的对象；解析器只产生字符串键。
     *
     * @param value 字段值
     * @return 对象
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> objectOf(Object value) {
        if (value instanceof Map<?, ?>) {
            return (Map<String, Object>) value;
        }
        throw new IllegalArgumentException(INVALID + "数组元素必须是对象");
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
        int formatVersion = object.containsKey("formatVersion")
                ? number(object, "formatVersion")
                : ConfigSnapshot.LEGACY_FORMAT_VERSION;
        return new ConfigSnapshot(new ConfigSnapshotHash(text(object, "hash")), text(object, "agentKey"),
                text(object, "systemPrompt"), text(object, "modelChannel"), tools, text(object, "mode"),
                number(object, "maxTurns"), number(object, "maxToolCalls"), longNumber(object, "maxTokens"),
                Duration.parse(text(object, "maxWallClock")), text(object, "defaultBusyPolicy"),
                number(object, "noProgressTurns"), parallelism(object), hashes,
                optionalStringMap(object.get("skillHashes")), optionalText(object, "chainedPlan"),
                optionalText(object, "dagPlan"), formatVersion, channelConfigs(object.get("channelConfigs")));
    }

    /**
     * 解析渠道配置映射；旧快照没有这个字段时为空映射。
     *
     * @param value 字段值
     * @return 渠道名到有效配置的映射
     */
    private static Map<String, ModelChannelConfig> channelConfigs(Object value) {
        if (value == null) {
            return Map.of();
        }
        if (!(value instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(INVALID + "channelConfigs 必须是对象");
        }
        Map<String, ModelChannelConfig> configs = new LinkedHashMap<>(map.size());
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String channel) || !(entry.getValue() instanceof Map<?, ?> fields)) {
                throw new IllegalArgumentException(INVALID + "channelConfigs 的键与值必须是对象");
            }
            configs.put(channel, modelChannelConfig(fields));
        }
        return configs;
    }

    /**
     * 从一个对象里解析一份渠道有效配置描述符。
     *
     * @param fields 对象字段
     * @return 渠道有效配置
     */
    private static ModelChannelConfig modelChannelConfig(Map<?, ?> fields) {
        return new ModelChannelConfig(text(fields, "channel"), optionalText(fields, "model"),
                optionalText(fields, "reasoningEffort"), optionalDouble(fields, "temperature"),
                optionalInt(fields, "maxOutputTokens"), optionalInt(fields, "contextWindowTokens"),
                optionalInt(fields, "inputCharBudget"), optionalText(fields, "projectionStrategyVersion"));
    }

    /**
     * 从对象里取可能为空的浮点字段。
     *
     * @param object 对象
     * @param key    字段名
     * @return 浮点值，缺失或为 null 时为空
     */
    private static Double optionalDouble(Map<?, ?> object, String key) {
        Object value = object.get(key);
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        return null;
    }

    /**
     * 从对象里取可能为空的整数字段。
     *
     * @param object 对象
     * @param key    字段名
     * @return 整数值，缺失或为 null 时为空
     */
    private static Integer optionalInt(Map<?, ?> object, String key) {
        Object value = object.get(key);
        if (value instanceof Number number) {
            return Math.toIntExact(number.longValue());
        }
        return null;
    }

    /**
     * 从对象里取并行度；旧数据没有这个字段时按默认值处理。
     *
     * @param object 对象
     * @return 并行度
     */
    private static int parallelism(Map<String, Object> object) {
        return object.containsKey("parallelism")
                ? number(object, "parallelism")
                : AgentDefinition.DEFAULT_PARALLELISM;
    }

    /**
     * 把可空的对象字段解析成字符串映射，缺失时为空映射。
     *
     * @param value 字段值
     * @return 字符串映射
     */
    private static Map<String, String> optionalStringMap(Object value) {
        if (value == null) {
            return Map.of();
        }
        if (!(value instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(INVALID + "skillHashes 必须是对象");
        }
        Map<String, String> values = new LinkedHashMap<>(map.size());
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String name) || !(entry.getValue() instanceof String hash)) {
                throw new IllegalArgumentException(INVALID + "skillHashes 的键与值必须是字符串");
            }
            values.put(name, hash);
        }
        return values;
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
