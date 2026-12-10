package io.github.ggbnffj.holdfast.web.internal;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * 把运行事件编码成 SSE 帧：持久事件带「会话标识:顺序号」的 id，文本增量与收尾事件不带 id。
 *
 * 职责说明：
 * 只做序列化，不做投递与缓冲。事件在连接的写出线程上编码，所以运行的线程与轮询线程不会被 JSON 序列化拖住。
 * 载荷里的会话标识与运行标识用字符串，不用值对象的嵌套形式，便于前端直接使用。
 *
 * 约束说明：
 * 载荷只含元数据与事件本身的字段；不会把执行存储里的内容或令牌写进帧。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class SseEventEncoder {

    /** 持久事件 id 行的前缀。 */
    private static final String ID_PREFIX = "id: ";

    /** 事件名行的前缀。 */
    private static final String EVENT_PREFIX = "event: ";

    /** 数据行的前缀。 */
    private static final String DATA_PREFIX = "data: ";

    /** JSON 编码失败时报告的原因。 */
    private static final String ENCODE_FAILED = "事件无法编码成 JSON";

    /** JSON 编码器。 */
    private final ObjectMapper mapper;

    /**
     * 用 JSON 编码器构造。
     *
     * @param mapper JSON 编码器
     */
    SseEventEncoder(ObjectMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper, "JSON 编码器不能为空");
    }

    /**
     * 把一个事件编码成完整的 SSE 帧。
     *
     * @param event 运行事件
     * @return SSE 帧文本，包含结尾的空行
     */
    String encode(AgentEvent event) {
        Objects.requireNonNull(event, "事件不能为空");
        StringBuilder frame = new StringBuilder(128);
        if (event instanceof AgentEvent.Persistent persistent) {
            frame.append(ID_PREFIX).append(persistent.eventId()).append('\n');
        }
        frame.append(EVENT_PREFIX).append(event.getClass().getSimpleName()).append('\n');
        frame.append(DATA_PREFIX).append(json(payload(event))).append('\n').append('\n');
        return frame.toString();
    }

    /**
     * 把事件本体转成有序的载荷映射。
     *
     * @param event 运行事件
     * @return 载荷
     */
    private static Map<String, Object> payload(AgentEvent event) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("type", event.getClass().getSimpleName());
        data.put("sessionId", event.sessionId().value());
        data.put("runId", event.runId().value());
        if (event instanceof AgentEvent.Persistent persistent) {
            data.put("seq", persistent.seq());
        }
        if (event instanceof AgentEvent.MessageDelta delta) {
            data.put("text", delta.text());
        } else if (event instanceof AgentEvent.MessageCompleted completed) {
            data.put("text", completed.text());
        } else if (event instanceof AgentEvent.ToolStarted started) {
            tool(data, started.callId(), started.toolName(), started.status().name());
        } else if (event instanceof AgentEvent.ToolCompleted completed) {
            tool(data, completed.callId(), completed.toolName(), completed.status().name());
        } else if (event instanceof AgentEvent.ApprovalRequested requested) {
            data.put("callId", requested.callId());
            data.put("toolName", requested.toolName());
            data.put("riskLevel", requested.riskLevel().name());
            data.put("deadline", requested.deadline() == null ? null : requested.deadline().toString());
        } else if (event instanceof AgentEvent.ApprovalDecided decided) {
            data.put("callId", decided.callId());
            data.put("status", decided.status().name());
            data.put("approverRef", decided.approverRef());
            data.put("reason", decided.reason());
            data.put("decidedAt", decided.decidedAt() == null ? null : decided.decidedAt().toString());
        } else if (event instanceof AgentEvent.RunFinishing finishing) {
            data.put("cause", finishing.cause().name());
        } else if (event instanceof AgentEvent.RunCompleted completed) {
            data.put("outcome", outcome(completed.outcome()));
        } else if (event instanceof AgentEvent.RunFailed failed) {
            data.put("outcome", outcome(failed.outcome()));
        } else if (event instanceof AgentEvent.RunCancelled cancelled) {
            data.put("outcome", outcome(cancelled.outcome()));
        }
        return data;
    }

    /**
     * 写入工具调用相关的字段。
     *
     * @param data     载荷
     * @param callId   调用标识
     * @param toolName 工具名
     * @param status   状态名
     */
    private static void tool(Map<String, Object> data, String callId, String toolName, String status) {
        data.put("callId", callId);
        data.put("toolName", toolName);
        data.put("status", status);
    }

    /**
     * 把最终结果转成载荷。
     *
     * @param outcome 最终结果
     * @return 结果载荷
     */
    private static Map<String, Object> outcome(RunOutcome outcome) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("runId", outcome.runId().value());
        data.put("sessionId", outcome.sessionId().value());
        data.put("status", outcome.status().name());
        data.put("cause", outcome.cause().name());
        data.put("text", outcome.text());
        data.put("usage", usage(outcome.usage()));
        return data;
    }

    /**
     * 把用量转成载荷。
     *
     * @param usage 用量
     * @return 用量载荷
     */
    private static Map<String, Object> usage(Usage usage) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("inputTokens", usage.inputTokens());
        data.put("outputTokens", usage.outputTokens());
        return data;
    }

    /**
     * 把载荷编码成 JSON。
     *
     * @param data 载荷
     * @return JSON 文本
     */
    private String json(Map<String, Object> data) {
        try {
            return mapper.writeValueAsString(data);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException(ENCODE_FAILED, exception);
        }
    }
}
