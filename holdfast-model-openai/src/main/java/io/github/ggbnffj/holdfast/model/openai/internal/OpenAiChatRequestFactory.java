package io.github.ggbnffj.holdfast.model.openai.internal;

import io.github.ggbnffj.holdfast.model.openai.OpenAiModelConfig;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolSpec;

import java.net.URI;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 聊天补全请求的构造：把模型输入编码成 OpenAI 兼容协议的请求。
 *
 * 职责说明：
 * 系统提示词放第一条系统消息，对话消息按顺序排列，助手消息带工具调用，工具结果用调用标识配对；
 * 工具描述按函数形式放进请求。会话标识放在 user 字段，重试、压缩、换模型都不变。
 * 请求总是流式，并要求供应商在流末尾带上用量。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。正式的工具参数结构是 JSON Schema 文本，这里先解码再嵌入，
 * 避免把结构当成字符串二次转义。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class OpenAiChatRequestFactory {

    /** 聊天补全端点相对渠道根地址的路径。 */
    private static final String CHAT_COMPLETIONS_PATH = "/chat/completions";

    /** 末尾斜杠。 */
    private static final String TRAILING_SLASH = "/";

    /** 内容类型请求头。 */
    private static final String CONTENT_TYPE = "Content-Type";

    /** 接受类型请求头。 */
    private static final String ACCEPT = "Accept";

    /** 鉴权请求头。 */
    private static final String AUTHORIZATION = "Authorization";

    /** JSON 内容类型。 */
    private static final String JSON_TYPE = "application/json";

    /** 事件流内容类型。 */
    private static final String EVENT_STREAM_TYPE = "text/event-stream";

    /** 鉴权头的前缀。 */
    private static final String BEARER = "Bearer ";

    /** HTTP 客户端请求超时的兜底值，内核的首字、空闲与总超时才是主计时。 */
    private static final Duration REQUEST_TIMEOUT = Duration.ofMinutes(10);

    /** 模型字段。 */
    private static final String MODEL_FIELD = "model";

    /** 流式开关字段。 */
    private static final String STREAM_FIELD = "stream";

    /** 流式选项字段。 */
    private static final String STREAM_OPTIONS_FIELD = "stream_options";

    /** 用量开关字段。 */
    private static final String INCLUDE_USAGE_FIELD = "include_usage";

    /** 消息字段。 */
    private static final String MESSAGES_FIELD = "messages";

    /** 工具字段。 */
    private static final String TOOLS_FIELD = "tools";

    /** 工具选择字段。 */
    private static final String TOOL_CHOICE_FIELD = "tool_choice";

    /** 自动选择工具。 */
    private static final String TOOL_CHOICE_AUTO = "auto";

    /** 会话标识字段。 */
    private static final String USER_FIELD = "user";

    /** 思考强度字段。 */
    private static final String REASONING_EFFORT_FIELD = "reasoning_effort";

    /** 采样温度字段。 */
    private static final String TEMPERATURE_FIELD = "temperature";

    /** 最大输出字段。 */
    private static final String MAX_TOKENS_FIELD = "max_tokens";

    /** 角色字段。 */
    private static final String ROLE_FIELD = "role";

    /** 系统角色。 */
    private static final String ROLE_SYSTEM = "system";

    /** 用户角色。 */
    private static final String ROLE_USER = "user";

    /** 助手角色。 */
    private static final String ROLE_ASSISTANT = "assistant";

    /** 工具结果角色。 */
    private static final String ROLE_TOOL = "tool";

    /** 工具调用的标识字段。 */
    private static final String ID_FIELD = "id";

    /** 工具调用的参数字段。 */
    private static final String ARGUMENTS_FIELD = "arguments";

    /** 内容字段。 */
    private static final String CONTENT_FIELD = "content";

    /** 工具调用字段。 */
    private static final String TOOL_CALLS_FIELD = "tool_calls";

    /** 工具结果对应的调用标识字段。 */
    private static final String TOOL_CALL_ID_FIELD = "tool_call_id";

    /** 工具类型字段。 */
    private static final String TYPE_FIELD = "type";

    /** 函数类型。 */
    private static final String FUNCTION_TYPE = "function";

    /** 函数字段。 */
    private static final String FUNCTION_FIELD = "function";

    /** 名称字段。 */
    private static final String NAME_FIELD = "name";

    /** 说明字段。 */
    private static final String DESCRIPTION_FIELD = "description";

    /** 参数结构字段。 */
    private static final String PARAMETERS_FIELD = "parameters";

    /** 参数结构不是对象时的说明。 */
    private static final String SCHEMA_NOT_OBJECT = "工具参数结构必须是 JSON 对象：";

    /** 消息角色不合法时的说明。 */
    private static final String UNKNOWN_ROLE = "不认识的模型消息角色：";

    /**
     * 工具类，不允许实例化。
     */
    private OpenAiChatRequestFactory() {
    }

    /**
     * 把模型输入编码成聊天补全请求的正文；正文与端点无关，可复用于多个端点。
     *
     * @param config  渠道配置
     * @param codec   JSON 编解码端口
     * @param request 模型输入
     * @return JSON 正文
     */
    public static String encodeBody(OpenAiModelConfig config, JsonCodec codec, ModelRequest request) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put(MODEL_FIELD, config.model());
        if (config.reasoningEffort() != null) {
            body.put(REASONING_EFFORT_FIELD, config.reasoningEffort());
        }
        if (config.temperature() != null) {
            body.put(TEMPERATURE_FIELD, config.temperature());
        }
        if (config.maxOutputTokens() != null) {
            body.put(MAX_TOKENS_FIELD, config.maxOutputTokens());
        }
        body.put(STREAM_FIELD, true);
        body.put(STREAM_OPTIONS_FIELD, Map.of(INCLUDE_USAGE_FIELD, true));
        body.put(MESSAGES_FIELD, messages(request));
        if (!request.tools().isEmpty()) {
            List<Map<String, Object>> tools = new ArrayList<>(request.tools().size());
            for (ToolSpec spec : request.tools()) {
                tools.add(tool(spec, codec));
            }
            body.put(TOOLS_FIELD, tools);
            body.put(TOOL_CHOICE_FIELD, TOOL_CHOICE_AUTO);
        }
        if (request.sessionId() != null) {
            body.put(USER_FIELD, request.sessionId().value());
        }
        return codec.encode(body);
    }

    /**
     * 为一个端点构造聊天补全请求。
     *
     * @param baseUri 端点根地址
     * @param body    JSON 正文
     * @param apiKey  这次请求使用的密钥，为空时不带鉴权头
     * @return HTTP 请求
     */
    public static HttpRequest build(URI baseUri, String body, String apiKey) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(endpoint(baseUri))
                .timeout(REQUEST_TIMEOUT)
                .header(CONTENT_TYPE, JSON_TYPE)
                .header(ACCEPT, EVENT_STREAM_TYPE)
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        if (apiKey != null && !apiKey.isBlank()) {
            builder.header(AUTHORIZATION, BEARER + apiKey);
        }
        return builder.build();
    }

    /**
     * 端点地址：端点根地址去掉末尾斜杠，再接上聊天补全路径。
     *
     * @param baseUri 端点根地址
     * @return 端点地址
     */
    private static URI endpoint(URI baseUri) {
        String base = baseUri.toString();
        while (base.endsWith(TRAILING_SLASH)) {
            base = base.substring(0, base.length() - TRAILING_SLASH.length());
        }
        return URI.create(base + CHAT_COMPLETIONS_PATH);
    }

    /**
     * 按顺序排列的系统消息与对话消息。
     *
     * @param request 模型输入
     * @return 消息列表
     */
    private static List<Map<String, Object>> messages(ModelRequest request) {
        List<Map<String, Object>> messages = new ArrayList<>(request.messages().size() + 1);
        if (!request.systemPrompt().isBlank()) {
            Map<String, Object> system = new LinkedHashMap<>();
            system.put(ROLE_FIELD, ROLE_SYSTEM);
            system.put(CONTENT_FIELD, request.systemPrompt());
            messages.add(system);
        }
        for (ModelMessage message : request.messages()) {
            messages.add(message(message));
        }
        return messages;
    }

    /**
     * 把一条模型消息投影成协议消息。
     *
     * @param message 模型消息
     * @return 协议消息
     */
    private static Map<String, Object> message(ModelMessage message) {
        Map<String, Object> projected = new LinkedHashMap<>();
        if (message.role() == ModelMessage.Role.USER) {
            projected.put(ROLE_FIELD, ROLE_USER);
            projected.put(CONTENT_FIELD, message.content());
        } else if (message.role() == ModelMessage.Role.ASSISTANT) {
            projected.put(ROLE_FIELD, ROLE_ASSISTANT);
            projected.put(CONTENT_FIELD, message.content());
            if (!message.toolCalls().isEmpty()) {
                List<Map<String, Object>> calls = new ArrayList<>(message.toolCalls().size());
                for (ToolCall call : message.toolCalls()) {
                    Map<String, Object> function = new LinkedHashMap<>();
                    function.put(NAME_FIELD, call.toolName());
                    function.put(ARGUMENTS_FIELD, call.arguments());
                    Map<String, Object> projectedCall = new LinkedHashMap<>();
                    projectedCall.put(ID_FIELD, call.callId());
                    projectedCall.put(TYPE_FIELD, FUNCTION_TYPE);
                    projectedCall.put(FUNCTION_FIELD, function);
                    calls.add(projectedCall);
                }
                projected.put(TOOL_CALLS_FIELD, calls);
            }
        } else if (message.role() == ModelMessage.Role.TOOL) {
            projected.put(ROLE_FIELD, ROLE_TOOL);
            projected.put(TOOL_CALL_ID_FIELD, message.toolCallId());
            projected.put(CONTENT_FIELD, message.content());
        } else {
            throw new IllegalArgumentException(UNKNOWN_ROLE + message.role());
        }
        return projected;
    }

    /**
     * 一个工具描述。
     *
     * @param spec  工具描述
     * @param codec JSON 编解码端口
     * @return 协议里的工具
     */
    private static Map<String, Object> tool(ToolSpec spec, JsonCodec codec) {
        Map<String, Object> function = new LinkedHashMap<>();
        function.put(NAME_FIELD, spec.name());
        function.put(DESCRIPTION_FIELD, spec.description());
        function.put(PARAMETERS_FIELD, parameters(spec, codec));
        Map<String, Object> tool = new LinkedHashMap<>();
        tool.put(TYPE_FIELD, FUNCTION_TYPE);
        tool.put(FUNCTION_FIELD, function);
        return tool;
    }

    /**
     * 把工具参数结构从 JSON 文本解码成对象。
     *
     * @param spec  工具描述
     * @param codec JSON 编解码端口
     * @return 参数结构
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> parameters(ToolSpec spec, JsonCodec codec) {
        Object decoded = codec.decode(spec.parametersJson(), Map.class);
        if (!(decoded instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(SCHEMA_NOT_OBJECT + spec.name());
        }
        return (Map<String, Object>) map;
    }
}
