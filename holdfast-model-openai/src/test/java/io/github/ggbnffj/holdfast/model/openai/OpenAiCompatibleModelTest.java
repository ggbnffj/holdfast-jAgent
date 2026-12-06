package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * OpenAI 兼容适配器的契约测试：请求形状、流式归一、宽容诊断、九类错误映射与按需拉取。
 *
 * 测试接缝说明：
 * 对手方是假模型服务，按脚本回应事件流、错误状态或中途断流。每个用例单独起一个服务，
 * 断言通过真实 HTTP 链路收到的片段序列与请求正文，不 mock HTTP 客户端。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(20)
class OpenAiCompatibleModelTest {

    /** 模型名。 */
    private static final String MODEL = "gpt-test";

    /** 密钥。 */
    private static final String API_KEY = "secret";

    /** 会话标识。 */
    private static final String SESSION = "session-1";

    /** 系统提示词。 */
    private static final String SYSTEM_PROMPT = "你是助理。";

    /** 用户问题。 */
    private static final String QUESTION = "你好";

    /** 工具名。 */
    private static final String TOOL_NAME = "echo";

    /** 工具说明。 */
    private static final String TOOL_DESCRIPTION = "回显输入";

    /** 工具参数结构。 */
    private static final String TOOL_SCHEMA =
            "{\"type\":\"object\",\"properties\":{\"text\":{\"type\":\"string\"}},\"required\":[\"text\"]}";

    /** 事件流结束标记。 */
    private static final String DONE = "data: [DONE]\n\n";

    /** 等待片段与终态的上限，秒。 */
    private static final long WAIT_SECONDS = 10L;

    /** 判断没有多余片段时观察的时长，毫秒。 */
    private static final long SETTLE_MILLIS = 100L;

    /** JSON 编解码器。 */
    private final SimpleJsonCodec codec = new SimpleJsonCodec();

    /**
     * 文本、用量与结束原因归一，请求携带会话标识、工具描述与鉴权头。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldNormalizeTextUsageAndCarrySessionId() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(textFrame("你"), textFrame("好"), finishFrame("stop"),
                    usageFrame(3, 4), DONE));

            List<ModelChunk> chunks = collect(model(server, ModelDiagnostics.NONE).stream(request()));

            assertThat(chunks).containsExactly(
                    new ModelChunk.TextDelta("你"),
                    new ModelChunk.TextDelta("好"),
                    new ModelChunk.Completed(new Usage(3, 4), FinishReason.STOP));
            FakeModelServer.RecordedRequest recorded = server.requests().get(0);
            assertThat(recorded.method()).isEqualTo("POST");
            assertThat(recorded.path()).isEqualTo("/v1/chat/completions");
            assertThat(recorded.headers().get("authorization")).isEqualTo("Bearer " + API_KEY);
            assertThat(recorded.headers().get("accept")).isEqualTo("text/event-stream");
            Map<String, Object> body = decode(recorded.body());
            assertThat(body.get("model")).isEqualTo(MODEL);
            assertThat(body.get("stream")).isEqualTo(true);
            assertThat(body.get("user")).isEqualTo(SESSION);
            List<Object> messages = list(body.get("messages"));
            assertThat(map(messages.get(0))).containsEntry("role", "system").containsEntry("content", SYSTEM_PROMPT);
            assertThat(map(messages.get(1))).containsEntry("role", "user").containsEntry("content", QUESTION);
            Map<String, Object> function = map(map(list(body.get("tools")).get(0)).get("function"));
            assertThat(function).containsEntry("name", TOOL_NAME).containsEntry("description", TOOL_DESCRIPTION);
            assertThat(map(function.get("parameters"))).containsEntry("type", "object");
        }
    }

    /**
     * 工具调用增量按调用拼接，缺标识与名称的后续片段并到已有的调用上。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldStitchToolCallFragments() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(toolFrame(0, "c1", TOOL_NAME, "{\"text\":"),
                    toolFrame(0, null, null, "\"你好\"}"), finishFrame("tool_calls"), usageFrame(2, 5), DONE));

            List<ModelChunk> chunks = collect(model(server, ModelDiagnostics.NONE).stream(request()));

            assertThat(chunks).containsExactly(
                    new ModelChunk.ToolCallRequest(new ToolCall("c1", TOOL_NAME, "{\"text\":\"你好\"}")),
                    new ModelChunk.Completed(new Usage(2, 5), FinishReason.TOOL_CALLS));
        }
    }

    /**
     * 缺下标与标识的工具调用按到达顺序补一个稳定的调用，并各记一条宽容计数。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldSynthesizeMissingToolIndexAndId() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(data("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":["
                    + "{\"type\":\"function\",\"function\":{\"name\":\"echo\",\"arguments\":\"{}\"}}]},"
                    + "\"finish_reason\":null}]}"), finishFrame("tool_calls"), usageFrame(1, 1), DONE));
            List<ModelLeniency> leniencies = new CopyOnWriteArrayList<>();

            List<ModelChunk> chunks = collect(model(server, leniencies::add).stream(request()));

            assertThat(chunks).containsExactly(
                    new ModelChunk.ToolCallRequest(new ToolCall("call_0", TOOL_NAME, "{}")),
                    new ModelChunk.Completed(new Usage(1, 1), FinishReason.TOOL_CALLS));
            assertThat(leniencies).containsExactlyInAnyOrder(ModelLeniency.MISSING_TOOL_INDEX,
                    ModelLeniency.MISSING_TOOL_ID);
        }
    }

    /**
     * 缺名称的调用丢弃，缺参数的调用补空对象，各记一条宽容计数。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldDropToolCallsWithoutNameAndDefaultMissingArguments() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(data("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":["
                    + "{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":{\"name\":\"echo\"}},"
                    + "{\"index\":1,\"id\":\"c2\",\"type\":\"function\",\"function\":{\"arguments\":\"{}\"}}]},"
                    + "\"finish_reason\":null}]}"), finishFrame("tool_calls"), usageFrame(1, 1), DONE));
            List<ModelLeniency> leniencies = new CopyOnWriteArrayList<>();

            List<ModelChunk> chunks = collect(model(server, leniencies::add).stream(request()));

            assertThat(chunks).containsExactly(
                    new ModelChunk.ToolCallRequest(new ToolCall("c1", TOOL_NAME, "{}")),
                    new ModelChunk.Completed(new Usage(1, 1), FinishReason.TOOL_CALLS));
            assertThat(leniencies).containsExactly(ModelLeniency.INCOMPLETE_TOOL_CALL,
                    ModelLeniency.INCOMPLETE_TOOL_CALL);
        }
    }

    /**
     * 内容过滤的结束原因归一为对应取值，不当作正常结束。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldMapContentFilterFinishReason() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(textFrame("部分"), finishFrame("content_filter"),
                    usageFrame(1, 1), DONE));

            List<ModelChunk> chunks = collect(model(server, ModelDiagnostics.NONE).stream(request()));

            assertThat(chunks).containsExactly(
                    new ModelChunk.TextDelta("部分"),
                    new ModelChunk.Completed(new Usage(1, 1), FinishReason.CONTENT_FILTER));
        }
    }

    /**
     * 事件流里返回的错误对象也映射到错误类别。
     *
     * @throws Exception 等待失败结果失败
     */
    @Test
    void shouldMapStreamErrorObject() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(data("{\"error\":{\"code\":\"context_length_exceeded\","
                    + "\"message\":\"maximum context\"}}"), DONE));

            ModelException failure = failureOf(model(server, ModelDiagnostics.NONE).stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.CONTEXT_OVERFLOW);
        }
    }

    /**
     * 长度截断的信号与残缺参数原样交给内核，由内核拒绝整批调用。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldKeepLengthTruncationAndPartialArguments() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(toolFrame(0, "c1", TOOL_NAME, "{\"text\":\"你"),
                    finishFrame("length"), usageFrame(2, 5), DONE));

            List<ModelChunk> chunks = collect(model(server, ModelDiagnostics.NONE).stream(request()));

            assertThat(chunks).containsExactly(
                    new ModelChunk.ToolCallRequest(new ToolCall("c1", TOOL_NAME, "{\"text\":\"你")),
                    new ModelChunk.Completed(new Usage(2, 5), FinishReason.LENGTH));
        }
    }

    /**
     * 响应被拆成任意字节片到达时仍能还原出完整事件，包括多字节字符被切开的情形。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldHandleSplitFramesAndHalfPackets() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            byte[] body = (textFrame("你好") + finishFrame("stop") + usageFrame(1, 2) + DONE)
                    .getBytes(StandardCharsets.UTF_8);
            server.enqueue(FakeModelServer.sseSplit(body, 1));

            List<ModelChunk> chunks = collect(model(server, ModelDiagnostics.NONE).stream(request()));

            assertThat(chunks).containsExactly(
                    new ModelChunk.TextDelta("你好"),
                    new ModelChunk.Completed(new Usage(1, 2), FinishReason.STOP));
        }
    }

    /**
     * 不认识的事件被忽略并记一条宽容计数。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldIgnoreUnknownEventsAndReportLeniency() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse("event: ping\n\n", data("{\"type\":\"ping\"}"), textFrame("好"),
                    finishFrame("stop"), usageFrame(1, 1), DONE));
            List<ModelLeniency> leniencies = new CopyOnWriteArrayList<>();

            List<ModelChunk> chunks = collect(model(server, leniencies::add).stream(request()));

            assertThat(chunks).containsExactly(
                    new ModelChunk.TextDelta("好"),
                    new ModelChunk.Completed(new Usage(1, 1), FinishReason.STOP));
            assertThat(leniencies).containsExactly(ModelLeniency.UNKNOWN_EVENT);
        }
    }

    /**
     * 缺用量与结束原因时取默认值，各记一条宽容计数。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldDefaultMissingUsageAndFinishReason() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(textFrame("好"), DONE));
            List<ModelLeniency> leniencies = new CopyOnWriteArrayList<>();

            List<ModelChunk> chunks = collect(model(server, leniencies::add).stream(request()));

            assertThat(chunks).containsExactly(
                    new ModelChunk.TextDelta("好"),
                    new ModelChunk.Completed(Usage.NONE, FinishReason.STOP));
            assertThat(leniencies).containsExactlyInAnyOrder(ModelLeniency.MISSING_USAGE,
                    ModelLeniency.MISSING_FINISH_REASON);
        }
    }

    /**
     * 不认识的结束原因归为未知，并记一条宽容计数。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldMapUnknownFinishReason() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(textFrame("好"), finishFrame("eos"), usageFrame(1, 1), DONE));
            List<ModelLeniency> leniencies = new CopyOnWriteArrayList<>();

            List<ModelChunk> chunks = collect(model(server, leniencies::add).stream(request()));

            assertThat(chunks).containsExactly(
                    new ModelChunk.TextDelta("好"),
                    new ModelChunk.Completed(new Usage(1, 1), FinishReason.UNKNOWN));
            assertThat(leniencies).containsExactly(ModelLeniency.UNKNOWN_FINISH_REASON);
        }
    }

    /**
     * 内容类型不是事件流时仍尝试解析，并记一条宽容计数。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldReportUnexpectedContentType() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(exchange -> {
                byte[] body = (textFrame("好") + finishFrame("stop") + usageFrame(1, 1) + DONE)
                        .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
                exchange.getResponseBody().close();
            });
            List<ModelLeniency> leniencies = new CopyOnWriteArrayList<>();

            List<ModelChunk> chunks = collect(model(server, leniencies::add).stream(request()));

            assertThat(chunks).containsExactly(
                    new ModelChunk.TextDelta("好"),
                    new ModelChunk.Completed(new Usage(1, 1), FinishReason.STOP));
            assertThat(leniencies).containsExactly(ModelLeniency.UNEXPECTED_CONTENT_TYPE);
        }
    }

    /**
     * 流在完成片段之前断开会以连接失败终止，不冒充正常完成。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldFailWhenStreamBreaksMidway() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            byte[] body = (textFrame("半") + textFrame("句")).getBytes(StandardCharsets.UTF_8);
            server.enqueue(FakeModelServer.ssePrefix(body, body.length));

            ModelException failure = failureOf(model(server, ModelDiagnostics.NONE).stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.CONNECTION_FAILED);
        }
    }

    /**
     * 事件正文不是合法 JSON 时以响应无法解析终止。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldRejectMalformedJson() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(data("{不是 JSON}"), DONE));

            ModelException failure = failureOf(model(server, ModelDiagnostics.NONE).stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.UNPARSEABLE_RESPONSE);
        }
    }

    /**
     * 供应商的 HTTP 错误映射到对应的错误类别，不原样透传报文。
     *
     * @param status    HTTP 状态
     * @param body      错误正文
     * @param category  期望的错误类别
     * @throws Exception 等待失败结果失败
     */
    @ParameterizedTest
    @MethodSource("httpErrors")
    void shouldMapHttpErrorsToCategories(int status, String body, ModelErrorCategory category) throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(status, body));

            ModelException failure = failureOf(model(server, ModelDiagnostics.NONE).stream(request()));

            assertThat(failure.category()).isEqualTo(category);
            assertThat(failure.getMessage()).startsWith("模型渠道返回");
        }
    }

    /**
     * 连接不上服务时以连接失败终止。
     *
     * @throws Exception 等待失败结果失败
     */
    @Test
    void shouldMapConnectFailure() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            port = socket.getLocalPort();
        }
        OpenAiModelConfig config = new OpenAiModelConfig(URI.create("http://127.0.0.1:" + port + "/v1"), MODEL, null);
        OpenAiCompatibleModel model = new OpenAiCompatibleModel(config, codec);

        ModelException failure = failureOf(model.stream(request()));

        assertThat(failure.category()).isEqualTo(ModelErrorCategory.CONNECTION_FAILED);
    }

    /**
     * 没有申请就不推送片段；一次只申请一个，就一次只收到一个。
     *
     * @throws Exception 等待片段失败
     */
    @Test
    void shouldDeliverOnlyAsManyChunksAsDemanded() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(textFrame("一"), textFrame("二"), finishFrame("stop"),
                    usageFrame(1, 1), DONE));
            DemandingSubscriber subscriber = new DemandingSubscriber(1);

            model(server, ModelDiagnostics.NONE).stream(request()).subscribe(subscriber);

            assertThat(subscriber.awaitChunk()).isEqualTo(new ModelChunk.TextDelta("一"));
            assertThat(subscriber.delivered()).hasSize(1);
            Thread.sleep(SETTLE_MILLIS);
            assertThat(subscriber.delivered()).hasSize(1);
            subscriber.request(1);
            assertThat(subscriber.awaitChunk()).isEqualTo(new ModelChunk.TextDelta("二"));
            subscriber.request(1);
            assertThat(subscriber.awaitChunk())
                    .isEqualTo(new ModelChunk.Completed(new Usage(1, 1), FinishReason.STOP));
            subscriber.awaitDone();
        }
    }

    /**
     * HTTP 错误状态与正文的组合。
     *
     * @return 参数化用例
     */
    private static Stream<Arguments> httpErrors() {
        return Stream.of(
                Arguments.of(429, "{\"error\":{\"type\":\"rate_limit_error\",\"message\":\"slow down\"}}",
                        ModelErrorCategory.RATE_LIMITED),
                Arguments.of(503, "{\"error\":{\"type\":\"server_error\",\"message\":\"down\"}}",
                        ModelErrorCategory.SERVICE_UNAVAILABLE),
                Arguments.of(504, "{\"error\":{\"type\":\"timeout\",\"message\":\"gateway timeout\"}}",
                        ModelErrorCategory.TIMEOUT),
                Arguments.of(400, "{\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"maximum context\"}}",
                        ModelErrorCategory.CONTEXT_OVERFLOW),
                Arguments.of(401, "{\"error\":{\"type\":\"authentication_error\",\"message\":\"bad key\"}}",
                        ModelErrorCategory.AUTHENTICATION_FAILED),
                Arguments.of(400, "{\"error\":{\"type\":\"invalid_request_error\",\"message\":\"bad param\"}}",
                        ModelErrorCategory.INVALID_REQUEST),
                Arguments.of(400, "{\"error\":{\"code\":\"content_filter\",\"message\":\"blocked\"}}",
                        ModelErrorCategory.CONTENT_FILTERED));
    }

    /**
     * 造一个指向假服务的适配器。
     *
     * @param server      假模型服务
     * @param diagnostics 宽容事件接收方
     * @return 适配器
     */
    private OpenAiCompatibleModel model(FakeModelServer server, ModelDiagnostics diagnostics) {
        OpenAiModelConfig config = new OpenAiModelConfig(server.baseUri(), MODEL, API_KEY);
        return new OpenAiCompatibleModel(config, codec, diagnostics, OpenAiChannelPolicy.permissive());
    }

    /**
     * 一次带会话标识、系统提示词与一个工具的模型输入。
     *
     * @return 模型输入
     */
    private static ModelRequest request() {
        return new ModelRequest(SYSTEM_PROMPT, List.of(ModelMessage.user(QUESTION)),
                List.of(new ToolSpec(TOOL_NAME, TOOL_DESCRIPTION, TOOL_SCHEMA)), new SessionId(SESSION), List.of());
    }

    /**
     * 一条文本增量事件。
     *
     * @param text 文本
     * @return 事件流片段
     */
    private static String textFrame(String text) {
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"content\":" + quote(text)
                + "},\"finish_reason\":null}]}");
    }

    /**
     * 一条结束原因事件。
     *
     * @param reason 结束原因
     * @return 事件流片段
     */
    private static String finishFrame(String reason) {
        return data("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":" + quote(reason) + "}]}");
    }

    /**
     * 一条用量事件。
     *
     * @param input  输入 token 数
     * @param output 输出 token 数
     * @return 事件流片段
     */
    private static String usageFrame(int input, int output) {
        return data("{\"choices\":[],\"usage\":{\"prompt_tokens\":" + input + ",\"completion_tokens\":"
                + output + "}}");
    }

    /**
     * 一条工具调用增量事件。标识、名称与参数为 null 时省略对应字段。
     *
     * @param index     调用下标
     * @param id        调用标识，可以为 null
     * @param name      工具名，可以为 null
     * @param arguments 参数片段，可以为 null
     * @return 事件流片段
     */
    private static String toolFrame(int index, String id, String name, String arguments) {
        StringBuilder function = new StringBuilder();
        if (name != null) {
            function.append("\"name\":").append(quote(name));
        }
        if (arguments != null) {
            if (function.length() > 0) {
                function.append(',');
            }
            function.append("\"arguments\":").append(quote(arguments));
        }
        StringBuilder call = new StringBuilder("{\"index\":").append(index);
        if (id != null) {
            call.append(",\"id\":").append(quote(id));
        }
        call.append(",\"type\":\"function\",\"function\":{").append(function).append("}}");
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[" + call
                + "]},\"finish_reason\":null}]}");
    }

    /**
     * 一条事件流数据帧。
     *
     * @param json 数据正文
     * @return 事件流片段
     */
    private static String data(String json) {
        return "data: " + json + "\n\n";
    }

    /**
     * 把字符串写成 JSON 字符串字面量。
     *
     * @param value 原字符串
     * @return JSON 字符串
     */
    private static String quote(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    /**
     * 收齐一次流并返回片段。
     *
     * @param publisher 片段流
     * @return 片段列表
     * @throws Exception 等待失败，或流以错误结束
     */
    private static List<ModelChunk> collect(Flow.Publisher<ModelChunk> publisher) throws Exception {
        CollectingSubscriber subscriber = new CollectingSubscriber();
        publisher.subscribe(subscriber);
        return subscriber.await();
    }

    /**
     * 等一次流以错误结束并返回异常。
     *
     * @param publisher 片段流
     * @return 模型异常
     * @throws Exception 等待失败，或流正常结束
     */
    private static ModelException failureOf(Flow.Publisher<ModelChunk> publisher) throws Exception {
        CollectingSubscriber subscriber = new CollectingSubscriber();
        publisher.subscribe(subscriber);
        try {
            subscriber.await();
        } catch (ExecutionException exception) {
            assertThat(exception.getCause()).isInstanceOf(ModelException.class);
            return (ModelException) exception.getCause();
        }
        throw new AssertionError("模型流正常结束了，但用例期待一次错误");
    }

    /**
     * 解析请求正文。
     *
     * @param json JSON 文本
     * @return 对象
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> decode(String json) {
        return new SimpleJsonCodec().decode(json, Map.class);
    }

    /**
     * 把解析结果当成对象。
     *
     * @param value 解析结果
     * @return 对象
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) {
        return (Map<String, Object>) value;
    }

    /**
     * 把解析结果当成数组。
     *
     * @param value 解析结果
     * @return 数组
     */
    @SuppressWarnings("unchecked")
    private static List<Object> list(Object value) {
        return (List<Object>) value;
    }

    /**
     * 一次收齐全部片段的订阅者。
     */
    private static final class CollectingSubscriber implements Flow.Subscriber<ModelChunk> {

        /** 收到的片段。 */
        private final List<ModelChunk> chunks = new CopyOnWriteArrayList<>();

        /** 收齐或失败时完成。 */
        private final CompletableFuture<List<ModelChunk>> outcome = new CompletableFuture<>();

        /**
         * 申请全部片段。
         *
         * @param subscription 订阅凭证
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            subscription.request(Long.MAX_VALUE);
        }

        /**
         * 收下一个片段。
         *
         * @param chunk 片段
         */
        @Override
        public void onNext(ModelChunk chunk) {
            chunks.add(chunk);
        }

        /**
         * 以错误结束。
         *
         * @param throwable 错误
         */
        @Override
        public void onError(Throwable throwable) {
            outcome.completeExceptionally(throwable);
        }

        /**
         * 正常结束。
         */
        @Override
        public void onComplete() {
            outcome.complete(List.copyOf(chunks));
        }

        /**
         * 等流结束并返回片段。
         *
         * @return 片段列表
         * @throws Exception 等待超时，或流以错误结束
         */
        List<ModelChunk> await() throws Exception {
            return outcome.get(WAIT_SECONDS, TimeUnit.SECONDS);
        }
    }

    /**
     * 按申请数接收片段的订阅者，用来验证按需拉取。
     */
    private static final class DemandingSubscriber implements Flow.Subscriber<ModelChunk> {

        /** 已交付的片段。 */
        private final List<ModelChunk> delivered = new CopyOnWriteArrayList<>();

        /** 新片段到达的通知。 */
        private final BlockingQueue<ModelChunk> arrivals = new LinkedBlockingQueue<>();

        /** 正常结束时完成。 */
        private final CompletableFuture<Void> done = new CompletableFuture<>();

        /** 订阅凭证。 */
        private Flow.Subscription subscription;

        /** 初始申请数。 */
        private final long initialDemand;

        /**
         * 用初始申请数构造。
         *
         * @param initialDemand 初始申请数
         */
        DemandingSubscriber(long initialDemand) {
            this.initialDemand = initialDemand;
        }

        /**
         * 申请给定的片段数。
         *
         * @param subscription 订阅凭证
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(initialDemand);
        }

        /**
         * 记下一个片段。
         *
         * @param chunk 片段
         */
        @Override
        public void onNext(ModelChunk chunk) {
            delivered.add(chunk);
            arrivals.add(chunk);
        }

        /**
         * 以错误结束。
         *
         * @param throwable 错误
         */
        @Override
        public void onError(Throwable throwable) {
            done.completeExceptionally(throwable);
        }

        /**
         * 正常结束。
         */
        @Override
        public void onComplete() {
            done.complete(null);
        }

        /**
         * 再申请若干个片段。
         *
         * @param count 申请数
         */
        void request(long count) {
            subscription.request(count);
        }

        /**
         * 等下一个片段。
         *
         * @return 片段
         * @throws InterruptedException 等待被中断
         */
        ModelChunk awaitChunk() throws InterruptedException {
            ModelChunk chunk = arrivals.poll(WAIT_SECONDS, TimeUnit.SECONDS);
            assertThat(chunk).as("等待下一个片段").isNotNull();
            return chunk;
        }

        /**
         * 已交付的片段。
         *
         * @return 片段列表
         */
        List<ModelChunk> delivered() {
            return List.copyOf(delivered);
        }

        /**
         * 等流正常结束。
         *
         * @throws Exception 等待超时，或流以错误结束
         */
        void awaitDone() throws Exception {
            done.get(WAIT_SECONDS, TimeUnit.SECONDS);
        }
    }
}
