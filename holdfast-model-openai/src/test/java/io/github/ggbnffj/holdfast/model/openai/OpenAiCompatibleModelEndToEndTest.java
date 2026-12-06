package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.internal.runtime.KernelFixture;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.testing.EntrySequences;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_CALL;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_RESULT;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * 端到端契约：内核经 OpenAI 兼容适配器对假模型服务完成只读工具的多轮运行。
 *
 * 测试接缝说明：
 * 模型服务是真实的本机 HTTP 服务，内核使用内存存储与假工具，工具调用与结果都落成条目。
 * 第二个用例专门验证长度截断的工具参数不会被执行，残缺的整批调用以失败结果回传模型。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class OpenAiCompatibleModelEndToEndTest {

    /** 智能体键。 */
    private static final String AGENT = "assistant";

    /** 模型渠道名。 */
    private static final String CHANNEL = "default";

    /** 调用者。 */
    private static final String CALLER = "alice";

    /** 模型名。 */
    private static final String MODEL = "gpt-test";

    /** 系统提示词。 */
    private static final String SYSTEM_PROMPT = "你是助理。";

    /** 用户问题。 */
    private static final String QUESTION = "查一下";

    /** 工具名。 */
    private static final String TOOL_NAME = "echo";

    /** 工具调用标识。 */
    private static final String CALL_ID = "c1";

    /** 工具参数。 */
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";

    /** 事件流结束标记。 */
    private static final String DONE = "data: [DONE]\n\n";

    /** 等待最终结果的上限，秒。 */
    private static final long WAIT_SECONDS = 20L;

    /**
     * 内核经适配器完成一次带只读工具的多轮运行，两次请求带同一个会话标识。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldRunReadOnlyToolLoopThroughTheAdapter() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(toolFrame(), finishFrame("tool_calls"), usageFrame(5, 2), DONE));
            server.enqueue(FakeModelServer.sse(textFrame("最终回答"), finishFrame("stop"), usageFrame(7, 3),
                    DONE));
            FakeTools tools = new FakeTools();
            AgentClient client = client(server, tools);
            try {
                AgentSession session = client.open(SessionSpec.of(AGENT, CALLER));
                RunOutcome outcome = run(session);

                assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
                assertThat(outcome.text()).isEqualTo("最终回答");
                assertThat(tools.calls()).isEqualTo(1);
                List<Entry> entries = session.entries(0L);
                EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                        MESSAGE_ASSISTANT, TOOL_CALL, TOOL_RESULT, MESSAGE_ASSISTANT, RUN_FINISHED);
                EntryPayload.ToolResult result = (EntryPayload.ToolResult) entries.get(5).payload();
                assertThat(result.status()).isEqualTo(ToolStatus.SUCCEEDED);
                assertThat(result.content()).isEqualTo("echo:你好");
                assertThat(server.requests()).hasSize(2);
                String sessionId = session.sessionId().value();
                assertThat(decode(server.requests().get(0).body()).get("user")).isEqualTo(sessionId);
                Map<String, Object> second = decode(server.requests().get(1).body());
                assertThat(second.get("user")).isEqualTo(sessionId);
                List<Object> messages = list(second.get("messages"));
                Map<String, Object> assistant = map(messages.get(messages.size() - 2));
                assertThat(assistant).containsEntry("role", "assistant");
                assertThat(list(assistant.get("tool_calls"))).hasSize(1);
                Map<String, Object> toolMessage = map(messages.get(messages.size() - 1));
                assertThat(toolMessage).containsEntry("role", "tool").containsEntry("tool_call_id", CALL_ID);
                assertThat((String) toolMessage.get("content")).contains("echo:你好");
            } finally {
                KernelFixture.shutdown(client);
            }
        }
    }

    /**
     * 长度截断的工具调用整批不执行，原因作为结果回传模型，运行继续到最终回答。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldNotExecuteTruncatedToolCalls() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(toolFrameWithArguments("{\"text\":\"你"), finishFrame("length"),
                    usageFrame(2, 5), DONE));
            server.enqueue(FakeModelServer.sse(textFrame("已放弃工具"), finishFrame("stop"), usageFrame(1, 1),
                    DONE));
            FakeTools tools = new FakeTools();
            AgentClient client = client(server, tools);
            try {
                AgentSession session = client.open(SessionSpec.of(AGENT, CALLER));
                RunOutcome outcome = run(session);

                assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                assertThat(outcome.text()).isEqualTo("已放弃工具");
                assertThat(tools.calls()).isZero();
                List<Entry> entries = session.entries(0L);
                EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                        MESSAGE_ASSISTANT, TOOL_CALL, TOOL_RESULT, MESSAGE_ASSISTANT, RUN_FINISHED);
                EntryPayload.ToolResult result = (EntryPayload.ToolResult) entries.get(5).payload();
                assertThat(result.status()).isEqualTo(ToolStatus.FAILED);
                assertThat(result.content()).contains("长度截断");
            } finally {
                KernelFixture.shutdown(client);
            }
        }
    }

    /**
     * 装配一个以假服务为模型端口、以内存存储与假工具为底座的内核。
     *
     * @param server 假模型服务
     * @param tools  假工具
     * @return 内核门面
     */
    private static AgentClient client(FakeModelServer server, FakeTools tools) {
        SimpleJsonCodec codec = new SimpleJsonCodec();
        OpenAiCompatibleModel model = new OpenAiCompatibleModel(
                new OpenAiModelConfig(server.baseUri(), MODEL, null), codec);
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT)
                .systemPrompt(SYSTEM_PROMPT)
                .modelChannel(CHANNEL)
                .tools(TOOL_NAME)
                .budget(new Budget(12, 40, 40000L, Duration.ofMinutes(5)))
                .build();
        return KernelFixture.client(new InMemoryExecutionStore(new SystemClock()), model, definition,
                Duration.ofSeconds(30), Duration.ZERO, codec, tools);
    }

    /**
     * 发一条消息并等最终结果。
     *
     * @param session 会话
     * @return 最终结果
     * @throws Exception 等待失败
     */
    private static RunOutcome run(AgentSession session) throws Exception {
        RunHandle handle = session.send(Message.of(QUESTION));
        return handle.outcome().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * 一条发起工具调用的增量事件。
     *
     * @return 事件流片段
     */
    private static String toolFrame() {
        return toolFrameWithArguments(ARGUMENTS);
    }

    /**
     * 一条带指定参数的工具调用增量事件。
     *
     * @param arguments 参数片段
     * @return 事件流片段
     */
    private static String toolFrameWithArguments(String arguments) {
        String function = "{\"name\":" + quote(TOOL_NAME) + ",\"arguments\":" + quote(arguments) + "}";
        String call = "{\"index\":0,\"id\":" + quote(CALL_ID) + ",\"type\":\"function\",\"function\":"
                + function + "}";
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[" + call
                + "]},\"finish_reason\":null}]}");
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
}
