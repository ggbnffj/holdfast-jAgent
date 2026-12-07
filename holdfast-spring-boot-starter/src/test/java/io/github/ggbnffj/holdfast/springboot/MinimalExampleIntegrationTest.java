package io.github.ggbnffj.holdfast.springboot;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.testing.EntrySequences;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_CALL;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_RESULT;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * 设计 3.2 的最小示例端到端成立：引入 starter、store-jdbc 与 model-openai，写配置，注入 AgentClient。
 *
 * 测试接缝说明：
 * 数据源指向系统属性 holdfast.test.mysql.url 提供的真实 MySQL；模型侧是本机假服务。
 * 工具 Bean 带 AgentTool 注解，自动装配扫描后交给内核；智能体提示词从 classpath 资源读取。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(60)
class MinimalExampleIntegrationTest {

    private static final String MYSQL_URL = System.getProperty("holdfast.test.mysql.url", "");
    private static final String TABLE_PREFIX = "starter_test";
    private static final String DONE = "data: [DONE]\n\n";
    private static final String EXECUTOR_MODE = System.getProperty("holdfast.test.executor-mode", "platform");

    @Test
    void shouldRunTheDesignMinimalExample() throws Exception {
        Assumptions.assumeTrue(!MYSQL_URL.isBlank(), "未配置 holdfast.test.mysql.url，跳过数据库用例");
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueue(toolCallSse());
            server.enqueue(finalSse());
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(HoldfastAutoConfiguration.class))
                    .withUserConfiguration(IntegrationConfiguration.class)
                    .withPropertyValues(
                            "holdfast.models.default.provider=openai-compatible",
                            "holdfast.models.default.base-url=" + server.baseUri(),
                            "holdfast.models.default.api-key=test-key",
                            "holdfast.models.default.model=fake-model",
                            "holdfast.agents.assistant.system-prompt=classpath:prompts/assistant.md",
                            "holdfast.agents.assistant.model=default",
                            "holdfast.agents.assistant.mode=react",
                            "holdfast.agents.assistant.tools=echo",
                            "holdfast.agents.assistant.budget.max-turns=6",
                            "holdfast.agents.assistant.budget.max-tool-calls=4",
                            "holdfast.agents.assistant.budget.max-tokens=4000",
                            "holdfast.agents.assistant.budget.max-wall-clock=2m",
                            "holdfast.executor.mode=" + EXECUTOR_MODE,
                            "holdfast.tables-prefix=" + TABLE_PREFIX,
                            "holdfast.store.auto-upgrade=true",
                            "holdfast.progress.persist-interval=0")
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        AgentClient client = context.getBean(AgentClient.class);
                        AgentSession session = client.open(SessionSpec.of("assistant", "alice"));
                        RunHandle handle = session.send(Message.of("你好"));
                        RunOutcome outcome = handle.outcome().toCompletableFuture()
                                .get(30, TimeUnit.SECONDS);
                        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                        assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
                        assertThat(outcome.text()).isEqualTo("完成");
                        assertThat(context.getBean(EchoTool.class).calls()).isEqualTo(1);
                        List<Entry> entries = session.entries(0L);
                        EntrySequences.assertSequence(entries, SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                                MESSAGE_ASSISTANT, TOOL_CALL, TOOL_RESULT, MESSAGE_ASSISTANT, RUN_FINISHED);
                        EntryPayload.ToolResult result = (EntryPayload.ToolResult) entries.get(5).payload();
                        assertThat(result.status()).isEqualTo(ToolStatus.SUCCEEDED);
                        assertThat(result.content()).isEqualTo("echo:你好");
                        assertThat(server.requests()).hasSize(2);
                        assertThat(server.requests().get(0).headers().get("authorization"))
                                .isEqualTo("Bearer test-key");
                        Map<String, Object> first = parse(server.requests().get(0).body());
                        assertThat(first.get("model")).isEqualTo("fake-model");
                        List<Object> messages = list(first.get("messages"));
                        Map<String, Object> system = map(messages.get(0));
                        assertThat(system.get("role")).isEqualTo("system");
                        assertThat((String) system.get("content")).contains("你是助手");
                        assertThat(list(first.get("tools"))).hasSize(1);
                    });
        }
    }

    /**
     * 假服务第一次回应一条工具调用。
     *
     * @return 事件流正文
     */
    private static String toolCallSse() {
        String arguments = "{\"text\":\"你好\"}";
        String encoded = arguments.replace("\\", "\\\\").replace("\"", "\\\"");
        String call = "{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":"
                + "{\"name\":\"echo\",\"arguments\":\"" + encoded + "\"}}";
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[" + call
                + "]},\"finish_reason\":null}]}")
                + data("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}")
                + data("{\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}")
                + DONE;
    }

    /**
     * 假服务第二次回应最终答案。
     *
     * @return 事件流正文
     */
    private static String finalSse() {
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"完成\"},\"finish_reason\":null}]}")
                + data("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}")
                + data("{\"choices\":[],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":3}}")
                + DONE;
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
     * 解析请求正文。
     *
     * @param json JSON 文本
     * @return 对象
     * @throws Exception 解析失败
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> parse(String json) throws Exception {
        return new ObjectMapper().readValue(json, Map.class);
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
     * 端到端测试的宿主配置：MySQL 数据源与一个工具 Bean。
     */
    @Configuration(proxyBeanMethods = false)
    static class IntegrationConfiguration {

        /**
         * 指向测试 MySQL 的数据源。
         *
         * @return 数据源
         */
        @Bean
        DataSource dataSource() {
            String user = System.getProperty("holdfast.test.mysql.user", "root");
            String password = System.getProperty("holdfast.test.mysql.password", "");
            return new DriverManagerDataSource(MYSQL_URL, user, password);
        }

        /**
         * 带 AgentTool 方法的业务 Bean。
         *
         * @return 工具 Bean
         */
        @Bean
        EchoTool echoTool() {
            return new EchoTool();
        }
    }

    /**
     * 一个只读工具 Bean，供自动装配扫描。
     */
    static class EchoTool {

        /** 调用次数。 */
        private final AtomicInteger calls = new AtomicInteger();

        /**
         * 回显输入。
         *
         * @param text 输入文本
         * @return 回显结果
         */
        @AgentTool(name = "echo", description = "回显输入")
        public String echo(@ToolParam("文本") String text) {
            calls.incrementAndGet();
            return "echo:" + text;
        }

        /**
         * 调用次数。
         *
         * @return 次数
         */
        int calls() {
            return calls.get();
        }
    }
}
