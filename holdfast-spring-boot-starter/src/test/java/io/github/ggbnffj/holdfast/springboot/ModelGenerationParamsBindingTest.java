package io.github.ggbnffj.holdfast.springboot;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.RunStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 模型生成参数从宿主配置绑定并透传到真实请求体。
 *
 * 测试接缝说明：
 * 用 ApplicationContextRunner 跑自动配置，存储用内存实现，模型侧用本机假服务。
 * 未配置、显式零温度、归一化与非法值都在假服务收到的实际请求上验证；非法值在启动时失败，假服务收不到请求。
 *
 * @author liushuo
 * @date 2026/12/26
 */
@Timeout(30)
class ModelGenerationParamsBindingTest {

    /** 事件流结束帧。 */
    private static final String DONE = "data: [DONE]\n\n";

    /** JSON 解析。 */
    private final ObjectMapper json = new ObjectMapper();

    /** 只跑自动配置的运行器。 */
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(HoldfastAutoConfiguration.class))
            .withUserConfiguration(StoreConfiguration.class);

    /**
     * 新参数可以从 holdfast.models.* 绑定。
     */
    @Test
    void shouldBindGenerationParameters() {
        runner.withPropertyValues(modelAndAgent("http://127.0.0.1:1/v1"))
                .withPropertyValues(
                        "holdfast.models.default.reasoning-effort=high",
                        "holdfast.models.default.temperature=0.3",
                        "holdfast.models.default.max-output-tokens=1000")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    HoldfastProperties.ModelProperties model =
                            context.getBean(HoldfastProperties.class).models().get("default");
                    assertThat(model.reasoningEffort()).isEqualTo("high");
                    assertThat(model.temperature()).isEqualTo(0.3);
                    assertThat(model.maxOutputTokens()).isEqualTo(1000);
                });
    }

    /**
     * 不带生成参数的旧构造仍然可用，三项生成参数为空。
     */
    @Test
    void shouldKeepTheOldModelPropertiesConstructor() {
        HoldfastProperties.ModelProperties model = new HoldfastProperties.ModelProperties(
                "openai-compatible", "http://127.0.0.1:1/v1", "key", "fake-model", 16000, List.of(), 4, 8,
                Duration.ofSeconds(1), 2, 3, Duration.ofSeconds(5), 1, List.of());

        assertThat(model.reasoningEffort()).isNull();
        assertThat(model.temperature()).isNull();
        assertThat(model.maxOutputTokens()).isNull();
        assertThat(model.model()).isEqualTo("fake-model");
    }

    /**
     * 非法的思考强度让启动失败，并给出可读原因，假服务收不到请求。
     *
     * @throws Exception 启动假模型失败
     */
    @Test
    void shouldFailAtStartupWhenReasoningEffortIsUnsupported() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            runner.withPropertyValues(modelAndAgent(server.baseUri().toString()))
                    .withPropertyValues("holdfast.models.default.reasoning-effort=ultra")
                    .run(context -> {
                        assertThat(context).hasFailed();
                        assertThat(context.getStartupFailure())
                                .hasStackTraceContaining("none/low/high/max");
                    });
            assertThat(server.requests()).isEmpty();
        }
    }

    /**
     * 非有限或越界温度、非正输出上限让启动失败，假服务收不到请求。
     *
     * @throws Exception 启动假模型失败
     */
    @Test
    void shouldFailAtStartupForInvalidTemperatureAndMaxOutputTokens() throws Exception {
        List<String[]> invalid = List.of(
                new String[] {"holdfast.models.default.temperature=-0.1", "temperature"},
                new String[] {"holdfast.models.default.temperature=2.1", "temperature"},
                new String[] {"holdfast.models.default.temperature=NaN", "temperature"},
                new String[] {"holdfast.models.default.temperature=Infinity", "temperature"},
                new String[] {"holdfast.models.default.temperature=-Infinity", "temperature"},
                new String[] {"holdfast.models.default.max-output-tokens=0", "max_tokens"},
                new String[] {"holdfast.models.default.max-output-tokens=-1", "max_tokens"});
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            for (String[] item : invalid) {
                runner.withPropertyValues(modelAndAgent(server.baseUri().toString()))
                        .withPropertyValues(item[0])
                        .run(context -> {
                            assertThat(context).as(item[0]).hasFailed();
                            assertThat(context.getStartupFailure()).as(item[0])
                                    .hasStackTraceContaining(item[1]);
                        });
                assertThat(server.requests()).as(item[0]).isEmpty();
            }
        }
    }

    /**
     * 没有配置生成参数时，真实请求体不出现三个字段，旧配置行为不变。
     *
     * @throws Exception 等待运行结束失败
     */
    @Test
    void shouldOmitGenerationParametersWhenNotConfigured() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueue(finalSse("完成"));
            runner.withPropertyValues(modelAndAgent(server.baseUri().toString()))
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        AgentSession session = context.getBean(AgentClient.class)
                                .open(SessionSpec.of("assistant", "alice"));
                        RunOutcome outcome = session.send(Message.of("开始")).outcome()
                                .toCompletableFuture().get(20, TimeUnit.SECONDS);
                        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                        assertThat(server.requests()).hasSize(1);
                        Map<String, Object> body = json.readValue(server.requests().get(0).body(), Map.class);
                        assertThat(body).doesNotContainKeys("reasoning_effort", "temperature", "max_tokens");
                    });
        }
    }

    /**
     * 显式零温度仍写入真实请求体，不能被当成未配置。
     *
     * @throws Exception 等待运行结束失败
     */
    @Test
    void shouldSendZeroTemperatureInTheRequestBody() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueue(finalSse("完成"));
            runner.withPropertyValues(modelAndAgent(server.baseUri().toString()))
                    .withPropertyValues("holdfast.models.default.temperature=0")
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        AgentSession session = context.getBean(AgentClient.class)
                                .open(SessionSpec.of("assistant", "alice"));
                        RunOutcome outcome = session.send(Message.of("开始")).outcome()
                                .toCompletableFuture().get(20, TimeUnit.SECONDS);
                        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                        assertThat(server.requests()).hasSize(1);
                        Map<String, Object> body = json.readValue(server.requests().get(0).body(), Map.class);
                        assertThat(body).containsKey("temperature");
                        assertThat(((Number) body.get("temperature")).doubleValue()).isZero();
                        assertThat(body).doesNotContainKeys("reasoning_effort", "max_tokens");
                    });
        }
    }

    /**
     * 思考强度的首尾空白与大小写被归一后进入真实请求体。
     *
     * @throws Exception 等待运行结束失败
     */
    @Test
    void shouldNormalizeReasoningEffortInTheRequestBody() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueue(finalSse("完成"));
            runner.withPropertyValues(modelAndAgent(server.baseUri().toString()))
                    .withPropertyValues("holdfast.models.default.reasoning-effort=  High  ")
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        AgentSession session = context.getBean(AgentClient.class)
                                .open(SessionSpec.of("assistant", "alice"));
                        RunOutcome outcome = session.send(Message.of("开始")).outcome()
                                .toCompletableFuture().get(20, TimeUnit.SECONDS);
                        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                        assertThat(server.requests()).hasSize(1);
                        Map<String, Object> body = json.readValue(server.requests().get(0).body(), Map.class);
                        assertThat(body.get("reasoning_effort")).isEqualTo("high");
                        assertThat(body).doesNotContainKeys("temperature", "max_tokens");
                    });
        }
    }

    /**
     * 配置的生成参数进入真实请求体。
     *
     * @throws Exception 等待运行结束失败
     */
    @Test
    void shouldWriteGenerationParametersIntoTheRequestBody() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueue(finalSse("完成"));
            runner.withPropertyValues(modelAndAgent(server.baseUri().toString()))
                    .withPropertyValues(
                            "holdfast.models.default.reasoning-effort=max",
                            "holdfast.models.default.temperature=0.3",
                            "holdfast.models.default.max-output-tokens=1000")
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        AgentSession session = context.getBean(AgentClient.class)
                                .open(SessionSpec.of("assistant", "alice"));
                        RunOutcome outcome = session.send(Message.of("开始")).outcome()
                                .toCompletableFuture().get(20, TimeUnit.SECONDS);
                        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                        assertThat(server.requests()).hasSize(1);
                        Map<String, Object> body = json.readValue(server.requests().get(0).body(), Map.class);
                        assertThat(body.get("reasoning_effort")).isEqualTo("max");
                        assertThat(body.get("temperature")).isEqualTo(0.3);
                        assertThat(body.get("max_tokens")).isEqualTo(1000);
                    });
        }
    }

    /**
     * 模型与智能体的最小配置。
     *
     * @param baseUrl 模型服务根地址
     * @return 配置项
     */
    private static String[] modelAndAgent(String baseUrl) {
        return new String[] {
                "holdfast.models.default.provider=openai-compatible",
                "holdfast.models.default.base-url=" + baseUrl,
                "holdfast.models.default.model=fake-model",
                "holdfast.agents.assistant.model=default",
                "holdfast.agents.assistant.budget.max-turns=3",
                "holdfast.agents.assistant.budget.max-tool-calls=2",
                "holdfast.agents.assistant.budget.max-tokens=1000",
                "holdfast.agents.assistant.budget.max-wall-clock=2m"
        };
    }

    /**
     * 假服务回应最终答案。
     *
     * @param text 回答文本
     * @return 事件流正文
     */
    private static String finalSse(String text) {
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + text + "\"},\"finish_reason\":null}]}")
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
     * 提供一个内存执行存储，避免装配测试依赖数据库。
     */
    @Configuration(proxyBeanMethods = false)
    static class StoreConfiguration {

        /**
         * 内存执行存储。
         *
         * @return 执行存储
         */
        @Bean
        ExecutionStore executionStore() {
            return new InMemoryExecutionStore(new SystemClock());
        }
    }
}
