package io.github.ggbnffj.holdfast.springboot;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.springboot.internal.AdapterFactory;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * starter 对同渠道多凭据故障切换的绑定与装配：默认关闭，显式开启后使用 api-key 与 api-keys 组成的凭据池。
 *
 * 测试接缝说明：
 * 直接经装配入口创建模型端口，模型服务是本地假服务；真实运行用 ApplicationContextRunner 跑自动配置，
 * 存储用内存实现。凭据是合成测试数据，不连接任何真实服务。
 *
 * @author liushuo
 * @date 2026/12/26
 */
@Timeout(30)
class CredentialFailoverConfigTest {

    /** 渠道名。 */
    private static final String CHANNEL = "default";

    /** 模型名。 */
    private static final String MODEL = "gpt-test";

    /** 主密钥。 */
    private static final String SECRET_ONE = "sk-starter-one";

    /** 备用密钥。 */
    private static final String SECRET_TWO = "sk-starter-two";

    /** 鉴权失败正文。 */
    private static final String AUTH_BODY = "{\"error\":{\"type\":\"authentication_error\",\"message\":\"bad key\"}}";

    /** 事件流结束标记。 */
    private static final String DONE = "data: [DONE]\n\n";

    /** 等待上限。 */
    private static final Duration WAIT = Duration.ofSeconds(5);

    /**
     * 默认关闭故障切换时，即使配置了 api-keys 也不会切换，保持既有单凭据行为。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldKeepSingleCredentialBehaviorByDefault() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueueJson(401, AUTH_BODY);
            server.enqueue(successSse("不该出现"));
            ModelPort port = AdapterFactory.openAiModel(CHANNEL,
                    properties(server, SECRET_ONE, List.of(SECRET_TWO), null), new SimpleJsonCodec(), WAIT,
                    TelemetryEmitter.NONE);

            ModelException failure = failureOf(port.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(server.requests()).hasSize(1);
            assertThat(server.requests().get(0).headers().get("authorization")).isEqualTo("Bearer " + SECRET_ONE);
        }
    }

    /**
     * 显式开启后，鉴权失败在首个增量前切换到备用密钥。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldSwitchToTheBackupKeyWhenExplicitlyEnabled() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueueJson(401, AUTH_BODY);
            server.enqueue(successSse("答"));
            ModelPort port = AdapterFactory.openAiModel(CHANNEL,
                    properties(server, SECRET_ONE, List.of(SECRET_TWO), true), new SimpleJsonCodec(), WAIT,
                    TelemetryEmitter.NONE);

            assertThat(collectText(port.stream(request()))).isEqualTo("答");
            assertThat(server.requests()).hasSize(2);
            assertThat(server.requests().get(0).headers().get("authorization")).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(server.requests().get(1).headers().get("authorization")).isEqualTo("Bearer " + SECRET_TWO);
        }
    }

    /**
     * 开启但只配置主密钥时仍是单凭据，不额外派发。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldNotSwitchWhenOnlyThePrimaryKeyIsConfigured() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueueJson(401, AUTH_BODY);
            server.enqueue(successSse("不该出现"));
            ModelPort port = AdapterFactory.openAiModel(CHANNEL,
                    properties(server, SECRET_ONE, List.of(), true), new SimpleJsonCodec(), WAIT,
                    TelemetryEmitter.NONE);

            ModelException failure = failureOf(port.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(server.requests()).hasSize(1);
            assertThat(server.requests().get(0).headers().get("authorization")).isEqualTo("Bearer " + SECRET_ONE);
        }
    }

    /**
     * 备用密钥与主密钥相同时去重后仍是单凭据，不额外派发。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldTreatADuplicatedBackupKeyAsASingleCredential() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueueJson(401, AUTH_BODY);
            server.enqueue(successSse("不该出现"));
            ModelPort port = AdapterFactory.openAiModel(CHANNEL,
                    properties(server, " " + SECRET_ONE + " ", List.of(SECRET_ONE, " "), true),
                    new SimpleJsonCodec(), WAIT, TelemetryEmitter.NONE);

            ModelException failure = failureOf(port.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(server.requests()).hasSize(1);
            assertThat(server.requests().get(0).headers().get("authorization")).isEqualTo("Bearer " + SECRET_ONE);
        }
    }

    /**
     * 显式写 false 与不写的行为一致：仍走单凭据路径，备用密钥不参与。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldTreatAnExplicitFalseLikeUnset() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueueJson(401, AUTH_BODY);
            server.enqueue(successSse("不该出现"));
            ModelPort port = AdapterFactory.openAiModel(CHANNEL,
                    properties(server, SECRET_ONE, List.of(SECRET_TWO), false), new SimpleJsonCodec(), WAIT,
                    TelemetryEmitter.NONE);

            ModelException failure = failureOf(port.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(server.requests()).hasSize(1);
            assertThat(server.requests().get(0).headers().get("authorization")).isEqualTo("Bearer " + SECRET_ONE);
        }
    }

    /**
     * 经自动装配的真实运行：鉴权失败后切换到备用密钥并完成；配置快照、条目与请求正文都不含密钥本身。
     * 存储用内存实现，模型服务是本机假服务。
     *
     * @throws Exception 等待运行结束失败
     */
    @Test
    void shouldFailoverInsideARealRunAndKeepKeysOutOfTheSnapshotAndEntries() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueueJson(401, AUTH_BODY);
            server.enqueue(successSse("答"));
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(HoldfastAutoConfiguration.class))
                    .withUserConfiguration(StoreConfiguration.class)
                    .withPropertyValues(modelAndAgent(server.baseUri().toString()))
                    .withPropertyValues("holdfast.models.default.api-key=" + SECRET_ONE,
                            "holdfast.models.default.api-keys=" + SECRET_TWO,
                            "holdfast.models.default.credential-failover=true")
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        AgentSession session = context.getBean(AgentClient.class)
                                .open(SessionSpec.of("assistant", "alice"));
                        RunOutcome outcome = session.send(Message.of("开始")).outcome()
                                .toCompletableFuture().get(20, TimeUnit.SECONDS);

                        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                        assertThat(outcome.text()).isEqualTo("答");
                        assertThat(server.requests()).hasSize(2);
                        assertThat(server.requests().get(0).headers().get("authorization"))
                                .isEqualTo("Bearer " + SECRET_ONE);
                        assertThat(server.requests().get(1).headers().get("authorization"))
                                .isEqualTo("Bearer " + SECRET_TWO);
                        for (StarterFakeModelServer.RecordedRequest recorded : server.requests()) {
                            assertThat(recorded.body()).as("请求正文不含密钥").doesNotContain(SECRET_ONE, SECRET_TWO);
                        }

                        ExecutionStore store = context.getBean(ExecutionStore.class);
                        RunRecord run = store.run(outcome.runId()).orElseThrow();
                        ConfigSnapshot snapshot = store.configSnapshot(run.configHash()).orElseThrow();
                        assertThat(snapshot.modelChannel()).isEqualTo(CHANNEL);
                        assertThat(snapshot.toString()).as("配置快照不含密钥")
                                .doesNotContain(SECRET_ONE, SECRET_TWO);
                        for (Entry entry : store.entries(outcome.sessionId(), 0L)) {
                            assertThat(entry.payload().toString()).as("条目不含密钥")
                                    .doesNotContain(SECRET_ONE, SECRET_TWO);
                        }
                        for (RunAttemptRecord attempt : store.runAttempts(outcome.runId())) {
                            assertThat(attempt.toString()).as("运行尝试不含密钥")
                                    .doesNotContain(SECRET_ONE, SECRET_TWO);
                        }
                    });
        }
    }

    /**
     * 模型与智能体的最小配置；密钥相关配置由各用例追加。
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
                "holdfast.agents.assistant.budget.max-wall-clock=2m"};
    }

    /**
     * 构造指向假模型服务的渠道配置，其余治理参数与生成参数取默认值。
     *
     * @param server             假模型服务
     * @param apiKey             主密钥
     * @param apiKeys            备用密钥列表
     * @param credentialFailover 故障切换开关
     * @return 渠道配置
     */
    private static HoldfastProperties.ModelProperties properties(StarterFakeModelServer server, String apiKey,
            List<String> apiKeys, Boolean credentialFailover) {
        return new HoldfastProperties.ModelProperties("openai-compatible", server.baseUri().toString(), apiKey, MODEL,
                null, List.of(), null, null, null, null, null, null, null, apiKeys, null, null, null,
                credentialFailover);
    }

    /**
     * 一次不带会话标识与工具的模型输入。
     *
     * @return 模型输入
     */
    private static ModelRequest request() {
        return new ModelRequest("你是助理。", List.of(ModelMessage.user("你好")), List.of(), null, List.of());
    }

    /**
     * 一次成功的流式回复。
     *
     * @param text 回复文本
     * @return 事件流正文
     */
    private static String successSse(String text) {
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + text
                + "\"},\"finish_reason\":null}]}")
                + data("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}")
                + data("{\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1}}") + DONE;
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
     * 收齐一次流并把文本增量拼起来。
     *
     * @param publisher 片段流
     * @return 文本
     * @throws Exception 等待失败，或流以错误结束
     */
    private static String collectText(Flow.Publisher<ModelChunk> publisher) throws Exception {
        Subscriber subscriber = new Subscriber();
        publisher.subscribe(subscriber);
        List<ModelChunk> chunks = subscriber.await();
        StringBuilder text = new StringBuilder();
        for (ModelChunk chunk : chunks) {
            if (chunk instanceof ModelChunk.TextDelta delta) {
                text.append(delta.text());
            }
        }
        return text.toString();
    }

    /**
     * 等一次流以错误结束并返回异常。
     *
     * @param publisher 片段流
     * @return 模型异常
     * @throws Exception 等待失败，或流正常结束
     */
    private static ModelException failureOf(Flow.Publisher<ModelChunk> publisher) throws Exception {
        Subscriber subscriber = new Subscriber();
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
     * 收齐片段的订阅者。
     */
    private static final class Subscriber implements Flow.Subscriber<ModelChunk> {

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
         * @throws Exception 等待失败，或流以错误结束
         */
        List<ModelChunk> await() throws Exception {
            return outcome.get(WAIT.toSeconds(), TimeUnit.SECONDS);
        }
    }

    /**
     * 提供一个内存执行存储，避免真实运行的装配依赖数据库。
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
