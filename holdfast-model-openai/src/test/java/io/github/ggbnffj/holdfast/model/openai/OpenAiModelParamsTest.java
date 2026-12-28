package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.model.openai.internal.OpenAiChatRequestFactory;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 模型生成参数的配置校验、请求体透传与旧构造兼容。
 *
 * 测试接缝说明：
 * 既直接检查渠道配置的校验结果与聊天补全请求的 JSON 正文，也用本机假模型服务经适配器发一次真实请求，
 * 从服务端收到的正文确认字段有无。未配置时正文必须与扩展前一致，配置后才出现 reasoning_effort、temperature 与 max_tokens。
 *
 * @author liushuo
 * @date 2026/12/26
 */
@Timeout(30)
class OpenAiModelParamsTest {

    /** 渠道名。 */
    private static final String CHANNEL = "deepseek";

    /** 渠道根地址。 */
    private static final URI BASE_URI = URI.create("https://api.deepseek.com");

    /** 模型名。 */
    private static final String MODEL = "deepseek-flash";

    /** 密钥。 */
    private static final String API_KEY = "secret-key";

    /** 系统提示词。 */
    private static final String SYSTEM_PROMPT = "你是阅读助手。";

    /** 用户问题。 */
    private static final String QUESTION = "你好";

    /** 事件流结束帧。 */
    private static final String DONE = "data: [DONE]\n\n";

    /** JSON 编解码器。 */
    private final SimpleJsonCodec codec = new SimpleJsonCodec();

    /**
     * 配置了生成参数时，请求体带上思考强度、温度与最大输出。
     */
    @Test
    void shouldSendConfiguredGenerationParameters() {
        OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                "high", 0.3, 1000);

        Map<String, Object> body = body(config);

        assertThat(body.get("reasoning_effort")).isEqualTo("high");
        assertThat(body.get("temperature")).isEqualTo(0.3);
        assertThat(body.get("max_tokens")).isEqualTo(1000L);
    }

    /**
     * 没有配置生成参数时，请求体不出现这三个字段，保持旧行为。
     */
    @Test
    void shouldOmitGenerationParametersWhenNotConfigured() {
        OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY);

        Map<String, Object> body = body(config);

        assertThat(body).doesNotContainKeys("reasoning_effort", "temperature", "max_tokens");
    }

    /**
     * 温度为零也要发送，不能把零当成未配置。
     */
    @Test
    void shouldSendZeroTemperature() {
        OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                null, 0.0, null);

        Map<String, Object> body = body(config);

        assertThat(body.get("temperature")).isEqualTo(0.0);
        assertThat(body).doesNotContainKeys("reasoning_effort", "max_tokens");
    }

    /**
     * 思考强度接受官方枚举的四个值。
     */
    @Test
    void shouldAcceptSupportedReasoningEfforts() {
        for (String effort : List.of("none", "low", "high", "max")) {
            OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                    effort, null, null);

            assertThat(config.reasoningEffort()).isEqualTo(effort);
        }
    }

    /**
     * 思考强度大小写与首尾空白被归一，空白视为未配置。
     */
    @Test
    void shouldNormalizeReasoningEffort() {
        OpenAiModelConfig upper = new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                " HIGH ", null, null);
        OpenAiModelConfig blank = new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                "   ", null, null);

        assertThat(upper.reasoningEffort()).isEqualTo("high");
        assertThat(blank.reasoningEffort()).isNull();
        assertThat(body(blank)).doesNotContainKey("reasoning_effort");
    }

    /**
     * 温度与最大输出的边界值被接受。
     */
    @Test
    void shouldAcceptBoundaryTemperatureAndPositiveMaxOutputTokens() {
        OpenAiModelConfig low = new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                "none", 0.0, 1);
        OpenAiModelConfig high = new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                "max", 2.0, 4096);

        assertThat(low.temperature()).isZero();
        assertThat(low.maxOutputTokens()).isEqualTo(1);
        assertThat(high.temperature()).isEqualTo(2.0);
        assertThat(high.maxOutputTokens()).isEqualTo(4096);
    }

    /**
     * 不认识的思考强度在构造时给出可读错误，并列出允许值。
     */
    @Test
    void shouldRejectUnknownReasoningEffort() {
        assertThatThrownBy(() -> new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                "ultra", null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("reasoning_effort")
                .hasMessageContaining("none/low/high/max");
    }

    /**
     * 温度超出零到二的区间时在构造时拒绝。
     */
    @Test
    void shouldRejectTemperatureOutsideRange() {
        assertThatThrownBy(() -> new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                null, -0.1, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("temperature");
        assertThatThrownBy(() -> new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                null, 2.1, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("temperature");
    }

    /**
     * 非有限温度在构造时拒绝，不能发给模型。
     */
    @Test
    void shouldRejectNonFiniteTemperature() {
        for (double temperature : new double[] {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
            assertThatThrownBy(() -> new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                    null, temperature, null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("temperature");
        }
    }

    /**
     * 最大输出不是正整数时在构造时拒绝。
     */
    @Test
    void shouldRejectNonPositiveMaxOutputTokens() {
        assertThatThrownBy(() -> new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                null, null, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max_tokens");
        assertThatThrownBy(() -> new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                null, null, -1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max_tokens");
    }

    /**
     * 旧构造驱动假模型时请求体不出现生成参数字段，与扩展前行为等价。
     *
     * @throws Exception 等待模型流失败
     */
    @Test
    void shouldOmitGenerationParametersWhenOldConstructorDrivesFakeModel() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(finalSse("完成")));
            OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, List.of(server.baseUri()), MODEL, API_KEY);
            OpenAiCompatibleModel model = new OpenAiCompatibleModel(config, codec);

            List<ModelChunk> chunks = collect(model.stream(request()));

            assertThat(chunks).hasSize(2);
            assertThat(server.requests()).hasSize(1);
            Map<String, Object> body = codec.decode(server.requests().get(0).body(), Map.class);
            assertThat(body).doesNotContainKeys("reasoning_effort", "temperature", "max_tokens");
        }
    }

    /**
     * 显式零温度、归一后的思考强度与最大输出经适配器进入真实请求体。
     *
     * @throws Exception 等待模型流失败
     */
    @Test
    void shouldSendZeroTemperatureAndNormalizedEffortThroughTheAdapter() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(finalSse("完成")));
            OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, List.of(server.baseUri()), MODEL, API_KEY,
                    " HIGH ", 0.0, 1234);
            OpenAiCompatibleModel model = new OpenAiCompatibleModel(config, codec);

            List<ModelChunk> chunks = collect(model.stream(request()));

            assertThat(chunks).hasSize(2);
            assertThat(server.requests()).hasSize(1);
            Map<String, Object> body = codec.decode(server.requests().get(0).body(), Map.class);
            assertThat(body.get("reasoning_effort")).isEqualTo("high");
            assertThat(body.get("temperature")).isEqualTo(0.0);
            assertThat(body.get("max_tokens")).isEqualTo(1234L);
        }
    }

    /**
     * 非法配置在构造时失败，假模型收不到任何请求。
     *
     * @throws Exception 启动假模型失败
     */
    @Test
    void shouldRejectInvalidGenerationParametersBeforeAnyRequest() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            assertThatThrownBy(() -> new OpenAiModelConfig(CHANNEL, List.of(server.baseUri()), MODEL, API_KEY,
                    "ultra", null, null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("reasoning_effort");
            assertThatThrownBy(() -> new OpenAiModelConfig(CHANNEL, List.of(server.baseUri()), MODEL, API_KEY,
                    null, Double.NaN, null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("temperature");
            assertThatThrownBy(() -> new OpenAiModelConfig(CHANNEL, List.of(server.baseUri()), MODEL, API_KEY,
                    null, null, 0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("max_tokens");
            assertThat(server.requests()).isEmpty();
        }
    }

    /**
     * 文本形式不输出密钥，只说明是否设置。
     */
    @Test
    void shouldNotPrintApiKeyInTextForm() {
        OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, List.of(BASE_URI), MODEL, API_KEY,
                "high", 0.3, 1000);

        assertThat(config.toString()).doesNotContain(API_KEY).contains("已设置");
    }

    /**
     * 把配置编码成请求正文并解码成通用对象。
     *
     * @param config 渠道配置
     * @return 请求正文的对象形式
     */
    private Map<String, Object> body(OpenAiModelConfig config) {
        String encoded = OpenAiChatRequestFactory.encodeBody(config, codec, request());
        return codec.decode(encoded, Map.class);
    }

    /**
     * 一次最小模型输入。
     *
     * @return 模型输入
     */
    private static ModelRequest request() {
        return new ModelRequest(SYSTEM_PROMPT, List.of(ModelMessage.user(QUESTION)));
    }

    /**
     * 假模型服务的一段最终回答事件流。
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
     * 收齐一次模型流的全部片段。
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
            return outcome.get(10, TimeUnit.SECONDS);
        }
    }
}
