package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.port.CredentialProvider;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * OpenAI 兼容适配器的治理契约：凭据轮换、指纹、在途计数与取消之后的遗留判定。
 *
 * 测试接缝说明：
 * 假模型服务可以正常回事件流，也可以收下请求后不发响应头，用来模拟底层调用不退出。
 * 诊断替身按到达顺序记录密钥指纹与调用事件，测试据此断言只出现指纹、遗留仍计入在途数。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class OpenAiCompatibleModelGovernanceTest {

    private static final String CHANNEL = "team-a";
    private static final String MODEL = "gpt-test";
    private static final String SYSTEM_PROMPT = "你是助理。";
    private static final String QUESTION = "你好";
    private static final String SECRET_ONE = "secret-one";
    private static final String SECRET_TWO = "secret-two";
    private static final String DONE = "data: [DONE]\n\n";
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration CANCEL_EXIT_DEADLINE = Duration.ofMillis(100);
    private static final int FINGERPRINT_LENGTH = 4;

    private final SimpleJsonCodec codec = new SimpleJsonCodec();

    /**
     * 每次发起请求都重新解析凭据：轮换生效，诊断只收到指纹。
     *
     * @throws Exception 等待流结束失败
     */
    @Test
    void shouldRotateCredentialAndReportOnlyFingerprint() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CredentialProvider credentials = channel -> Optional.of(
                calls.getAndIncrement() == 0 ? SECRET_ONE : SECRET_TWO);
        Recorder diagnostics = new Recorder();
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(textFrame("一"), finishFrame("stop"), usageFrame(1, 1), DONE));
            server.enqueue(FakeModelServer.sse(textFrame("二"), finishFrame("stop"), usageFrame(1, 1), DONE));
            OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, server.baseUri(), MODEL, SECRET_ONE);
            OpenAiCompatibleModel model = new OpenAiCompatibleModel(config, codec, diagnostics, credentials,
                    CANCEL_EXIT_DEADLINE);

            assertThat(collect(model.stream(request()))).hasSize(2);
            assertThat(collect(model.stream(request()))).hasSize(2);

            assertThat(server.requests()).hasSize(2);
            assertThat(server.requests().get(0).headers().get("authorization")).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(server.requests().get(1).headers().get("authorization")).isEqualTo("Bearer " + SECRET_TWO);
            CredentialEvent first = diagnostics.awaitCredential();
            CredentialEvent second = diagnostics.awaitCredential();
            assertThat(first.channel()).isEqualTo(CHANNEL);
            assertThat(second.channel()).isEqualTo(CHANNEL);
            assertThat(first.fingerprint()).hasSize(FINGERPRINT_LENGTH);
            assertThat(second.fingerprint()).hasSize(FINGERPRINT_LENGTH);
            assertThat(first.fingerprint()).isNotEqualTo(second.fingerprint());
            assertThat(first.toString()).doesNotContain(SECRET_ONE, SECRET_TWO);
            assertThat(second.toString()).doesNotContain(SECRET_ONE, SECRET_TWO);
            assertThat(config.toString()).doesNotContain(SECRET_ONE, SECRET_TWO);
        }
    }

    /**
     * 取消之后底层调用没有在时限内退出：报一条遗留事件，在途数保持；底层退出后归零。
     *
     * @throws Exception 等待事件失败
     */
    @Test
    void shouldReportALeftBehindCallAndKeepItActive() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        Recorder diagnostics = new Recorder();
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(exchange -> {
                try {
                    release.await(WAIT.plusSeconds(5).toSeconds(), TimeUnit.SECONDS);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
                exchange.sendResponseHeaders(503, -1);
                exchange.close();
            });
            OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, server.baseUri(), MODEL, null);
            OpenAiCompatibleModel model = new OpenAiCompatibleModel(config, codec, diagnostics,
                    channel -> Optional.empty(), CANCEL_EXIT_DEADLINE);
            CollectingSubscriber subscriber = new CollectingSubscriber();
            try {
                model.stream(request()).subscribe(subscriber);

                CallEvent started = diagnostics.nextCall();
                assertThat(started.kind()).isEqualTo(CallEvent.STARTED);
                assertThat(started.activeCalls()).isEqualTo(1);
                subscriber.cancel();

                CallEvent leftBehind = diagnostics.nextCall();
                assertThat(leftBehind.kind()).isEqualTo(CallEvent.LEFT_BEHIND);
                assertThat(leftBehind.activeCalls()).isEqualTo(1);

                release.countDown();

                CallEvent finished = diagnostics.nextCall();
                assertThat(finished.kind()).isEqualTo(CallEvent.FINISHED);
                assertThat(finished.activeCalls()).isZero();
            } finally {
                release.countDown();
            }
        }
    }

    /**
     * 供应商的错误正文里带着密钥，异常说明也不得原样带出密钥。
     *
     * @throws Exception 等待失败结果失败
     */
    @Test
    void shouldNotLeakTheKeyIntoAnErrorMessage() throws Exception {
        Recorder diagnostics = new Recorder();
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401,
                    "{\"error\":{\"type\":\"authentication_error\",\"message\":\"bad key " + SECRET_ONE + "\"}}"));
            OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, server.baseUri(), MODEL, null);
            OpenAiCompatibleModel model = new OpenAiCompatibleModel(config, codec, diagnostics,
                    channel -> Optional.of(SECRET_ONE), CANCEL_EXIT_DEADLINE);

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(failure.getMessage()).doesNotContain(SECRET_ONE);
        }
    }

    /**
     * 一次不带会话标识、不带工具的模型输入。
     *
     * @return 模型输入
     */
    private static ModelRequest request() {
        return new ModelRequest(SYSTEM_PROMPT, List.of(ModelMessage.user(QUESTION)), List.of(), null, List.of());
    }

    /**
     * 一条文本增量事件。
     *
     * @param text 文本
     * @return 事件流片段
     */
    private static String textFrame(String text) {
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + text
                + "\"},\"finish_reason\":null}]}");
    }

    /**
     * 一条结束原因事件。
     *
     * @param reason 结束原因
     * @return 事件流片段
     */
    private static String finishFrame(String reason) {
        return data("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"" + reason + "\"}]}");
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
     * 记录密钥指纹与调用事件的诊断替身。
     */
    private static final class Recorder implements ModelDiagnostics {

        /** 密钥指纹事件。 */
        private final BlockingQueue<CredentialEvent> credentials = new LinkedBlockingQueue<>();

        /** 调用事件。 */
        private final BlockingQueue<CallEvent> calls = new LinkedBlockingQueue<>();

        /**
         * 宽容事件对本用例无关。
         *
         * @param leniency 宽容种类
         */
        @Override
        public void lenient(ModelLeniency leniency) {
        }

        /**
         * 记下一次密钥指纹。
         *
         * @param channel     渠道名
         * @param fingerprint 指纹后几位
         */
        @Override
        public void credentialResolved(String channel, String fingerprint) {
            credentials.add(new CredentialEvent(channel, fingerprint));
        }

        /**
         * 记下一次调用开始。
         *
         * @param channel     渠道名
         * @param activeCalls 在途调用数
         */
        @Override
        public void callStarted(String channel, int activeCalls) {
            calls.add(new CallEvent(CallEvent.STARTED, channel, activeCalls, 0L));
        }

        /**
         * 记下一次调用退出。
         *
         * @param channel     渠道名
         * @param activeCalls 在途调用数
         */
        @Override
        public void callFinished(String channel, int activeCalls) {
            calls.add(new CallEvent(CallEvent.FINISHED, channel, activeCalls, 0L));
        }

        /**
         * 记下一次遗留。
         *
         * @param channel       渠道名
         * @param elapsedMillis 已等待毫秒数
         * @param activeCalls   在途调用数
         */
        @Override
        public void callLeftBehind(String channel, long elapsedMillis, int activeCalls) {
            calls.add(new CallEvent(CallEvent.LEFT_BEHIND, channel, activeCalls, elapsedMillis));
        }

        /**
         * 等下一个密钥指纹事件。
         *
         * @return 指纹事件
         * @throws InterruptedException 等待被中断
         */
        CredentialEvent awaitCredential() throws InterruptedException {
            CredentialEvent event = credentials.poll(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(event).as("等待密钥指纹事件").isNotNull();
            return event;
        }

        /**
         * 等下一个调用事件。
         *
         * @return 调用事件
         * @throws InterruptedException 等待被中断
         */
        CallEvent nextCall() throws InterruptedException {
            CallEvent event = calls.poll(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(event).as("等待调用事件").isNotNull();
            return event;
        }
    }

    /**
     * 一次密钥指纹事件。
     *
     * @param channel     渠道名
     * @param fingerprint 指纹后几位
     */
    private record CredentialEvent(String channel, String fingerprint) {
    }

    /**
     * 一次调用事件。
     *
     * @param kind         事件种类
     * @param channel      渠道名
     * @param activeCalls  在途调用数
     * @param elapsedMillis 已等待毫秒数
     */
    private record CallEvent(String kind, String channel, int activeCalls, long elapsedMillis) {

        /** 调用开始。 */
        private static final String STARTED = "started";

        /** 调用退出。 */
        private static final String FINISHED = "finished";

        /** 遗留。 */
        private static final String LEFT_BEHIND = "leftBehind";
    }

    /**
     * 收齐片段的订阅者，也可以主动取消。
     */
    private static final class CollectingSubscriber implements Flow.Subscriber<ModelChunk> {

        /** 收到的片段。 */
        private final List<ModelChunk> chunks = new CopyOnWriteArrayList<>();

        /** 收齐或失败时完成。 */
        private final CompletableFuture<List<ModelChunk>> outcome = new CompletableFuture<>();

        /** 订阅凭证。 */
        private Flow.Subscription subscription;

        /**
         * 申请全部片段。
         *
         * @param subscription 订阅凭证
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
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
         * 取消订阅。
         */
        void cancel() {
            subscription.cancel();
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
}
