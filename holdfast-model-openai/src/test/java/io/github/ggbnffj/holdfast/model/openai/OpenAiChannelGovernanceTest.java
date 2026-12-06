package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.model.openai.internal.DelayScheduler;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * OpenAI 兼容适配器的渠道治理契约：限流退避、端点切换、熔断与并发等待。
 *
 * 测试接缝说明：
 * 延迟调度器由测试手动执行，退避与等待超时不依赖真实时延；熔断用的单调时钟由测试拨动。
 * 假模型服务按请求顺序回应，错误响应可以带 Retry-After 头；两个服务实例扮演渠道的两个端点。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class OpenAiChannelGovernanceTest {

    private static final String CHANNEL = "default";
    private static final String MODEL = "gpt-test";
    private static final String QUESTION = "你好";
    private static final String DONE = "data: [DONE]\n\n";
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration CANCEL_EXIT_DEADLINE = Duration.ofSeconds(5);
    private static final int ZERO_RETRIES = 0;
    private static final int CIRCUIT_OPEN_SECONDS = 10;
    private static final long CIRCUIT_OPEN_MILLIS = 10_000L;

    private final SimpleJsonCodec codec = new SimpleJsonCodec();
    private final AtomicLong now = new AtomicLong();
    private final ManualDelayScheduler scheduler = new ManualDelayScheduler();
    private final Recorder diagnostics = new Recorder();

    @Test
    void shouldRetryRateLimitsUsingTheProviderWait() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(429, Map.of("Retry-After", "1"), rateLimitBody()));
            server.enqueue(FakeModelServer.json(429, Map.of("Retry-After", "2"), rateLimitBody()));
            server.enqueue(successSse());
            OpenAiCompatibleModel model = adapter(List.of(server.baseUri()), ratePolicy(2));
            CollectingSubscriber subscriber = new CollectingSubscriber();

            model.stream(request()).subscribe(subscriber);

            ManualDelayScheduler.Task first = scheduler.awaitTask();
            assertThat(first.delayMillis()).isEqualTo(1000L);
            first.task().run();
            ManualDelayScheduler.Task second = scheduler.awaitTask();
            assertThat(second.delayMillis()).isEqualTo(2000L);
            second.task().run();

            assertThat(subscriber.await()).hasSize(2);
            assertThat(server.requests()).hasSize(3);
            RetryEvent firstRetry = diagnostics.awaitRetry();
            RetryEvent secondRetry = diagnostics.awaitRetry();
            assertThat(firstRetry.delayMillis()).isEqualTo(1000L);
            assertThat(secondRetry.delayMillis()).isEqualTo(2000L);
            assertThat(firstRetry.category()).isEqualTo(ModelErrorCategory.RATE_LIMITED);
            assertThat(secondRetry.category()).isEqualTo(ModelErrorCategory.RATE_LIMITED);
        }
    }

    @Test
    void shouldStopAfterRateLimitRetriesAreExhausted() throws Exception {
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(429, Map.of("Retry-After", "1"), rateLimitBody()));
            server.enqueue(FakeModelServer.json(429, Map.of("Retry-After", "1"), rateLimitBody()));
            server.enqueue(FakeModelServer.json(429, Map.of("Retry-After", "1"), rateLimitBody()));
            OpenAiCompatibleModel model = adapter(List.of(server.baseUri()), ratePolicy(2));
            CollectingSubscriber subscriber = new CollectingSubscriber();

            model.stream(request()).subscribe(subscriber);
            scheduler.awaitTask().task().run();
            scheduler.awaitTask().task().run();

            assertThat(failureOf(subscriber).category()).isEqualTo(ModelErrorCategory.RATE_LIMITED);
            assertThat(server.requests()).hasSize(3);
            assertThat(scheduler.hasPending()).isFalse();
        }
    }

    @Test
    void shouldSwitchEndpointAndOpenTheCircuit() throws Exception {
        try (FakeModelServer first = FakeModelServer.start();
                FakeModelServer second = FakeModelServer.start()) {
            first.enqueue(FakeModelServer.json(503, serverErrorBody()));
            second.enqueue(successSse());
            OpenAiCompatibleModel model = adapter(List.of(first.baseUri(), second.baseUri()),
                    circuitPolicy(1, 1));

            assertThat(collect(model.stream(request()))).hasSize(2);
            assertThat(first.requests()).hasSize(1);
            assertThat(second.requests()).hasSize(1);
            RetryEvent switchEvent = diagnostics.awaitRetry();
            assertThat(switchEvent.delayMillis()).isZero();
            assertThat(switchEvent.category()).isEqualTo(ModelErrorCategory.SERVICE_UNAVAILABLE);
            CircuitEvent circuit = diagnostics.awaitCircuit();
            assertThat(circuit.endpointIndex()).isZero();
            assertThat(circuit.openMillis()).isEqualTo(CIRCUIT_OPEN_MILLIS);

            second.enqueue(successSse());
            assertThat(collect(model.stream(request()))).hasSize(2);
            assertThat(first.requests()).as("熔断期间优先走其他端点").hasSize(1);
            assertThat(second.requests()).hasSize(2);

            now.addAndGet(Duration.ofSeconds(11).toNanos());
            first.enqueue(successSse());
            assertThat(collect(model.stream(request()))).hasSize(2);
            assertThat(first.requests()).as("熔断到期后恢复使用第一个端点").hasSize(2);
            assertThat(second.requests()).hasSize(2);
        }
    }

    @Test
    void shouldSwitchEndpointWhenTheConnectionFails() throws Exception {
        try (FakeModelServer second = FakeModelServer.start()) {
            int port;
            try (java.net.ServerSocket socket = new java.net.ServerSocket(0, 1,
                    java.net.InetAddress.getByName("127.0.0.1"))) {
                port = socket.getLocalPort();
            }
            URI closed = URI.create("http://127.0.0.1:" + port + "/v1");
            second.enqueue(successSse());
            OpenAiCompatibleModel model = adapter(List.of(closed, second.baseUri()), circuitPolicy(3, 2));

            assertThat(collect(model.stream(request()))).hasSize(2);
            assertThat(second.requests()).hasSize(1);
            RetryEvent event = diagnostics.awaitRetry();
            assertThat(event.category()).isEqualTo(ModelErrorCategory.CONNECTION_FAILED);
        }
    }

    @Test
    void shouldSwitchEndpointWhenTheGatewayTimesOut() throws Exception {
        try (FakeModelServer first = FakeModelServer.start();
                FakeModelServer second = FakeModelServer.start()) {
            first.enqueue(FakeModelServer.json(504, timeoutBody()));
            second.enqueue(successSse());
            OpenAiCompatibleModel model = adapter(List.of(first.baseUri(), second.baseUri()),
                    circuitPolicy(3, 2));

            assertThat(collect(model.stream(request()))).hasSize(2);
            assertThat(first.requests()).hasSize(1);
            assertThat(second.requests()).hasSize(1);
            RetryEvent switchEvent = diagnostics.awaitRetry();
            assertThat(switchEvent.category()).isEqualTo(ModelErrorCategory.TIMEOUT);
        }
    }

    @Test
    void shouldNotRetryNonRetryableFailures() throws Exception {
        assertNoSwitch(401, "{\"error\":{\"type\":\"authentication_error\"}}",
                ModelErrorCategory.AUTHENTICATION_FAILED);
        assertNoSwitch(400, "{\"error\":{\"type\":\"invalid_request_error\"}}",
                ModelErrorCategory.INVALID_REQUEST);
        assertNoSwitch(400, "{\"error\":{\"code\":\"context_length_exceeded\"}}",
                ModelErrorCategory.CONTEXT_OVERFLOW);
        assertNoSwitch(400, "{\"error\":{\"code\":\"content_filter\"}}",
                ModelErrorCategory.CONTENT_FILTERED);
    }

    @Test
    void shouldNotRetryAnUnparseableResponse() throws Exception {
        try (FakeModelServer first = FakeModelServer.start();
                FakeModelServer second = FakeModelServer.start()) {
            first.enqueue(FakeModelServer.sse(data("{不是 JSON}"), DONE));
            second.enqueue(successSse());
            OpenAiCompatibleModel model = adapter(List.of(first.baseUri(), second.baseUri()), ratePolicy(2));

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.UNPARSEABLE_RESPONSE);
            assertThat(first.requests()).hasSize(1);
            assertThat(second.requests()).isEmpty();
        }
    }

    @Test
    void shouldNotRetryAfterTheFirstDelta() throws Exception {
        try (FakeModelServer first = FakeModelServer.start();
                FakeModelServer second = FakeModelServer.start()) {
            byte[] partial = textFrame("半").getBytes(java.nio.charset.StandardCharsets.UTF_8);
            first.enqueue(FakeModelServer.ssePrefix(partial, partial.length));
            second.enqueue(successSse());
            OpenAiCompatibleModel model = adapter(List.of(first.baseUri(), second.baseUri()), ratePolicy(2));

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.CONNECTION_FAILED);
            assertThat(first.requests()).hasSize(1);
            assertThat(second.requests()).as("已经开始输出，不再换端点").isEmpty();
        }
    }

    @Test
    void shouldQueueAndTimeOutAtTheChannelLimit() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(exchange -> {
                try {
                    release.await(WAIT.plusSeconds(5).toSeconds(), TimeUnit.SECONDS);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
                successSse().write(exchange);
            });
            server.enqueue(successSse());
            OpenAiCompatibleModel model = adapter(List.of(server.baseUri()), limitPolicy(1, 1));
            CollectingSubscriber first = new CollectingSubscriber();
            try {
                model.stream(request()).subscribe(first);
                assertThat(diagnostics.awaitCall("started")).isEqualTo("started");

                CollectingSubscriber second = new CollectingSubscriber();
                model.stream(request()).subscribe(second);
                assertThat(diagnostics.awaitChannel("queued").kind()).isEqualTo("queued");

                scheduler.awaitTask().task().run();

                assertThat(failureOf(second).category()).isEqualTo(ModelErrorCategory.RATE_LIMITED);
                assertThat(diagnostics.awaitChannel("timedOut").kind()).isEqualTo("timedOut");

                release.countDown();
                assertThat(first.await()).hasSize(2);

                CollectingSubscriber third = new CollectingSubscriber();
                model.stream(request()).subscribe(third);
                assertThat(third.await()).hasSize(2);
                assertThat(server.requests()).hasSize(2);
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void shouldReportTheWaitWhenAPermitIsReleased() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch entered = new CountDownLatch(1);
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(exchange -> {
                entered.countDown();
                try {
                    release.await(WAIT.plusSeconds(5).toSeconds(), TimeUnit.SECONDS);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
                successSse().write(exchange);
            });
            server.enqueue(successSse());
            OpenAiCompatibleModel model = adapter(List.of(server.baseUri()), limitPolicy(1, 1));
            CollectingSubscriber first = new CollectingSubscriber();
            try {
                model.stream(request()).subscribe(first);
                assertThat(diagnostics.awaitCall("started")).isEqualTo("started");
                assertThat(entered.await(WAIT.toSeconds(), TimeUnit.SECONDS)).isTrue();

                CollectingSubscriber second = new CollectingSubscriber();
                model.stream(request()).subscribe(second);
                assertThat(diagnostics.awaitChannel("queued").kind()).isEqualTo("queued");

                release.countDown();
                assertThat(first.await()).hasSize(2);
                assertThat(second.await()).hasSize(2);
                assertThat(diagnostics.awaitChannel("waited").waitedMillis()).isGreaterThanOrEqualTo(0L);
                assertThat(server.requests()).hasSize(2);
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void shouldRejectImmediatelyWhenTheQueueIsFull() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch entered = new CountDownLatch(1);
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(exchange -> {
                entered.countDown();
                try {
                    release.await(WAIT.plusSeconds(5).toSeconds(), TimeUnit.SECONDS);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
                successSse().write(exchange);
            });
            OpenAiCompatibleModel model = adapter(List.of(server.baseUri()), limitPolicy(1, 0));
            CollectingSubscriber first = new CollectingSubscriber();
            try {
                model.stream(request()).subscribe(first);
                assertThat(diagnostics.awaitCall("started")).isEqualTo("started");
                assertThat(entered.await(WAIT.toSeconds(), TimeUnit.SECONDS)).isTrue();

                CollectingSubscriber second = new CollectingSubscriber();
                model.stream(request()).subscribe(second);

                assertThat(failureOf(second).category()).isEqualTo(ModelErrorCategory.RATE_LIMITED);
                ChannelEvent event = diagnostics.awaitChannel("timedOut");
                assertThat(event.waitedMillis()).isZero();
                assertThat(scheduler.hasPending()).as("队列满不安排等待任务").isFalse();
                assertThat(server.requests()).hasSize(1);
                release.countDown();
                assertThat(first.await()).hasSize(2);
            } finally {
                release.countDown();
            }
        }
    }

    /**
     * 断言一个不可重试的错误只命中第一个端点。
     *
     * @param status   状态
     * @param body     正文
     * @param category 期望类别
     * @throws Exception 等待失败
     */
    private void assertNoSwitch(int status, String body, ModelErrorCategory category) throws Exception {
        try (FakeModelServer first = FakeModelServer.start();
                FakeModelServer second = FakeModelServer.start()) {
            first.enqueue(FakeModelServer.json(status, body));
            second.enqueue(successSse());
            OpenAiCompatibleModel model = adapter(List.of(first.baseUri(), second.baseUri()), ratePolicy(2));

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(category);
            assertThat(first.requests()).hasSize(1);
            assertThat(second.requests()).isEmpty();
        }
    }

    /**
     * 造一个适配器：密钥为空，取消时限固定，调度与时钟由测试注入。
     *
     * @param endpoints 端点
     * @param policy    治理参数
     * @return 适配器
     */
    private OpenAiCompatibleModel adapter(List<URI> endpoints, OpenAiChannelPolicy policy) {
        OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, endpoints, MODEL, null);
        return new OpenAiCompatibleModel(config, codec, diagnostics, channel -> Optional.empty(), policy,
                CANCEL_EXIT_DEADLINE, scheduler, now::get);
    }

    /**
     * 带限流重试的治理参数。
     *
     * @param retries 限流重试次数
     * @return 治理参数
     */
    private static OpenAiChannelPolicy ratePolicy(int retries) {
        return new OpenAiChannelPolicy(OpenAiChannelPolicy.UNLIMITED, 0, Duration.ofSeconds(1), 2, 3,
                Duration.ofSeconds(CIRCUIT_OPEN_SECONDS), retries);
    }

    /**
     * 端点切换与熔断的治理参数。
     *
     * @param threshold 熔断失败阈值
     * @param switches  最多切换几次端点
     * @return 治理参数
     */
    private static OpenAiChannelPolicy circuitPolicy(int threshold, int switches) {
        return new OpenAiChannelPolicy(OpenAiChannelPolicy.UNLIMITED, 0, Duration.ofSeconds(1), switches,
                threshold, Duration.ofSeconds(CIRCUIT_OPEN_SECONDS), ZERO_RETRIES);
    }

    /**
     * 渠道并发等待的治理参数。
     *
     * @param concurrent 并发上限
     * @param queued     等待队列位置数
     * @return 治理参数
     */
    private static OpenAiChannelPolicy limitPolicy(int concurrent, int queued) {
        return new OpenAiChannelPolicy(concurrent, queued, Duration.ofMillis(500), 0, 3,
                Duration.ofSeconds(CIRCUIT_OPEN_SECONDS), 0);
    }

    /**
     * 一次不带会话标识与工具的模型输入。
     *
     * @return 模型输入
     */
    private static ModelRequest request() {
        return new ModelRequest("你是助理。", List.of(ModelMessage.user(QUESTION)), List.of(), null, List.of());
    }

    /**
     * 一次成功的流式回复。
     *
     * @return 回应脚本
     */
    private static FakeModelServer.Reply successSse() {
        return FakeModelServer.sse(textFrame("答"), finishFrame("stop"), usageFrame(1, 1), DONE);
    }

    /**
     * 限流的错误正文。
     *
     * @return JSON 正文
     */
    private static String rateLimitBody() {
        return "{\"error\":{\"type\":\"rate_limit_error\",\"message\":\"slow down\"}}";
    }

    /**
     * 服务端的错误正文。
     *
     * @return JSON 正文
     */
    private static String serverErrorBody() {
        return "{\"error\":{\"type\":\"server_error\",\"message\":\"down\"}}";
    }

    /**
     * 超时的错误正文。
     *
     * @return JSON 正文
     */
    private static String timeoutBody() {
        return "{\"error\":{\"type\":\"timeout\",\"message\":\"gateway timeout\"}}";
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
        return failureOf(subscriber);
    }

    /**
     * 等一个订阅者以错误结束并返回异常。
     *
     * @param subscriber 订阅者
     * @return 模型异常
     * @throws Exception 等待失败，或流正常结束
     */
    private static ModelException failureOf(CollectingSubscriber subscriber) throws Exception {
        try {
            subscriber.await();
        } catch (ExecutionException exception) {
            assertThat(exception.getCause()).isInstanceOf(ModelException.class);
            return (ModelException) exception.getCause();
        }
        throw new AssertionError("模型流正常结束了，但用例期待一次错误");
    }

    /**
     * 手动延迟调度器：记录延迟并在测试要求时执行任务。
     */
    private static final class ManualDelayScheduler implements DelayScheduler {

        /** 排好的任务。 */
        private final BlockingQueue<Task> tasks = new LinkedBlockingQueue<>();

        /**
         * 记下一个延迟任务。
         *
         * @param delayMillis 延迟毫秒数
         * @param task        任务
         */
        @Override
        public void schedule(long delayMillis, Runnable task) {
            tasks.add(new Task(delayMillis, task));
        }

        /**
         * 等下一个任务。
         *
         * @return 任务
         * @throws InterruptedException 等待被中断
         */
        Task awaitTask() throws InterruptedException {
            Task task = tasks.poll(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(task).as("等待一个延迟任务").isNotNull();
            return task;
        }

        /**
         * 是否还有没执行的任务。
         *
         * @return 还有任务时为 true
         */
        boolean hasPending() {
            return !tasks.isEmpty();
        }

        /**
         * 一个延迟任务。
         *
         * @param delayMillis 延迟毫秒数
         * @param task        任务
         */
        record Task(long delayMillis, Runnable task) {
        }
    }

    /**
     * 记录治理事件的诊断替身。
     */
    private static final class Recorder implements ModelDiagnostics {

        /** 调用事件。 */
        private final BlockingQueue<String> calls = new LinkedBlockingQueue<>();

        /** 重试事件。 */
        private final BlockingQueue<RetryEvent> retries = new LinkedBlockingQueue<>();

        /** 熔断事件。 */
        private final BlockingQueue<CircuitEvent> circuits = new LinkedBlockingQueue<>();

        /** 渠道等待事件。 */
        private final BlockingQueue<ChannelEvent> channels = new LinkedBlockingQueue<>();

        /**
         * 宽容事件与本用例无关。
         *
         * @param leniency 宽容种类
         */
        @Override
        public void lenient(ModelLeniency leniency) {
        }

        /**
         * 记下一次调用开始。
         *
         * @param channel     渠道名
         * @param activeCalls 在途调用数
         */
        @Override
        public void callStarted(String channel, int activeCalls) {
            calls.add("started");
        }

        /**
         * 记下一次调用退出。
         *
         * @param channel     渠道名
         * @param activeCalls 在途调用数
         */
        @Override
        public void callFinished(String channel, int activeCalls) {
            calls.add("finished");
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
            calls.add("leftBehind");
        }

        /**
         * 记下一次重试。
         *
         * @param channel     渠道名
         * @param attempt     重试序号
         * @param delayMillis 延迟毫秒数
         * @param category    错误类别
         */
        @Override
        public void retryScheduled(String channel, int attempt, long delayMillis, ModelErrorCategory category) {
            retries.add(new RetryEvent(attempt, delayMillis, category));
        }

        /**
         * 记下一次熔断。
         *
         * @param channel       渠道名
         * @param endpointIndex 端点下标
         * @param openMillis    熔断毫秒数
         */
        @Override
        public void circuitOpened(String channel, int endpointIndex, long openMillis) {
            circuits.add(new CircuitEvent(endpointIndex, openMillis));
        }

        /**
         * 记下一次进入等待队列。
         *
         * @param channel     渠道名
         * @param activeCalls 在途调用数
         * @param queuedCalls 排队数
         */
        @Override
        public void channelQueued(String channel, int activeCalls, int queuedCalls) {
            channels.add(new ChannelEvent("queued", activeCalls, queuedCalls, 0L));
        }

        /**
         * 记下一次等待超时。
         *
         * @param channel      渠道名
         * @param waitedMillis 已等待毫秒数
         */
        @Override
        public void channelWaitTimedOut(String channel, long waitedMillis) {
            channels.add(new ChannelEvent("timedOut", 0, 0, waitedMillis));
        }

        /**
         * 记下一次等待成功。
         *
         * @param channel      渠道名
         * @param waitedMillis 已等待毫秒数
         */
        @Override
        public void channelWaitCompleted(String channel, long waitedMillis) {
            channels.add(new ChannelEvent("waited", 0, 0, waitedMillis));
        }

        /**
         * 等下一个调用事件。
         *
         * @param expected 期望的事件
         * @return 事件
         * @throws InterruptedException 等待被中断
         */
        String awaitCall(String expected) throws InterruptedException {
            String event = calls.poll(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(event).as("等待调用事件 " + expected).isEqualTo(expected);
            return event;
        }

        /**
         * 等下一个重试事件。
         *
         * @return 事件
         * @throws InterruptedException 等待被中断
         */
        RetryEvent awaitRetry() throws InterruptedException {
            RetryEvent event = retries.poll(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(event).as("等待重试事件").isNotNull();
            return event;
        }

        /**
         * 等下一个熔断事件。
         *
         * @return 事件
         * @throws InterruptedException 等待被中断
         */
        CircuitEvent awaitCircuit() throws InterruptedException {
            CircuitEvent event = circuits.poll(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(event).as("等待熔断事件").isNotNull();
            return event;
        }

        /**
         * 等下一个渠道等待事件。
         *
         * @param expected 期望的种类
         * @return 事件
         * @throws InterruptedException 等待被中断
         */
        ChannelEvent awaitChannel(String expected) throws InterruptedException {
            ChannelEvent event = channels.poll(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(event).as("等待渠道事件 " + expected).isNotNull();
            assertThat(event.kind()).isEqualTo(expected);
            return event;
        }
    }

    /**
     * 一次重试事件。
     *
     * @param attempt     重试序号
     * @param delayMillis 延迟毫秒数
     * @param category    错误类别
     */
    private record RetryEvent(int attempt, long delayMillis, ModelErrorCategory category) {
    }

    /**
     * 一次熔断事件。
     *
     * @param endpointIndex 端点下标
     * @param openMillis    熔断毫秒数
     */
    private record CircuitEvent(int endpointIndex, long openMillis) {
    }

    /**
     * 一次渠道等待事件。
     *
     * @param kind         种类
     * @param activeCalls  在途调用数
     * @param queuedCalls  排队数
     * @param waitedMillis 已等待毫秒数
     */
    private record ChannelEvent(String kind, int activeCalls, int queuedCalls, long waitedMillis) {
    }

    /**
     * 收齐片段的订阅者。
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
         * @throws Exception 等待失败，或流以错误结束
         */
        List<ModelChunk> await() throws Exception {
            return outcome.get(WAIT.toSeconds(), TimeUnit.SECONDS);
        }
    }
}
