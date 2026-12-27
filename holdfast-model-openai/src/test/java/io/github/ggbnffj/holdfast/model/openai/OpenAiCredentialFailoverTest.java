package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.internal.orchestration.BlockingModelCall;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallLimits;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelStreamObserver;
import io.github.ggbnffj.holdfast.internal.orchestration.TurnResult;
import io.github.ggbnffj.holdfast.model.openai.internal.DelayScheduler;
import io.github.ggbnffj.holdfast.model.openai.internal.KeyFingerprint;
import io.github.ggbnffj.holdfast.port.CredentialProvider;
import io.github.ggbnffj.holdfast.port.KeyPoolCredentialProvider;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 同渠道多凭据故障切换的契约：健康选择、冷却恢复、切换边界、共享预算、取消与密钥安全。
 *
 * 测试接缝说明：
 * 假模型服务按脚本返回鉴权失败、限流、服务不可用、中途断流与首个增量之后的错误事件，并记录每次请求的
 * 鉴权头与正文；凭据池用可控时钟驱动冷却恢复；延迟调度器由测试手动执行，便于在退避期间取消；
 * 调用开始事件由诊断替身同步记录，用来确定地断言有没有派发新尝试。默认关闭与单凭据路径与既有路径逐字节一致。
 *
 * @author liushuo
 * @date 2026/12/26
 */
@Timeout(30)
class OpenAiCredentialFailoverTest {

    /** 渠道名。 */
    private static final String CHANNEL = "default";

    /** 模型名。 */
    private static final String MODEL = "gpt-test";

    /** 用户问题。 */
    private static final String QUESTION = "你好";

    /** 事件流结束标记。 */
    private static final String DONE = "data: [DONE]\n\n";

    /** 第一个合成密钥。 */
    private static final String SECRET_ONE = "sk-failover-one";

    /** 第二个合成密钥。 */
    private static final String SECRET_TWO = "sk-failover-two";

    /** 第三个合成密钥。 */
    private static final String SECRET_THREE = "sk-failover-three";

    /** 带密钥的鉴权失败正文，用来验证密钥不进入异常与诊断。 */
    private static final String AUTH_BODY = "{\"error\":{\"type\":\"authentication_error\",\"message\":\"bad key "
            + SECRET_ONE + "\"}}";

    /** 限流错误正文。 */
    private static final String RATE_BODY = "{\"error\":{\"type\":\"rate_limit_error\",\"message\":\"slow down\"}}";

    /** 服务不可用错误正文。 */
    private static final String SERVER_BODY = "{\"error\":{\"type\":\"server_error\",\"message\":\"down\"}}";

    /** 等待上限。 */
    private static final Duration WAIT = Duration.ofSeconds(5);

    /** 取消之后等待底层退出的时限。 */
    private static final Duration CANCEL_EXIT_DEADLINE = Duration.ofSeconds(5);

    /** 冷却时长。 */
    private static final Duration COOLDOWN = Duration.ofMinutes(1);

    /** JSON 编解码端口。 */
    private final SimpleJsonCodec codec = new SimpleJsonCodec();

    /** 凭据池使用的可控墙钟。 */
    private final AtomicReference<Instant> instant = new AtomicReference<>(Instant.parse("2026-12-26T00:00:00Z"));

    /** 端点熔断使用的单调时钟。 */
    private final AtomicLong nanoTime = new AtomicLong();

    /** 手动延迟调度器。 */
    private final ManualDelayScheduler scheduler = new ManualDelayScheduler();

    /** 诊断记录器。 */
    private final Recorder diagnostics = new Recorder();

    /**
     * 未开启故障切换时，多凭据渠道仍只用当前解析到的密钥，不额外派发。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldNotSwitchWhenFailoverIsOff() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(false, 2, 2));

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(server.requests()).hasSize(1);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(diagnostics.credentialEvents()).hasSize(1);
            assertThat(diagnostics.retryEvents()).isEmpty();
        }
    }

    /**
     * 开启故障切换但渠道只有一个凭据时，行为与现状完全一致。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldNotSwitchWithASingleCredential() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 2, 2));

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(server.requests()).hasSize(1);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(diagnostics.credentialEvents()).hasSize(1);
            assertThat(diagnostics.retryEvents()).isEmpty();
        }
    }

    /**
     * 鉴权失败在首个增量前切换到下一个健康凭据，输出只有一次，不拼接。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldSwitchToTheNextHealthyCredentialOnAuthenticationFailure() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(successSse("答"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 2, 2));

            CollectingSubscriber subscriber = new CollectingSubscriber();
            model.stream(request()).subscribe(subscriber);

            assertThat(subscriber.awaitText()).isEqualTo("答");
            assertThat(server.requests()).hasSize(2);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(authorization(server, 1)).isEqualTo("Bearer " + SECRET_TWO);
            assertThat(diagnostics.credentialEvents()).containsExactly(
                    new CredentialEvent(CHANNEL, KeyFingerprint.of(SECRET_ONE)),
                    new CredentialEvent(CHANNEL, KeyFingerprint.of(SECRET_TWO)));
            assertThat(diagnostics.awaitRetry().category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(diagnostics.awaitRetry().delayMillis()).isZero();
        }
    }

    /**
     * 宿主自定义凭据提供者可经默认方法声明多凭据并参与切换；失败与成功都经端口报告给提供者。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldFailoverWithAHostProvidedMultipleCredentialProvider() throws Exception {
        RecordingCredentials credentials = new RecordingCredentials(SECRET_ONE, SECRET_TWO);
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(successSse("答"));
            OpenAiCompatibleModel model = adapter(server, credentials, policy(true, 2, 2));

            assertThat(textOf(collect(model.stream(request())))).isEqualTo("答");
            assertThat(server.requests()).hasSize(2);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(authorization(server, 1)).isEqualTo("Bearer " + SECRET_TWO);
            assertThat(credentials.failures).as("失败的凭据经端口报告").containsExactly(SECRET_ONE);
            assertThat(credentials.successes).as("成功的凭据经端口报告").containsExactly(SECRET_TWO);
            assertThat(credentials.resolutions.get()).as("每个凭据只解析一次").isEqualTo(2);
        }
    }

    /**
     * 失败密钥进入冷却，冷却期内优先使用健康密钥，到期后恢复轮换。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldSkipUnhealthyCredentialDuringCooldownAndRecoverAfterIt() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(successSse("二"));
            server.enqueue(successSse("三"));
            server.enqueue(successSse("四"));
            server.enqueue(successSse("五"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 2, 2));

            assertThat(textOf(collect(model.stream(request())))).isEqualTo("二");
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(authorization(server, 1)).isEqualTo("Bearer " + SECRET_TWO);

            assertThat(textOf(collect(model.stream(request())))).isEqualTo("三");
            assertThat(authorization(server, 2)).as("冷却期内跳过失败密钥").isEqualTo("Bearer " + SECRET_TWO);

            instant.set(instant.get().plus(COOLDOWN).plusSeconds(1));

            assertThat(textOf(collect(model.stream(request())))).isEqualTo("四");
            assertThat(textOf(collect(model.stream(request())))).isEqualTo("五");
            List<String> headers = new ArrayList<>();
            for (int index = 2; index < server.requests().size(); index++) {
                headers.add(authorization(server, index));
            }
            assertThat(headers).as("冷却到期后失败密钥恢复可选").contains("Bearer " + SECRET_ONE);
        }
    }

    /**
     * 全部凭据都失败后不再额外派发，按原错误类别失败。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldStopWhenEveryCredentialHasFailed() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 2, 2));

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(server.requests()).hasSize(2);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(authorization(server, 1)).isEqualTo("Bearer " + SECRET_TWO);
            assertThat(scheduler.hasPending()).isFalse();
        }
    }

    /**
     * 凭据切换与端点切换共享同一重试预算：端点切换用掉预算后不再切换凭据。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldShareRetryBudgetBetweenEndpointSwitchAndCredentialSwitch() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer first = FakeModelServer.start();
                FakeModelServer second = FakeModelServer.start()) {
            first.enqueue(FakeModelServer.json(503, SERVER_BODY));
            second.enqueue(FakeModelServer.json(401, AUTH_BODY));
            second.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(List.of(first.baseUri(), second.baseUri()), pool,
                    policy(true, 1, 0));

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(first.requests()).hasSize(1);
            assertThat(second.requests()).hasSize(1);
            assertThat(authorization(first, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(authorization(second, 0)).as("共享预算用尽，不切换凭据")
                    .isEqualTo("Bearer " + SECRET_ONE);
        }
    }

    /**
     * 凭据切换用掉共享预算后，后续端点故障不再切换端点。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldShareRetryBudgetBetweenCredentialSwitchAndEndpointSwitch() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer first = FakeModelServer.start();
                FakeModelServer second = FakeModelServer.start()) {
            first.enqueue(FakeModelServer.json(401, AUTH_BODY));
            first.enqueue(FakeModelServer.json(503, SERVER_BODY));
            second.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(List.of(first.baseUri(), second.baseUri()), pool,
                    policy(true, 1, 0));

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.SERVICE_UNAVAILABLE);
            assertThat(first.requests()).hasSize(2);
            assertThat(authorization(first, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(authorization(first, 1)).isEqualTo("Bearer " + SECRET_TWO);
            assertThat(second.requests()).as("共享预算用尽，不再换端点").isEmpty();
        }
    }

    /**
     * 凭据切换总数受共享重试预算限制。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldBoundCredentialSwitchesByTheSharedRetryBudget() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO, SECRET_THREE));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 1, 0));

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(server.requests()).hasSize(2);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(authorization(server, 1)).isEqualTo("Bearer " + SECRET_TWO);
        }
    }

    /**
     * 限流后按供应商等待时间退避并切换凭据。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldSwitchCredentialAfterRateLimitBackoff() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(429, Map.of("Retry-After", "1"), RATE_BODY));
            server.enqueue(successSse("答"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 0, 1));

            CollectingSubscriber subscriber = new CollectingSubscriber();
            model.stream(request()).subscribe(subscriber);

            ManualDelayScheduler.Task task = scheduler.awaitTask();
            assertThat(task.delayMillis()).isEqualTo(1000L);
            task.task().run();

            assertThat(subscriber.awaitText()).isEqualTo("答");
            assertThat(server.requests()).hasSize(2);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(authorization(server, 1)).isEqualTo("Bearer " + SECRET_TWO);
            RetryEvent retry = diagnostics.awaitRetry();
            assertThat(retry.category()).isEqualTo(ModelErrorCategory.RATE_LIMITED);
            assertThat(retry.delayMillis()).isEqualTo(1000L);
        }
    }

    /**
     * 不可重试类别不切换凭据，只命中第一个密钥。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldNotSwitchCredentialOnNonRetryableCategories() throws Exception {
        assertNoCredentialSwitch(400, "{\"error\":{\"type\":\"invalid_request_error\"}}",
                ModelErrorCategory.INVALID_REQUEST);
        assertNoCredentialSwitch(400, "{\"error\":{\"code\":\"context_length_exceeded\"}}",
                ModelErrorCategory.CONTEXT_OVERFLOW);
        assertNoCredentialSwitch(400, "{\"error\":{\"code\":\"content_filter\"}}",
                ModelErrorCategory.CONTENT_FILTERED);
    }

    /**
     * 响应无法解析时也不切换凭据。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldNotSwitchCredentialOnAnUnparseableResponse() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.sse(data("{不是 JSON}"), DONE));
            server.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 2, 2));

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.UNPARSEABLE_RESPONSE);
            assertThat(server.requests()).hasSize(1);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
        }
    }

    /**
     * 服务不可用按原矩阵换端点，但不切换凭据。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldSwitchEndpointWithoutChangingCredential() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer first = FakeModelServer.start();
                FakeModelServer second = FakeModelServer.start()) {
            first.enqueue(FakeModelServer.json(503, SERVER_BODY));
            second.enqueue(successSse("答"));
            OpenAiCompatibleModel model = adapter(List.of(first.baseUri(), second.baseUri()), pool,
                    policy(true, 1, 0));

            assertThat(textOf(collect(model.stream(request())))).isEqualTo("答");
            assertThat(first.requests()).hasSize(1);
            assertThat(second.requests()).hasSize(1);
            assertThat(authorization(first, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(authorization(second, 0)).as("端点故障不切换凭据").isEqualTo("Bearer " + SECRET_ONE);
            RetryEvent retry = diagnostics.awaitRetry();
            assertThat(retry.category()).isEqualTo(ModelErrorCategory.SERVICE_UNAVAILABLE);
            assertThat(retry.delayMillis()).isZero();
        }
    }

    /**
     * 切换凭据之后再遇到端点故障：换端点时沿用切换后的凭据，不回到初始凭据，也不再解析新凭据。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldKeepTheSwitchedCredentialWhenTheEndpointChangesAfterwards() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer first = FakeModelServer.start();
                FakeModelServer second = FakeModelServer.start()) {
            first.enqueue(FakeModelServer.json(401, AUTH_BODY));
            first.enqueue(FakeModelServer.json(503, SERVER_BODY));
            second.enqueue(successSse("答"));
            OpenAiCompatibleModel model = adapter(List.of(first.baseUri(), second.baseUri()), pool,
                    policy(true, 2, 0));

            assertThat(textOf(collect(model.stream(request())))).isEqualTo("答");
            assertThat(first.requests()).hasSize(2);
            assertThat(authorization(first, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(authorization(first, 1)).isEqualTo("Bearer " + SECRET_TWO);
            assertThat(second.requests()).hasSize(1);
            assertThat(authorization(second, 0)).as("换端点沿用切换后的凭据")
                    .isEqualTo("Bearer " + SECRET_TWO);
            assertThat(diagnostics.credentialEvents()).hasSize(2);
            assertThat(diagnostics.retryEvents()).extracting(RetryEvent::category).containsExactly(
                    ModelErrorCategory.AUTHENTICATION_FAILED, ModelErrorCategory.SERVICE_UNAVAILABLE);
            assertThat(first.requests().get(1).body()).isEqualTo(first.requests().get(0).body());
            assertThat(second.requests().get(0).body()).as("换端点与换凭据都不改正文")
                    .isEqualTo(first.requests().get(0).body());
        }
    }

    /**
     * 限流切换同样受共享重试预算约束：预算用尽后不再解析下一把凭据，按限流失败。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldBoundRateLimitCredentialSwitchesByTheSharedRetryBudget() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO, SECRET_THREE));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(429, Map.of("Retry-After", "1"), RATE_BODY));
            server.enqueue(FakeModelServer.json(429, Map.of("Retry-After", "1"), RATE_BODY));
            server.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 0, 1));

            CollectingSubscriber subscriber = new CollectingSubscriber();
            model.stream(request()).subscribe(subscriber);
            scheduler.awaitTask().task().run();

            ModelException failure = failureOf(subscriber);
            assertThat(failure.category()).isEqualTo(ModelErrorCategory.RATE_LIMITED);
            assertThat(diagnostics.callStartedCount()).isEqualTo(2);
            assertThat(server.requests()).hasSize(2);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(authorization(server, 1)).isEqualTo("Bearer " + SECRET_TWO);
            assertThat(diagnostics.credentialEvents()).as("预算用尽后不再解析第三把凭据").hasSize(2);
            assertThat(scheduler.hasPending()).isFalse();
        }
    }

    /**
     * 提供者声称有多个凭据却总是返回同一把：已尝试过的凭据不再尝试，不会无限重试。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldStopWhenTheProviderKeepsReturningTheSameCredential() throws Exception {
        RecordingCredentials credentials = new RecordingCredentials(SECRET_ONE, SECRET_ONE);
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(server, credentials, policy(true, 2, 2));

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(diagnostics.callStartedCount()).isEqualTo(1);
            assertThat(server.requests()).hasSize(1);
            assertThat(diagnostics.retryEvents()).isEmpty();
            assertThat(scheduler.hasPending()).isFalse();
        }
    }

    /**
     * 首个增量之后不重试、不切换凭据，也不把两次响应拼接成一次。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldNotRetryOrSwitchAfterTheFirstDelta() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer server = FakeModelServer.start()) {
            byte[] partial = textFrame("半").getBytes(StandardCharsets.UTF_8);
            server.enqueue(FakeModelServer.ssePrefix(partial, partial.length));
            server.enqueue(successSse("拼接"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 2, 2));

            CollectingSubscriber subscriber = new CollectingSubscriber();
            model.stream(request()).subscribe(subscriber);

            ModelException failure = failureOf(subscriber);
            assertThat(failure.category()).isEqualTo(ModelErrorCategory.CONNECTION_FAILED);
            assertThat(server.requests()).hasSize(1);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(subscriber.text()).isEqualTo("半");
            assertThat(subscriber.text()).doesNotContain("拼接");
            assertThat(diagnostics.credentialEvents()).hasSize(1);
            assertThat(diagnostics.retryEvents()).isEmpty();
            assertThat(diagnostics.callStartedCount()).isEqualTo(1);
        }
    }

    /**
     * 首个增量之后才到达的鉴权错误事件同样不切换凭据：用户已经看到输出，不把两次响应拼成一次。
     * 服务端先写出第一段增量，等下游收到后再写错误事件，保证增量确实先于错误被解析。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldNotSwitchAfterTheFirstDeltaOnAnAuthenticationErrorEvent() throws Exception {
        CountDownLatch firstDeltaDelivered = new CountDownLatch(1);
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(streamThenError(firstDeltaDelivered, textFrame("半"),
                    data("{\"error\":{\"type\":\"authentication_error\",\"message\":\"bad key " + SECRET_ONE
                            + "\"}}")));
            server.enqueue(successSse("拼接"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 2, 2));
            CollectingSubscriber subscriber = new CollectingSubscriber();
            try {
                model.stream(request()).subscribe(subscriber);
                assertThat(subscriber.awaitFirstChunk(WAIT)).as("等待首个增量").isTrue();
                assertThat(subscriber.text()).isEqualTo("半");

                firstDeltaDelivered.countDown();

                ModelException failure = failureOf(subscriber);
                assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
                assertThat(failure.getMessage()).doesNotContain(SECRET_ONE, SECRET_TWO);
                assertThat(server.requests()).hasSize(1);
                assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
                assertThat(subscriber.text()).isEqualTo("半");
                assertThat(diagnostics.credentialEvents()).hasSize(1);
                assertThat(diagnostics.retryEvents()).isEmpty();
                assertThat(diagnostics.callStartedCount()).isEqualTo(1);
            } finally {
                firstDeltaDelivered.countDown();
            }
        }
    }

    /**
     * 在切换等待期间取消后不再发起新尝试，也不解析下一个凭据。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldCancelDuringCredentialSwitchWaitWithoutANewAttempt() throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(429, Map.of("Retry-After", "1"), RATE_BODY));
            server.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 0, 1));

            CollectingSubscriber subscriber = new CollectingSubscriber();
            model.stream(request()).subscribe(subscriber);
            ManualDelayScheduler.Task task = scheduler.awaitTask();
            assertThat(task.delayMillis()).isEqualTo(1000L);

            subscriber.cancel();
            task.task().run();

            assertThat(diagnostics.callStartedCount()).as("退避到期后不再开始第二次尝试").isEqualTo(1);
            assertThat(server.requests()).hasSize(1);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(diagnostics.credentialEvents()).hasSize(1);
            assertThat(diagnostics.awaitCall("finished")).isEqualTo("finished");
            assertThat(scheduler.hasPending()).isFalse();
        }
    }

    /**
     * 取消发生在切换途中：下一个凭据正在解析时取消，解析返回后也不再派发。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldNotDispatchWhenCancelledWhileTheNextCredentialIsBeingResolved() throws Exception {
        CountDownLatch resolving = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        BlockingCredentials credentials = new BlockingCredentials(resolving, release);
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(server, credentials, policy(true, 2, 2));
            CollectingSubscriber subscriber = new CollectingSubscriber();
            try {
                model.stream(request()).subscribe(subscriber);
                assertThat(resolving.await(WAIT.toSeconds(), TimeUnit.SECONDS)).as("等待解析下一个凭据")
                        .isTrue();

                subscriber.cancel();
                release.countDown();

                assertThat(diagnostics.awaitCall("finished")).isEqualTo("finished");
                assertThat(diagnostics.callStartedCount()).as("取消后不再开始第二次尝试").isEqualTo(1);
                assertThat(server.requests()).hasSize(1);
                assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
                assertThat(diagnostics.retryEvents()).isEmpty();
                assertThat(scheduler.hasPending()).isFalse();
            } finally {
                release.countDown();
            }
        }
    }

    /**
     * 响应头到达之前取消：迟到的鉴权失败不切换凭据，不读取错误正文，渠道许可照常归还。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldNotSwitchWhenCancelledBeforeTheErrorResponseArrives() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch respond = new CountDownLatch(1);
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(exchange -> {
                entered.countDown();
                await(respond);
                FakeModelServer.json(401, AUTH_BODY).write(exchange);
            });
            server.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 2, 2));
            CollectingSubscriber subscriber = new CollectingSubscriber();
            try {
                model.stream(request()).subscribe(subscriber);
                assertThat(entered.await(WAIT.toSeconds(), TimeUnit.SECONDS)).isTrue();

                subscriber.cancel();
                respond.countDown();

                assertThat(diagnostics.awaitCall("finished")).isEqualTo("finished");
                assertThat(diagnostics.callStartedCount()).isEqualTo(1);
                assertThat(server.requests()).hasSize(1);
                assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
                assertThat(diagnostics.credentialEvents()).hasSize(1);
                assertThat(diagnostics.retryEvents()).isEmpty();
            } finally {
                respond.countDown();
            }
        }
    }

    /**
     * 同一逻辑调用跨凭据尝试只取一次渠道并发许可，最后归还一次。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldShareTheChannelPermitAcrossCredentialAttempts() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        OpenAiChannelPolicy policy = new OpenAiChannelPolicy(1, 1, Duration.ofMillis(500), 0, 3,
                Duration.ofSeconds(10), 1, true);
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(429, Map.of("Retry-After", "1"), RATE_BODY));
            server.enqueue(successSse("一"));
            server.enqueue(exchange -> {
                entered.countDown();
                try {
                    release.await(WAIT.plusSeconds(5).toSeconds(), TimeUnit.SECONDS);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
                successSse("二").write(exchange);
            });
            server.enqueue(successSse("三"));
            OpenAiCompatibleModel model = adapter(server, pool, policy);
            try {
                CollectingSubscriber first = new CollectingSubscriber();
                model.stream(request()).subscribe(first);
                ManualDelayScheduler.Task switchTask = scheduler.awaitTask();

                CollectingSubscriber second = new CollectingSubscriber();
                model.stream(request()).subscribe(second);
                assertThat(diagnostics.awaitChannel("queued").kind()).isEqualTo("queued");

                switchTask.task().run();
                assertThat(first.awaitText()).isEqualTo("一");
                assertThat(diagnostics.awaitChannel("waited").kind()).isEqualTo("waited");
                assertThat(entered.await(WAIT.toSeconds(), TimeUnit.SECONDS)).isTrue();
                assertThat(server.requests()).hasSize(3);
                assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
                assertThat(authorization(server, 1)).isEqualTo("Bearer " + SECRET_TWO);

                CollectingSubscriber third = new CollectingSubscriber();
                model.stream(request()).subscribe(third);
                assertThat(diagnostics.awaitChannel("queued").kind()).isEqualTo("queued");
                assertThat(server.requests()).as("许可尚未归还，第三次调用不得提前派发").hasSize(3);

                release.countDown();
                assertThat(second.awaitText()).isEqualTo("二");
                assertThat(diagnostics.awaitChannel("waited").kind()).isEqualTo("waited");
                assertThat(third.awaitText()).isEqualTo("三");
                assertThat(server.requests()).hasSize(4);
            } finally {
                release.countDown();
            }
        }
    }

    /**
     * 凭据切换不重置内核总时限：第二次尝试进行到一半时总时限已过，调用以超时结束，
     * 第三把凭据不再解析，也没有第三次尝试。观察者的单调时钟由诊断替身在第二次解析凭据时拨动。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldShareTotalTimeoutAcrossCredentialAttempts() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO, SECRET_THREE));
        AtomicLong clock = new AtomicLong();
        ClockAdvancingDiagnostics timeoutDiagnostics = new ClockAdvancingDiagnostics(clock);
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(exchange -> {
                await(release);
                successSse("不该出现").write(exchange);
            });
            server.enqueue(successSse("更不该出现"));
            OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, server.baseUri(), MODEL, null);
            OpenAiCompatibleModel model = new OpenAiCompatibleModel(config, codec, timeoutDiagnostics, pool,
                    policy(true, 2, 2), CANCEL_EXIT_DEADLINE, scheduler, nanoTime::get);
            TimeoutObserver observer = new TimeoutObserver(clock,
                    new ModelCallLimits(Duration.ofSeconds(30), Duration.ofSeconds(60), Duration.ofSeconds(1)));
            try {
                TurnResult result = BlockingModelCall.call(model, request(), observer);

                assertThat(result).isInstanceOf(TurnResult.Failed.class);
                assertThat(((TurnResult.Failed) result).category()).isEqualTo(ModelErrorCategory.TIMEOUT);
                assertThat(((TurnResult.Failed) result).detail()).isEqualTo("模型调用总超时");
                assertThat(server.requests()).hasSize(2);
                assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
                assertThat(authorization(server, 1)).isEqualTo("Bearer " + SECRET_TWO);
                assertThat(timeoutDiagnostics.credentials.get()).as("超时后不再解析第三把凭据").isEqualTo(2);
            } finally {
                release.countDown();
            }
        }
    }

    /**
     * 诊断与遥测只出现密钥指纹，异常说明、异常链、请求正文与治理参数记录里都不包含密钥本身。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldKeepSecretsOutOfDiagnosticsTelemetryAndErrors() throws Exception {
        List<TelemetryEvent> events = new CopyOnWriteArrayList<>();
        OpenAiTelemetryDiagnostics telemetry = new OpenAiTelemetryDiagnostics(CHANNEL, events::add);
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        OpenAiChannelPolicy policy = policy(true, 2, 2);
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(401, AUTH_BODY));
            server.enqueue(FakeModelServer.json(401, "{\"error\":{\"type\":\"authentication_error\",\"message\":\""
                    + SECRET_TWO + "\"}}"));
            server.enqueue(successSse("不该出现"));
            OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, server.baseUri(), MODEL, SECRET_ONE);
            OpenAiCompatibleModel model = new OpenAiCompatibleModel(config, codec, telemetry, pool,
                    policy, CANCEL_EXIT_DEADLINE, scheduler, nanoTime::get);

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(ModelErrorCategory.AUTHENTICATION_FAILED);
            assertThat(failure.getMessage()).doesNotContain(SECRET_ONE, SECRET_TWO);
            assertThat(messagesOf(failure)).noneMatch(message -> message.contains(SECRET_ONE)
                    || message.contains(SECRET_TWO));
            assertThat(events).isNotEmpty();
            for (TelemetryEvent event : events) {
                assertThat(event.toString()).doesNotContain(SECRET_ONE, SECRET_TWO);
            }
            assertThat(server.requests()).hasSize(2);
            for (FakeModelServer.RecordedRequest recorded : server.requests()) {
                assertThat(recorded.body()).as("请求正文不带密钥").doesNotContain(SECRET_ONE, SECRET_TWO);
            }
            assertThat(policy.toString()).as("治理参数只记开关，不记密钥").doesNotContain(SECRET_ONE, SECRET_TWO);
            assertThat(policy.credentialFailover()).isTrue();
            List<TelemetryEvent.CredentialResolved> resolved = events.stream()
                    .filter(TelemetryEvent.CredentialResolved.class::isInstance)
                    .map(TelemetryEvent.CredentialResolved.class::cast)
                    .toList();
            assertThat(resolved).extracting(TelemetryEvent.CredentialResolved::fingerprint)
                    .containsExactly(KeyFingerprint.of(SECRET_ONE), KeyFingerprint.of(SECRET_TWO));
            assertThat(resolved).extracting(TelemetryEvent.CredentialResolved::fingerprint)
                    .allSatisfy(fingerprint -> assertThat(fingerprint).hasSize(4).matches("[0-9a-f]{4}"));
        }
    }

    /**
     * 开关关闭时请求与既有路径逐字节一致：同一段脚本、同一组假服务端，先交给旧七参策略构造的适配器，
     * 再交给显式关闭故障切换的适配器，服务端记录到的方法、路径、全部请求头（含 Host）与正文必须完全相同，
     * 重试事件、凭据解析次数、输出与失败说明也相同。正文按 UTF-8 解码后比较，解码是无损的，
     * 所以字符串相同即字节相同。两个适配器都使用两把密钥的凭据池，证明关闭时多密钥池也不会触发切换。
     *
     * @throws Exception 等待失败
     */
    @Test
    void shouldKeepTheLegacyRequestsByteForByteWhenFailoverIsOff() throws Exception {
        OffRun auth = compareLegacyAndOff(2, 2, 0, List.of(List.of(
                FakeModelServer.json(401, AUTH_BODY), successSse("不该出现"))));
        assertThat(auth.requests()).hasSize(1);
        assertThat(auth.requests().get(0)).hasSize(1);
        assertThat(auth.requests().get(0).get(0).headers().get("authorization"))
                .isEqualTo("Bearer " + SECRET_ONE);
        assertThat(auth.requests().get(0).get(0).headers()).containsKeys("host", "content-length", "authorization",
                "content-type", "accept");
        assertThat(auth.retries()).isEmpty();
        assertThat(auth.credentialResolutions()).isEqualTo(1);
        assertThat(auth.failure()).startsWith(ModelErrorCategory.AUTHENTICATION_FAILED.name());

        OffRun rate = compareLegacyAndOff(2, 2, 2, List.of(List.of(
                FakeModelServer.json(429, Map.of("Retry-After", "1"), RATE_BODY),
                FakeModelServer.json(429, Map.of("Retry-After", "2"), RATE_BODY),
                successSse("答"))));
        assertThat(rate.requests().get(0)).hasSize(3);
        assertThat(rate.requests().get(0)).extracting(request -> request.headers().get("authorization"))
                .containsOnly("Bearer " + SECRET_ONE);
        assertThat(rate.retries()).extracting(RetryEvent::delayMillis).containsExactly(1000L, 2000L);
        assertThat(rate.retries()).extracting(RetryEvent::category)
                .containsOnly(ModelErrorCategory.RATE_LIMITED);
        assertThat(rate.text()).isEqualTo("答");
        assertThat(rate.credentialResolutions()).isEqualTo(1);
        assertThat(rate.failure()).isEmpty();

        OffRun endpoint = compareLegacyAndOff(1, 0, 0, List.of(
                List.of(FakeModelServer.json(503, SERVER_BODY)), List.of(successSse("答"))));
        assertThat(endpoint.requests()).hasSize(2);
        assertThat(endpoint.requests()).allSatisfy(server -> assertThat(server).hasSize(1));
        assertThat(endpoint.retries()).extracting(RetryEvent::category)
                .containsExactly(ModelErrorCategory.SERVICE_UNAVAILABLE);
        assertThat(endpoint.text()).isEqualTo("答");
        assertThat(endpoint.failure()).isEmpty();
    }

    /**
     * 用旧路径与显式关闭的新路径各跑一遍同样的脚本，断言两次运行的记录完全相同。
     *
     * @param endpointSwitches 最多切换几次端点
     * @param rateRetries      限流最多重试几次
     * @param scheduledTasks   每次运行会排进手动调度器的任务数
     * @param scripts          每个服务端的回应脚本
     * @return 旧路径那次运行的记录
     * @throws Exception 等待失败
     */
    private OffRun compareLegacyAndOff(int endpointSwitches, int rateRetries, int scheduledTasks,
            List<List<FakeModelServer.Reply>> scripts) throws Exception {
        List<FakeModelServer> servers = new ArrayList<>(scripts.size());
        try {
            for (int index = 0; index < scripts.size(); index++) {
                servers.add(FakeModelServer.start());
            }
            OffRun legacy = runSwitchedOff(true, servers, endpointSwitches, rateRetries, scheduledTasks, scripts);
            OffRun off = runSwitchedOff(false, servers, endpointSwitches, rateRetries, scheduledTasks, scripts);
            assertThat(off).as("开关关闭时的请求与既有路径逐字节一致").isEqualTo(legacy);
            return legacy;
        } finally {
            for (FakeModelServer server : servers) {
                server.close();
            }
        }
    }

    /**
     * 在给定的一组服务端上，用旧路径或显式关闭的新路径跑一段脚本，收集服务端记录的请求、重试事件、
     * 凭据解析次数、输出与失败说明。每次运行前重新排脚本，只取本次运行新增的请求。
     *
     * @param legacyPath      为 true 时用旧的七参策略构造，否则用显式关闭的新策略
     * @param servers         已启动的服务端
     * @param endpointSwitches 最多切换几次端点
     * @param rateRetries     限流最多重试几次
     * @param scheduledTasks  这次运行会排进手动调度器的任务数
     * @param scripts         每个服务端的回应脚本
     * @return 这次运行的记录
     * @throws Exception 等待失败
     */
    private OffRun runSwitchedOff(boolean legacyPath, List<FakeModelServer> servers, int endpointSwitches,
            int rateRetries, int scheduledTasks, List<List<FakeModelServer.Reply>> scripts) throws Exception {
        List<Integer> receivedBefore = new ArrayList<>(servers.size());
        for (int index = 0; index < servers.size(); index++) {
            FakeModelServer server = servers.get(index);
            receivedBefore.add(server.requests().size());
            server.clearReplies();
            for (FakeModelServer.Reply reply : scripts.get(index)) {
                server.enqueue(reply);
            }
        }
        List<URI> endpoints = new ArrayList<>(servers.size());
        for (FakeModelServer server : servers) {
            endpoints.add(server.baseUri());
        }
        OpenAiChannelPolicy policy = legacyPath
                ? new OpenAiChannelPolicy(OpenAiChannelPolicy.UNLIMITED, 0, Duration.ofSeconds(1), endpointSwitches,
                        3, Duration.ofSeconds(10), rateRetries)
                : policy(false, endpointSwitches, rateRetries);
        int retriesBefore = diagnostics.retryEvents().size();
        int credentialsBefore = diagnostics.credentialEvents().size();
        OpenAiCompatibleModel model = new OpenAiCompatibleModel(
                new OpenAiModelConfig(CHANNEL, endpoints, MODEL, null), codec, diagnostics,
                pool(List.of(SECRET_ONE, SECRET_TWO)), policy, CANCEL_EXIT_DEADLINE, scheduler, nanoTime::get);
        CollectingSubscriber subscriber = new CollectingSubscriber();
        model.stream(request()).subscribe(subscriber);
        for (int index = 0; index < scheduledTasks; index++) {
            scheduler.awaitTask().task().run();
        }
        String text = "";
        String failure = "";
        try {
            text = textOf(subscriber.await());
        } catch (ExecutionException exception) {
            assertThat(exception.getCause()).isInstanceOf(ModelException.class);
            ModelException cause = (ModelException) exception.getCause();
            failure = cause.category() + " " + cause.getMessage();
        }
        List<List<FakeModelServer.RecordedRequest>> recorded = new ArrayList<>(servers.size());
        for (int index = 0; index < servers.size(); index++) {
            recorded.add(servers.get(index).requests().subList(receivedBefore.get(index),
                    servers.get(index).requests().size()));
        }
        List<RetryEvent> retries = diagnostics.retryEvents().subList(retriesBefore,
                diagnostics.retryEvents().size());
        return new OffRun(recorded, List.copyOf(retries), diagnostics.credentialEvents().size() - credentialsBefore,
                text, failure);
    }

    /**
     * 取异常链上每一段的说明。
     *
     * @param failure 起点的异常
     * @return 说明列表
     */
    private static List<String> messagesOf(Throwable failure) {
        List<String> messages = new ArrayList<>();
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            messages.add(String.valueOf(cause.getMessage()));
        }
        return messages;
    }

    /**
     * 先写出一段事件流，等下游收到后再写第二段，用来模拟首个增量之后才出现的错误事件。
     *
     * @param gate        第二段写出前等待的闸门
     * @param firstFrame  第一段事件流
     * @param secondFrame 第二段事件流
     * @return 回应脚本
     */
    private static FakeModelServer.Reply streamThenError(CountDownLatch gate, String firstFrame, String secondFrame) {
        byte[] first = firstFrame.getBytes(StandardCharsets.UTF_8);
        byte[] second = secondFrame.getBytes(StandardCharsets.UTF_8);
        return exchange -> {
            exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(first);
                output.flush();
                await(gate);
                output.write(second);
                output.flush();
            }
        };
    }

    /**
     * 在服务端脚本里等待一个闸门，最多等等待上限的两倍，避免脚本在用例失败时永久挂起。
     *
     * @param latch 闸门
     */
    private static void await(CountDownLatch latch) {
        try {
            latch.await(WAIT.multipliedBy(2).toSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 断言一个不可重试错误不切换凭据。
     *
     * @param status   状态
     * @param body     正文
     * @param category 期望类别
     * @throws Exception 等待失败
     */
    private void assertNoCredentialSwitch(int status, String body, ModelErrorCategory category) throws Exception {
        KeyPoolCredentialProvider pool = pool(List.of(SECRET_ONE, SECRET_TWO));
        try (FakeModelServer server = FakeModelServer.start()) {
            server.enqueue(FakeModelServer.json(status, body));
            server.enqueue(successSse("不该出现"));
            OpenAiCompatibleModel model = adapter(server, pool, policy(true, 2, 2));
            int resolvedBefore = diagnostics.credentialEvents().size();

            ModelException failure = failureOf(model.stream(request()));

            assertThat(failure.category()).isEqualTo(category);
            assertThat(server.requests()).hasSize(1);
            assertThat(authorization(server, 0)).isEqualTo("Bearer " + SECRET_ONE);
            assertThat(diagnostics.credentialEvents()).as("只解析一次初始凭据，不解析下一个")
                    .hasSize(resolvedBefore + 1);
            assertThat(diagnostics.retryEvents()).isEmpty();
        }
    }

    /**
     * 构造一个使用当前可控时钟的凭据池。
     *
     * @param keys 密钥列表
     * @return 凭据池
     */
    private KeyPoolCredentialProvider pool(List<String> keys) {
        return new KeyPoolCredentialProvider(Map.of(CHANNEL, keys), COOLDOWN, instant::get);
    }

    /**
     * 构造一个指向假模型服务的适配器。
     *
     * @param server      假模型服务
     * @param credentials 凭据提供者
     * @param policy      渠道治理参数
     * @return 适配器
     */
    private OpenAiCompatibleModel adapter(FakeModelServer server, CredentialProvider credentials,
            OpenAiChannelPolicy policy) {
        return adapter(List.of(server.baseUri()), credentials, policy);
    }

    /**
     * 构造一个指向给定端点的适配器。
     *
     * @param endpoints   端点列表
     * @param credentials 凭据提供者
     * @param policy      渠道治理参数
     * @return 适配器
     */
    private OpenAiCompatibleModel adapter(List<URI> endpoints, CredentialProvider credentials,
            OpenAiChannelPolicy policy) {
        OpenAiModelConfig config = new OpenAiModelConfig(CHANNEL, endpoints, MODEL, null);
        return new OpenAiCompatibleModel(config, codec, diagnostics, credentials, policy, CANCEL_EXIT_DEADLINE,
                scheduler, nanoTime::get);
    }

    /**
     * 带凭据故障切换开关的渠道策略。
     *
     * @param failover        是否开启凭据故障切换
     * @param endpointSwitches 最多切换几次端点
     * @param rateRetries      限流最多重试几次
     * @return 渠道策略
     */
    private static OpenAiChannelPolicy policy(boolean failover, int endpointSwitches, int rateRetries) {
        return new OpenAiChannelPolicy(OpenAiChannelPolicy.UNLIMITED, 0, Duration.ofSeconds(1), endpointSwitches,
                3, Duration.ofSeconds(10), rateRetries, failover);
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
     * @param text 回复文本
     * @return 回应脚本
     */
    private static FakeModelServer.Reply successSse(String text) {
        return FakeModelServer.sse(textFrame(text), finishFrame("stop"), usageFrame(1, 1), DONE);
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
     * 取指定请求的鉴权头。
     *
     * @param server 假模型服务
     * @param index  请求下标
     * @return 鉴权头
     */
    private static String authorization(FakeModelServer server, int index) {
        return server.requests().get(index).headers().get("authorization");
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
     * 把片段列表里的文本增量拼起来。
     *
     * @param chunks 片段列表
     * @return 文本
     */
    private static String textOf(List<ModelChunk> chunks) {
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

        /** 凭据事件。 */
        private final List<CredentialEvent> credentials = new CopyOnWriteArrayList<>();

        /** 重试事件。 */
        private final List<RetryEvent> retries = new CopyOnWriteArrayList<>();

        /** 渠道事件。 */
        private final BlockingQueue<ChannelEvent> channels = new LinkedBlockingQueue<>();

        /** 调用开始次数。 */
        private final AtomicInteger callStarted = new AtomicInteger();

        /** 调用事件：开始与退出，按发生顺序。 */
        private final BlockingQueue<String> calls = new LinkedBlockingQueue<>();

        /**
         * 宽容事件与本用例无关。
         *
         * @param leniency 宽容种类
         */
        @Override
        public void lenient(ModelLeniency leniency) {
        }

        /**
         * 记下密钥指纹事件。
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
            callStarted.incrementAndGet();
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
         * 记下一次进入等待队列。
         *
         * @param channel     渠道名
         * @param activeCalls 在途调用数
         * @param queuedCalls 排队数
         */
        @Override
        public void channelQueued(String channel, int activeCalls, int queuedCalls) {
            channels.add(new ChannelEvent("queued"));
        }

        /**
         * 记下一次等待超时。
         *
         * @param channel      渠道名
         * @param waitedMillis 已等待毫秒数
         */
        @Override
        public void channelWaitTimedOut(String channel, long waitedMillis) {
            channels.add(new ChannelEvent("timedOut"));
        }

        /**
         * 记下一次等待成功。
         *
         * @param channel      渠道名
         * @param waitedMillis 已等待毫秒数
         */
        @Override
        public void channelWaitCompleted(String channel, long waitedMillis) {
            channels.add(new ChannelEvent("waited"));
        }

        /**
         * 等下一个渠道事件。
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

        /**
         * 凭据事件列表。
         *
         * @return 凭据事件
         */
        List<CredentialEvent> credentialEvents() {
            return List.copyOf(credentials);
        }

        /**
         * 重试事件列表。
         *
         * @return 重试事件
         */
        List<RetryEvent> retryEvents() {
            return List.copyOf(retries);
        }

        /**
         * 等下一个重试事件。
         *
         * @return 重试事件
         */
        RetryEvent awaitRetry() {
            assertThat(retries).as("等待重试事件").isNotEmpty();
            return retries.get(0);
        }

        /**
         * 调用开始次数。
         *
         * @return 次数
         */
        int callStartedCount() {
            return callStarted.get();
        }

        /**
         * 等到指定种类的调用事件，之前的其他调用事件被跳过。
         *
         * @param expected 期望的种类
         * @return 事件
         * @throws InterruptedException 等待被中断
         */
        String awaitCall(String expected) throws InterruptedException {
            while (true) {
                String event = calls.poll(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                assertThat(event).as("等待调用事件 " + expected).isNotNull();
                if (expected.equals(event)) {
                    return event;
                }
            }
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
     * 一次重试事件。
     *
     * @param attempt     重试序号
     * @param delayMillis 延迟毫秒数
     * @param category    错误类别
     */
    private record RetryEvent(int attempt, long delayMillis, ModelErrorCategory category) {
    }

    /**
     * 一次渠道事件。
     *
     * @param kind 种类
     */
    private record ChannelEvent(String kind) {
    }

    /**
     * 一次开关关闭对照运行的记录：各服务端记录的请求、重试事件、凭据解析次数、输出文本与失败说明。
     *
     * @param requests              每个服务端收到的请求，按到达顺序
     * @param retries               重试事件
     * @param credentialResolutions 这段脚本里凭据被解析的次数
     * @param text                  输出文本，正常结束时非空
     * @param failure               失败时的类别与说明，正常结束时为空串
     */
    private record OffRun(List<List<FakeModelServer.RecordedRequest>> requests, List<RetryEvent> retries,
            int credentialResolutions, String text, String failure) {
    }

    /**
     * 记录端口报告的宿主凭据提供者：按顺序返回两把密钥，并记下经端口报告的失败与成功。
     */
    private static final class RecordingCredentials implements CredentialProvider {

        /** 第一次与之后各次解析返回的密钥。 */
        private final String first;

        /** 第二次起返回的密钥。 */
        private final String rest;

        /** 解析次数。 */
        private final AtomicInteger resolutions = new AtomicInteger();

        /** 经端口报告失败的密钥。 */
        private final List<String> failures = new CopyOnWriteArrayList<>();

        /** 经端口报告成功的密钥。 */
        private final List<String> successes = new CopyOnWriteArrayList<>();

        /**
         * 用两把密钥构造。
         *
         * @param first 第一次解析返回的密钥
         * @param rest  第二次起返回的密钥
         */
        RecordingCredentials(String first, String rest) {
            this.first = first;
            this.rest = rest;
        }

        /**
         * 第一次返回第一把密钥，之后返回第二把。
         *
         * @param channel 渠道名
         * @return 密钥
         */
        @Override
        public java.util.Optional<String> resolve(String channel) {
            return java.util.Optional.of(resolutions.getAndIncrement() == 0 ? first : rest);
        }

        /**
         * 声明渠道有多个凭据。
         *
         * @param channel 渠道名
         * @return 恒为 true
         */
        @Override
        public boolean multiple(String channel) {
            return true;
        }

        /**
         * 记下报告失败的密钥。
         *
         * @param channel 渠道名
         * @param key     密钥
         */
        @Override
        public void reportFailure(String channel, String key) {
            failures.add(key);
        }

        /**
         * 记下报告成功的密钥。
         *
         * @param channel 渠道名
         * @param key     密钥
         */
        @Override
        public void reportSuccess(String channel, String key) {
            successes.add(key);
        }
    }

    /**
     * 第二次解析会阻塞的宿主凭据提供者，用来在切换途中制造确定的取消时机。
     */
    private static final class BlockingCredentials implements CredentialProvider {

        /** 第二次解析开始时放开的闸门。 */
        private final CountDownLatch resolving;

        /** 第二次解析返回前等待的闸门。 */
        private final CountDownLatch release;

        /** 解析次数。 */
        private final AtomicInteger resolutions = new AtomicInteger();

        /**
         * 用两个闸门构造。
         *
         * @param resolving 第二次解析开始时放开的闸门
         * @param release    第二次解析返回前等待的闸门
         */
        BlockingCredentials(CountDownLatch resolving, CountDownLatch release) {
            this.resolving = resolving;
            this.release = release;
        }

        /**
         * 第一次立即返回第一把密钥；第二次先放开 resolving，再等 release，然后返回第二把。
         *
         * @param channel 渠道名
         * @return 密钥
         */
        @Override
        public java.util.Optional<String> resolve(String channel) {
            if (resolutions.getAndIncrement() == 0) {
                return java.util.Optional.of(SECRET_ONE);
            }
            resolving.countDown();
            await(release);
            return java.util.Optional.of(SECRET_TWO);
        }

        /**
         * 声明渠道有多个凭据。
         *
         * @param channel 渠道名
         * @return 恒为 true
         */
        @Override
        public boolean multiple(String channel) {
            return true;
        }
    }

    /**
     * 总超时测试用的诊断替身：第二次解析凭据时把观察者的单调时钟拨动两秒。
     */
    private static final class ClockAdvancingDiagnostics implements ModelDiagnostics {

        /** 解析次数。 */
        private final AtomicInteger credentials = new AtomicInteger();

        /** 被拨动的单调时钟。 */
        private final AtomicLong clock;

        /**
         * 用单调时钟构造。
         *
         * @param clock 被拨动的单调时钟
         */
        ClockAdvancingDiagnostics(AtomicLong clock) {
            this.clock = clock;
        }

        /**
         * 宽容事件与本用例无关。
         *
         * @param leniency 宽容种类
         */
        @Override
        public void lenient(ModelLeniency leniency) {
        }

        /**
         * 从第二次解析起，每次解析把时钟拨动两秒。
         *
         * @param channel     渠道名
         * @param fingerprint 指纹后几位
         */
        @Override
        public void credentialResolved(String channel, String fingerprint) {
            if (credentials.incrementAndGet() >= 2) {
                clock.addAndGet(Duration.ofSeconds(2).toNanos());
            }
        }
    }

    /**
     * 总超时测试用的观察者：单调时钟由测试拨动。
     */
    private static final class TimeoutObserver implements ModelStreamObserver {

        /** 单调时钟。 */
        private final AtomicLong clock;

        /** 三种超时。 */
        private final ModelCallLimits limits;

        /**
         * 用时钟与超时构造。
         *
         * @param clock  单调时钟
         * @param limits 三种超时
         */
        TimeoutObserver(AtomicLong clock, ModelCallLimits limits) {
            this.clock = clock;
            this.limits = limits;
        }

        /**
         * 忽略文本增量。
         *
         * @param text 文本增量
         */
        @Override
        public void onDelta(String text) {
        }

        /**
         * 不需要空闲唤醒。
         *
         * @return 零
         */
        @Override
        public long idleMillis() {
            return 0L;
        }

        /**
         * 空闲时刻什么也不做。
         */
        @Override
        public void onIdle() {
        }

        /**
         * 返回测试的三种超时。
         *
         * @return 超时配置
         */
        @Override
        public ModelCallLimits limits() {
            return limits;
        }

        /**
         * 返回测试拨动的单调时钟。
         *
         * @return 纳秒数
         */
        @Override
        public long nanoTime() {
            return clock.get();
        }
    }

    /**
     * 收齐片段的订阅者，也可以主动取消。
     */
    private static final class CollectingSubscriber implements Flow.Subscriber<ModelChunk> {

        /** 收到的片段。 */
        private final List<ModelChunk> chunks = new CopyOnWriteArrayList<>();

        /** 收齐或失败时完成。 */
        private final CompletableFuture<List<ModelChunk>> outcome = new CompletableFuture<>();

        /** 收到第一个片段时放开。 */
        private final CountDownLatch firstChunk = new CountDownLatch(1);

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
            firstChunk.countDown();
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
            if (subscription != null) {
                subscription.cancel();
            }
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

        /**
         * 等第一个片段到达。
         *
         * @param wait 最长等待
         * @return 在时限内到达时为 true
         * @throws InterruptedException 等待被中断
         */
        boolean awaitFirstChunk(Duration wait) throws InterruptedException {
            return firstChunk.await(wait.toSeconds(), TimeUnit.SECONDS);
        }

        /**
         * 等流正常结束并返回文本。
         *
         * @return 文本
         * @throws Exception 等待失败，或流以错误结束
         */
        String awaitText() throws Exception {
            return textOf(await());
        }

        /**
         * 当前收到的文本。
         *
         * @return 文本
         */
        String text() {
            return textOf(chunks);
        }
    }
}
