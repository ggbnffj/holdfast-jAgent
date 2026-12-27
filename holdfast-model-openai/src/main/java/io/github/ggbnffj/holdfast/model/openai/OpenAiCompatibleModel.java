package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.model.openai.internal.DelayScheduler;
import io.github.ggbnffj.holdfast.model.openai.internal.KeyFingerprint;
import io.github.ggbnffj.holdfast.model.openai.internal.ModelCallTracker;
import io.github.ggbnffj.holdfast.model.openai.internal.OpenAiChannelRuntime;
import io.github.ggbnffj.holdfast.model.openai.internal.OpenAiChatRequestFactory;
import io.github.ggbnffj.holdfast.model.openai.internal.OpenAiChatSubscription;
import io.github.ggbnffj.holdfast.model.openai.internal.OpenAiCredentialFailover;
import io.github.ggbnffj.holdfast.port.CredentialProvider;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Flow;
import java.util.function.LongSupplier;

/**
 * OpenAI 兼容协议的模型端口适配：用 JDK 自带的 HTTP 客户端发出流式对话，按需拉取响应。
 *
 * 职责说明：
 * 把模型输入编码成聊天补全请求，把响应里的文本增量、工具调用增量、结束原因与用量归一成内核认识的片段。
 * 请求携带稳定的会话标识，协议字段是聊天补全请求里的 user 字段。响应解析宽进严出，每一处宽容经
 * 模型诊断接口报一条计数；供应商的错误码与报文映射成九类错误类别，不原样透传。
 * 每次发起请求都经凭据提供者解析密钥，诊断只收到密钥指纹的后几位；取消之后底层调用没有在时限内退出时，
 * 报一条遗留事件，并在底层真正退出之前继续计入在途调用数。
 *
 * 约束说明：
 * 只依赖内核与 JDK，不引第三方 HTTP 或 JSON 库，JSON 经构造时注入的编解码端口完成。
 * 响应是响应式流，下游申请多少才读多少，内核暂时处理不过来时服务端不会无界堆积。
 * HTTP 客户端自带的连接与请求超时只作兜底，首字、空闲与总超时由内核用单调时钟计量。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class OpenAiCompatibleModel implements ModelPort {

    /** 取消之后等待底层调用退出的默认时限。 */
    private static final Duration DEFAULT_CANCEL_EXIT_DEADLINE = Duration.ofSeconds(5);

    /** HTTP 客户端连接超时的兜底值，内核的首字与总超时才是主计时。 */
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(30);

    /** 渠道配置。 */
    private final OpenAiModelConfig config;

    /** JSON 编解码端口。 */
    private final JsonCodec codec;

    /** 诊断与调用事件接收方。 */
    private final ModelDiagnostics diagnostics;

    /** 凭据提供者。 */
    private final CredentialProvider credentials;

    /** 在途调用与遗留判定。 */
    private final ModelCallTracker calls;

    /** 渠道治理参数。 */
    private final OpenAiChannelPolicy policy;

    /** 渠道运行时：端点池、并发闸门、调度与记账。 */
    private final OpenAiChannelRuntime runtime;

    /**
     * 不接遥测的适配器。
     *
     * @param config 渠道配置
     * @param codec  JSON 编解码端口
     */
    public OpenAiCompatibleModel(OpenAiModelConfig config, JsonCodec codec) {
        this(config, codec, ModelDiagnostics.NONE);
    }

    /**
     * 不接遥测与凭据提供者的适配器：密钥取渠道配置里的值。
     *
     * @param config 渠道配置
     * @param codec  JSON 编解码端口
     * @param diagnostics 诊断事件接收方，为空时什么也不做
     */
    public OpenAiCompatibleModel(OpenAiModelConfig config, JsonCodec codec, ModelDiagnostics diagnostics) {
        this(config, codec, diagnostics, OpenAiChannelPolicy.defaults());
    }

    /**
     * 用给定的渠道治理参数创建一个不接遥测与凭据提供者的适配器。
     *
     * @param config      渠道配置
     * @param codec       JSON 编解码端口
     * @param diagnostics 诊断事件接收方，为空时什么也不做
     * @param policy      渠道治理参数
     */
    public OpenAiCompatibleModel(OpenAiModelConfig config, JsonCodec codec, ModelDiagnostics diagnostics,
            OpenAiChannelPolicy policy) {
        this(config, codec, diagnostics, channel -> Optional.ofNullable(config.apiKey()), policy,
                DEFAULT_CANCEL_EXIT_DEADLINE);
    }

    /**
     * 用默认治理参数创建一个适配器：每次发起请求都经凭据提供者解析密钥。
     *
     * @param config             渠道配置
     * @param codec              JSON 编解码端口
     * @param diagnostics        诊断与调用事件接收方，为空时什么也不做
     * @param credentials        凭据提供者
     * @param cancelExitDeadline 取消之后等待底层调用退出的时限
     */
    public OpenAiCompatibleModel(OpenAiModelConfig config, JsonCodec codec, ModelDiagnostics diagnostics,
            CredentialProvider credentials, Duration cancelExitDeadline) {
        this(config, codec, diagnostics, credentials, OpenAiChannelPolicy.defaults(), cancelExitDeadline);
    }

    /**
     * 创建一个适配器：每次发起请求都经凭据提供者解析密钥，按渠道治理参数限流、重试与切换端点。
     *
     * @param config             渠道配置
     * @param codec              JSON 编解码端口
     * @param diagnostics        诊断与调用事件接收方，为空时什么也不做
     * @param credentials        凭据提供者
     * @param policy             渠道治理参数
     * @param cancelExitDeadline 取消之后等待底层调用退出的时限
     */
    public OpenAiCompatibleModel(OpenAiModelConfig config, JsonCodec codec, ModelDiagnostics diagnostics,
            CredentialProvider credentials, OpenAiChannelPolicy policy, Duration cancelExitDeadline) {
        this(config, codec, diagnostics, credentials, policy, cancelExitDeadline, DelayScheduler.system(),
                System::nanoTime);
    }

    /**
     * 带调度与时钟接缝的完整构造，供测试控制退避、熔断与等待超时。
     *
     * @param config             渠道配置
     * @param codec              JSON 编解码端口
     * @param diagnostics        诊断与调用事件接收方，为空时什么也不做
     * @param credentials        凭据提供者
     * @param policy             渠道治理参数
     * @param cancelExitDeadline 取消之后等待底层调用退出的时限
     * @param delays             延迟调度器
     * @param nanoTime           单调时钟
     */
    public OpenAiCompatibleModel(OpenAiModelConfig config, JsonCodec codec, ModelDiagnostics diagnostics,
            CredentialProvider credentials, OpenAiChannelPolicy policy, Duration cancelExitDeadline,
            DelayScheduler delays, LongSupplier nanoTime) {
        this.config = Objects.requireNonNull(config, "渠道配置不能为空");
        this.codec = Objects.requireNonNull(codec, "JSON 编解码端口不能为空");
        this.diagnostics = diagnostics == null ? ModelDiagnostics.NONE : diagnostics;
        this.credentials = Objects.requireNonNull(credentials, "凭据提供者不能为空");
        this.policy = Objects.requireNonNull(policy, "渠道治理参数不能为空");
        this.calls = new ModelCallTracker(config.channel(), this.diagnostics,
                Objects.requireNonNull(cancelExitDeadline, "取消退出时限不能为空"));
        HttpClient client = HttpClient.newBuilder().connectTimeout(CONNECT_TIMEOUT).build();
        this.runtime = new OpenAiChannelRuntime(client, config.endpoints().size(), policy, delays, nanoTime,
                config.channel(), codec, this.diagnostics, calls);
    }

    /**
     * 发起一次流式对话。接口说明见模型端口。
     *
     * @param request 模型输入
     * @return 片段的流
     */
    @Override
    public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
        Objects.requireNonNull(request, "模型输入不能为空");
        return subscriber -> {
            String apiKey = resolveCredential();
            String body = OpenAiChatRequestFactory.encodeBody(config, codec, request);
            OpenAiChatSubscription subscription;
            if (failoverActive()) {
                OpenAiCredentialFailover failover = new OpenAiCredentialFailover(config.channel(), credentials,
                        config.endpoints(), body, diagnostics, apiKey);
                subscription = new OpenAiChatSubscription(runtime, failover, apiKey, subscriber);
            } else {
                List<HttpRequest> requests = new ArrayList<>(config.endpoints().size());
                for (URI endpoint : config.endpoints()) {
                    requests.add(OpenAiChatRequestFactory.build(endpoint, body, apiKey));
                }
                subscription = new OpenAiChatSubscription(runtime, requests, subscriber);
            }
            subscriber.onSubscribe(subscription);
        };
    }

    /**
     * 是否启用同渠道多凭据故障切换：宿主显式开启且渠道有多个凭据。
     *
     * @return 启用时为 true
     */
    private boolean failoverActive() {
        if (!policy.credentialFailover()) {
            return false;
        }
        try {
            return credentials.multiple(config.channel());
        } catch (RuntimeException exception) {
            throw new ModelException(ModelErrorCategory.AUTHENTICATION_FAILED, "凭据提供者解析失败", exception);
        }
    }

    /**
     * 解析这次请求的密钥，并只把指纹的后几位报给诊断。没有配置时返回空。
     *
     * @return 密钥；没有配置时为空
     */
    private String resolveCredential() {
        Optional<String> resolved;
        try {
            resolved = credentials.resolve(config.channel());
        } catch (RuntimeException exception) {
            throw new ModelException(ModelErrorCategory.AUTHENTICATION_FAILED, "凭据提供者解析失败", exception);
        }
        if (resolved == null || resolved.isEmpty()) {
            return null;
        }
        String key = resolved.get();
        if (key == null || key.isBlank()) {
            return null;
        }
        diagnostics.credentialResolved(config.channel(), KeyFingerprint.of(key));
        return key;
    }
}
