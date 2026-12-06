package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.model.openai.internal.OpenAiChatRequestFactory;
import io.github.ggbnffj.holdfast.model.openai.internal.OpenAiChatSubscription;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.util.Objects;
import java.util.concurrent.Flow;

/**
 * OpenAI 兼容协议的模型端口适配：用 JDK 自带的 HTTP 客户端发出流式对话，按需拉取响应。
 *
 * 职责说明：
 * 把模型输入编码成聊天补全请求，把响应里的文本增量、工具调用增量、结束原因与用量归一成内核认识的片段。
 * 请求携带稳定的会话标识，协议字段是聊天补全请求里的 user 字段。响应解析宽进严出，每一处宽容经
 * 模型诊断接口报一条计数；供应商的错误码与报文映射成九类错误类别，不原样透传。
 *
 * 约束说明：
 * 只依赖内核与 JDK，不引第三方 HTTP 或 JSON 库，JSON 经构造时注入的编解码端口完成。
 * 响应是响应式流，下游申请多少才读多少，内核暂时处理不过来时服务端不会无界堆积。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class OpenAiCompatibleModel implements ModelPort {

    /** 渠道配置。 */
    private final OpenAiModelConfig config;

    /** JSON 编解码端口。 */
    private final JsonCodec codec;

    /** 宽容事件接收方。 */
    private final ModelDiagnostics diagnostics;

    /** JDK 自带的 HTTP 客户端。 */
    private final HttpClient httpClient;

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
     * 创建一个适配器。
     *
     * @param config      渠道配置
     * @param codec       JSON 编解码端口
     * @param diagnostics 宽容事件接收方，为空时什么也不做
     */
    public OpenAiCompatibleModel(OpenAiModelConfig config, JsonCodec codec, ModelDiagnostics diagnostics) {
        this.config = Objects.requireNonNull(config, "渠道配置不能为空");
        this.codec = Objects.requireNonNull(codec, "JSON 编解码端口不能为空");
        this.diagnostics = diagnostics == null ? ModelDiagnostics.NONE : diagnostics;
        this.httpClient = HttpClient.newBuilder().build();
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
        HttpRequest httpRequest = OpenAiChatRequestFactory.build(config, codec, request);
        return subscriber -> {
            OpenAiChatSubscription subscription = new OpenAiChatSubscription(httpClient, httpRequest, codec,
                    diagnostics, subscriber);
            subscriber.onSubscribe(subscription);
        };
    }
}
