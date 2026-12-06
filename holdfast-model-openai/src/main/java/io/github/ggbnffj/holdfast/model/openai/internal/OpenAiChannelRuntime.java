package io.github.ggbnffj.holdfast.model.openai.internal;

import io.github.ggbnffj.holdfast.model.openai.ModelDiagnostics;
import io.github.ggbnffj.holdfast.model.openai.OpenAiChannelPolicy;
import io.github.ggbnffj.holdfast.port.JsonCodec;

import java.net.http.HttpClient;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * 一个渠道的运行时部件：HTTP 客户端、端点池、并发闸门、治理参数、调度与记账。
 *
 * 职责说明：
 * 每个适配器实例创建一个，被该渠道的所有订阅共用。端点池与闸门都是线程安全的；调度器与时钟可注入，
 * 测试据此控制退避、熔断与等待超时。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class OpenAiChannelRuntime {

    /** HTTP 客户端。 */
    final HttpClient client;

    /** 端点池。 */
    final EndpointPool endpoints;

    /** 并发闸门。 */
    final ChannelGate gate;

    /** 治理参数。 */
    final OpenAiChannelPolicy policy;

    /** 延迟调度器。 */
    final DelayScheduler delays;

    /** 单调时钟。 */
    final LongSupplier nanoTime;

    /** 渠道名。 */
    final String channel;

    /** JSON 编解码端口。 */
    final JsonCodec codec;

    /** 事件接收方。 */
    final ModelDiagnostics diagnostics;

    /** 在途调用与遗留判定。 */
    final ModelCallTracker calls;

    /**
     * 用渠道部件构造。
     *
     * @param client        HTTP 客户端
     * @param endpointCount 端点数量
     * @param policy        治理参数
     * @param delays        延迟调度器
     * @param nanoTime      单调时钟
     * @param channel       渠道名
     * @param codec         JSON 编解码端口
     * @param diagnostics   事件接收方
     * @param calls         在途调用与遗留判定
     */
    public OpenAiChannelRuntime(HttpClient client, int endpointCount, OpenAiChannelPolicy policy,
            DelayScheduler delays, LongSupplier nanoTime, String channel, JsonCodec codec,
            ModelDiagnostics diagnostics, ModelCallTracker calls) {
        this.client = Objects.requireNonNull(client, "HTTP 客户端不能为空");
        this.policy = Objects.requireNonNull(policy, "治理参数不能为空");
        this.delays = Objects.requireNonNull(delays, "延迟调度器不能为空");
        this.nanoTime = Objects.requireNonNull(nanoTime, "单调时钟不能为空");
        this.channel = Objects.requireNonNull(channel, "渠道名不能为空");
        this.codec = Objects.requireNonNull(codec, "JSON 编解码端口不能为空");
        this.diagnostics = Objects.requireNonNull(diagnostics, "事件接收方不能为空");
        this.calls = Objects.requireNonNull(calls, "在途调用计数不能为空");
        this.endpoints = new EndpointPool(endpointCount, policy, nanoTime);
        this.gate = new ChannelGate(channel, policy, diagnostics, delays);
    }
}
