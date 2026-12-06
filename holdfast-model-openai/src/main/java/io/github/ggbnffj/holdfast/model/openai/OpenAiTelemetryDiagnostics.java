package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;

import java.util.Objects;

/**
 * OpenAI 兼容模型的诊断适配器：把适配器的宽容、凭据、调用、重试与渠道治理事件转成遥测事件。
 *
 * 职责说明：
 * 宿主或 starter 用遥测发射器与本渠道名构造它，传给模型适配器。适配器只认原来的诊断接口，
 * 遥测接线留在本类，模型协议与指标适配互不依赖。
 *
 * 约束说明：
 * 只转发元数据：渠道名、宽容种类、密钥指纹后几位、在途与排队数、错误类别与时长；不带运行标识、对话正文或密钥。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class OpenAiTelemetryDiagnostics implements ModelDiagnostics {

    /** 渠道名。 */
    private final String channel;

    /** 遥测发射器。 */
    private final TelemetryEmitter emitter;

    /**
     * 用渠道名与遥测发射器构造。
     *
     * @param channel 渠道名
     * @param emitter 遥测发射器
     */
    public OpenAiTelemetryDiagnostics(String channel, TelemetryEmitter emitter) {
        this.channel = Objects.requireNonNull(channel, "渠道名不能为空");
        this.emitter = emitter == null ? TelemetryEmitter.NONE : emitter;
    }

    /**
     * 报告一次宽容。接口说明见模型诊断。
     *
     * @param leniency 宽容种类
     */
    @Override
    public void lenient(ModelLeniency leniency) {
        emitter.emit(new TelemetryEvent.ModelLeniency(channel, leniency.name()));
    }

    /**
     * 密钥解析完成。接口说明见模型诊断。
     *
     * @param channel     渠道名
     * @param fingerprint 指纹后几位
     */
    @Override
    public void credentialResolved(String channel, String fingerprint) {
        emitter.emit(new TelemetryEvent.CredentialResolved(channel, fingerprint));
    }

    /**
     * 一次模型调用开始。接口说明见模型诊断。
     *
     * @param channel     渠道名
     * @param activeCalls 在途调用数
     */
    @Override
    public void callStarted(String channel, int activeCalls) {
        emitter.emit(new TelemetryEvent.ModelCallStarted(channel, activeCalls));
    }

    /**
     * 一次模型调用退出。接口说明见模型诊断。
     *
     * @param channel     渠道名
     * @param activeCalls 在途调用数
     */
    @Override
    public void callFinished(String channel, int activeCalls) {
        emitter.emit(new TelemetryEvent.ModelCallFinished(channel, activeCalls));
    }

    /**
     * 一次模型调用成为遗留。接口说明见模型诊断。
     *
     * @param channel       渠道名
     * @param elapsedMillis 已等待毫秒数
     * @param activeCalls   在途调用数
     */
    @Override
    public void callLeftBehind(String channel, long elapsedMillis, int activeCalls) {
        emitter.emit(new TelemetryEvent.ModelCallLeftBehind(channel, elapsedMillis, activeCalls));
    }

    /**
     * 一次重试已经安排。接口说明见模型诊断。
     *
     * @param channel     渠道名
     * @param attempt     重试序号
     * @param delayMillis 延迟毫秒数
     * @param category    错误类别
     */
    @Override
    public void retryScheduled(String channel, int attempt, long delayMillis, ModelErrorCategory category) {
        emitter.emit(new TelemetryEvent.RetryScheduled(channel, attempt, delayMillis,
                category == null ? "" : category.name()));
    }

    /**
     * 一个端点进入熔断。接口说明见模型诊断。
     *
     * @param channel       渠道名
     * @param endpointIndex 端点下标
     * @param openMillis    熔断毫秒数
     */
    @Override
    public void circuitOpened(String channel, int endpointIndex, long openMillis) {
        emitter.emit(new TelemetryEvent.CircuitOpened(channel, endpointIndex, openMillis));
    }

    /**
     * 一次调用进入渠道等待队列。接口说明见模型诊断。
     *
     * @param channel     渠道名
     * @param activeCalls 持有许可的调用数
     * @param queuedCalls 排队调用数
     */
    @Override
    public void channelQueued(String channel, int activeCalls, int queuedCalls) {
        emitter.emit(new TelemetryEvent.ChannelQueued(channel, activeCalls, queuedCalls));
    }

    /**
     * 渠道等待超时或队列满。接口说明见模型诊断。
     *
     * @param channel      渠道名
     * @param waitedMillis 等待毫秒数
     */
    @Override
    public void channelWaitTimedOut(String channel, long waitedMillis) {
        emitter.emit(new TelemetryEvent.ChannelWait(channel, waitedMillis,
                waitedMillis == 0L ? "queue_full" : "timed_out"));
    }

    /**
     * 渠道等待拿到许可。接口说明见模型诊断。
     *
     * @param channel      渠道名
     * @param waitedMillis 等待毫秒数
     */
    @Override
    public void channelWaitCompleted(String channel, long waitedMillis) {
        emitter.emit(new TelemetryEvent.ChannelWait(channel, waitedMillis, "acquired"));
    }
}
