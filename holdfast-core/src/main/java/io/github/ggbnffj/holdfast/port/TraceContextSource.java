package io.github.ggbnffj.holdfast.port;

/**
 * 追踪上下文来源：为一次运行尝试取当前的 traceId 与 spanId。
 *
 * 职责说明：
 * 内核只依赖这个端口，不依赖任何追踪实现。starter 可以桥接 Micrometer Tracing 或 OpenTelemetry，
 * 没有实现时返回空上下文，由运行层自行生成标识保持关联。
 *
 * 约束说明：
 * 实现必须立即返回、线程安全，不得抛异常。返回空表示没有可用的追踪实现。
 *
 * @author liushuo
 * @date 2026/12/09
 */
@FunctionalInterface
public interface TraceContextSource {

    /** 没有追踪实现时的来源，总是返回空上下文。 */
    TraceContextSource NONE = () -> TraceContext.NONE;

    /**
     * 当前追踪上下文。
     *
     * @return 追踪上下文，没有实现时为空上下文
     */
    TraceContext current();
}
