package io.github.ggbnffj.holdfast.springboot.internal;

import io.github.ggbnffj.holdfast.port.TraceContext;
import io.github.ggbnffj.holdfast.port.TraceContextSource;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 追踪桥接的动态读取契约：每次 current() 都重新读取当前跨度，而不是复用创建时的那个。
 *
 * 测试接缝说明：
 * 测试 classpath 没有 Micrometer Tracing，所以直接用反射方法句柄包一个可切换跨度的假追踪器，
 * 验证 AdapterFactory 的动态读取逻辑；真实装配仍按类名反射桥接，没有引入编译期依赖。
 *
 * @author liushuo
 * @date 2026/12/10
 */
class AdapterFactoryTraceSourceTest {

    @Test
    void shouldReadTheCurrentSpanOnEveryCall() throws Exception {
        FakeTracer tracer = new FakeTracer();
        TraceContextSource source = source(tracer);

        tracer.current(new FakeSpan(new FakeSpanContext("trace-1", "span-1")));
        TraceContext first = source.current();
        tracer.current(new FakeSpan(new FakeSpanContext("trace-2", "span-2")));
        TraceContext second = source.current();

        assertThat(first.traceId()).isEqualTo("trace-1");
        assertThat(first.spanId()).isEqualTo("span-1");
        assertThat(second.traceId()).isEqualTo("trace-2");
        assertThat(second.spanId()).isEqualTo("span-2");
    }

    @Test
    void shouldDegradeToEmptyWhenThereIsNoCurrentSpan() throws Exception {
        FakeTracer tracer = new FakeTracer();
        TraceContextSource source = source(tracer);

        assertThat(source.current()).isEqualTo(TraceContext.NONE);
    }

    @Test
    void shouldDegradeToEmptyWhenTheSpanFails() throws Exception {
        FakeTracer tracer = new FakeTracer();
        tracer.current(new FakeSpan(null));
        TraceContextSource source = source(tracer);

        assertThat(source.current()).isEqualTo(TraceContext.NONE);
    }

    /**
     * 用假追踪器的方法句柄构造动态追踪来源。
     *
     * @param tracer 假追踪器
     * @return 追踪上下文来源
     * @throws NoSuchMethodException 方法签名不匹配
     */
    private static TraceContextSource source(FakeTracer tracer) throws NoSuchMethodException {
        Method currentSpan = FakeTracer.class.getMethod("currentSpan");
        Method spanContext = FakeSpan.class.getMethod("context");
        Method traceId = FakeSpanContext.class.getMethod("traceId");
        Method spanId = FakeSpanContext.class.getMethod("spanId");
        return AdapterFactory.dynamicTraceSource(tracer, currentSpan, spanContext, traceId, spanId);
    }

    /**
     * 可以切换当前跨度的假追踪器。
     */
    static final class FakeTracer {

        /** 当前跨度。 */
        private FakeSpan span;

        /**
         * 读当前跨度。
         *
         * @return 当前跨度
         */
        public FakeSpan currentSpan() {
            return span;
        }

        /**
         * 切换当前跨度。
         *
         * @param next 下一个跨度
         */
        void current(FakeSpan next) {
            this.span = next;
        }
    }

    /**
     * 假跨度：返回跨度上下文；上下文为空时模拟桥接失败。
     */
    static final class FakeSpan {

        /** 跨度上下文。 */
        private final FakeSpanContext context;

        /**
         * 用上下文构造。
         *
         * @param context 跨度上下文
         */
        FakeSpan(FakeSpanContext context) {
            this.context = context;
        }

        /**
         * 读跨度上下文。
         *
         * @return 跨度上下文
         */
        public FakeSpanContext context() {
            if (context == null) {
                throw new IllegalStateException("模拟的跨度上下文缺失");
            }
            return context;
        }
    }

    /**
     * 假跨度上下文：承载两个标识。
     *
     * @param traceId 追踪标识
     * @param spanId  跨度标识
     */
    record FakeSpanContext(String traceId, String spanId) {
    }
}
