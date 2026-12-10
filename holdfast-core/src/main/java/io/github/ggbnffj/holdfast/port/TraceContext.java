package io.github.ggbnffj.holdfast.port;

import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 追踪上下文：一次运行尝试关联的 traceId 与 spanId。
 *
 * 职责说明：
 * 追踪上下文只承载两个低基数标识，随遥测事件与运行尝试传递。starter 可以从 Micrometer Tracing 或 OpenTelemetry
 * 读取当前跨度；没有桥接时由内核生成一对随机标识，至少保证同一次尝试内的事件可以关联。
 *
 * 约束说明：
 * 两个标识都不为空字符串，可以是空值表示没有追踪。标识只进跨度与遥测元数据，不作为指标属性。
 *
 * @param traceId 追踪标识
 * @param spanId  跨度标识
 * @author liushuo
 * @date 2026/12/09
 */
public record TraceContext(String traceId, String spanId) {

    /** 没有追踪时的占位。 */
    public static final TraceContext NONE = new TraceContext("", "");

    /** 一个跟踪标识的十六进制长度。 */
    private static final int TRACE_LENGTH = 16;

    /** 一个跨度标识的十六进制长度。 */
    private static final int SPAN_LENGTH = 8;

    /**
     * 校验两个标识存在。
     */
    public TraceContext {
        Objects.requireNonNull(traceId, "追踪标识不能为空");
        Objects.requireNonNull(spanId, "跨度标识不能为空");
    }

    /**
     * 是否带有追踪标识。
     *
     * @return 追踪标识非空时为 true
     */
    public boolean present() {
        return !traceId.isEmpty();
    }

    /**
     * 生成一对随机标识，供没有桥接时关联同一次尝试内的事件。
     *
     * @return 追踪上下文
     */
    public static TraceContext generated() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        return new TraceContext(hex(random.nextLong(), TRACE_LENGTH), hex(random.nextLong(), SPAN_LENGTH));
    }

    /**
     * 把长整型末尾若干位格式化成十六进制文本。
     *
     * @param value  长整型
     * @param length 十六进制长度
     * @return 十六进制文本
     */
    private static String hex(long value, int length) {
        String text = Long.toHexString(value);
        StringBuilder padded = new StringBuilder(length);
        for (int index = text.length(); index < length; index++) {
            padded.append('0');
        }
        padded.append(text);
        return padded.substring(padded.length() - length);
    }
}
