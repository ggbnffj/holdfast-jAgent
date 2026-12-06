package io.github.ggbnffj.holdfast.internal.orchestration;

import java.time.Duration;
import java.util.Objects;

/**
 * 一次模型调用的三种超时：首字、空闲与总时长。
 *
 * 职责说明：
 * 内核用单调时钟自己计量，HTTP 客户端自带的超时只作兜底。初始值取设计里的 30 秒、60 秒与 300 秒，
 * 运行层按内核配置构造，测试可以传很短的时长。
 *
 * 约束说明：
 * 三个时长都必须是正数。属于内核内部，不在公开面上。
 *
 * @param firstToken 首字超时
 * @param idle       空闲超时，从一个片段到下一个片段
 * @param total      总超时，从发起调用到结束
 * @author liushuo
 * @date 2026/12/06
 */
public record ModelCallLimits(Duration firstToken, Duration idle, Duration total) {

    /** 首字超时的默认值。 */
    public static final Duration DEFAULT_FIRST_TOKEN = Duration.ofSeconds(30);

    /** 空闲超时的默认值。 */
    public static final Duration DEFAULT_IDLE = Duration.ofSeconds(60);

    /** 总超时的默认值。 */
    public static final Duration DEFAULT_TOTAL = Duration.ofSeconds(300);

    /** 默认的三种超时。 */
    public static final ModelCallLimits DEFAULT = new ModelCallLimits(DEFAULT_FIRST_TOKEN, DEFAULT_IDLE,
            DEFAULT_TOTAL);

    /** 超时不是正数时报告的原因。 */
    private static final String POSITIVE = "模型调用的三种超时都必须是正数";

    /**
     * 校验三个时长都是正数。
     */
    public ModelCallLimits {
        Objects.requireNonNull(firstToken, POSITIVE);
        Objects.requireNonNull(idle, POSITIVE);
        Objects.requireNonNull(total, POSITIVE);
        if (firstToken.isZero() || firstToken.isNegative() || idle.isZero() || idle.isNegative()
                || total.isZero() || total.isNegative()) {
            throw new IllegalArgumentException(POSITIVE);
        }
    }
}
