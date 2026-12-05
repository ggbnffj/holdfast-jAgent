package io.github.ggbnffj.holdfast;

import java.time.Duration;
import java.util.Objects;

/**
 * 预算：限制一次运行总工作量的四道闸。
 *
 * 职责说明：
 * 轮次上限、工具调用上限、token 预算与墙钟时限。预算按运行计：挂起后恢复仍是同一个运行，预算不重置；
 * 跟进开的是新运行，预算重新计。
 *
 * @param maxTurns     回合数上限
 * @param maxToolCalls 工具调用数上限
 * @param maxTokens    输入加输出的 token 上限
 * @param maxWallClock 墙钟时限
 * @author liushuo
 * @date 2026/12/05
 */
public record Budget(int maxTurns, int maxToolCalls, long maxTokens, Duration maxWallClock) {

    /** 回合数与工具调用数的最小值，一次都不许跑的预算没有意义。 */
    private static final int MIN_COUNT = 1;

    /** token 预算的最小值。 */
    private static final long MIN_TOKENS = 1L;

    /** 预算里有某一项不是正数时报告的原因。 */
    private static final String NOT_POSITIVE = "预算的各项必须为正数";

    /** 墙钟时限缺失时报告的原因。 */
    private static final String WALL_CLOCK_REQUIRED = "墙钟时限不能为空";

    /**
     * 校验四项都是正数，墙钟时限存在且为正。
     */
    public Budget {
        if (maxTurns < MIN_COUNT || maxToolCalls < MIN_COUNT || maxTokens < MIN_TOKENS) {
            throw new IllegalArgumentException(NOT_POSITIVE);
        }
        Objects.requireNonNull(maxWallClock, WALL_CLOCK_REQUIRED);
        if (maxWallClock.isZero() || maxWallClock.isNegative()) {
            throw new IllegalArgumentException(NOT_POSITIVE);
        }
    }
}
