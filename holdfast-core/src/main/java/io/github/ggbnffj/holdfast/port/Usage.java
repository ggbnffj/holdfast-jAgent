package io.github.ggbnffj.holdfast.port;

/**
 * 用量的值对象：一次模型调用或一次运行消耗的 token 数。
 *
 * 职责说明：
 * 模型每次回复都带用量，运行把它们累加起来，写进助手条目、结束条目与最终结果。
 *
 * @param inputTokens  输入 token 数
 * @param outputTokens 输出 token 数
 * @author liushuo
 * @date 2026/12/05
 */
public record Usage(int inputTokens, int outputTokens) {

    /** 零用量，运行开始前的初值。 */
    public static final Usage NONE = new Usage(0, 0);

    /** token 数为负数时报告的原因。 */
    private static final String NEGATIVE = "token 数不能为负数";

    /**
     * 校验两个计数都不是负数。
     */
    public Usage {
        if (inputTokens < 0 || outputTokens < 0) {
            throw new IllegalArgumentException(NEGATIVE);
        }
    }

    /**
     * 累加另一次用量。
     *
     * @param other 另一次用量
     * @return 累加后的用量
     */
    public Usage plus(Usage other) {
        return new Usage(inputTokens + other.inputTokens, outputTokens + other.outputTokens);
    }
}
