package io.github.ggbnffj.holdfast.internal.runtime;

/**
 * 预算闸：一次运行因为哪一道限制而结束。
 *
 * 职责说明：
 * 四道闸按运行计：回合数、工具调用数、token 与墙钟。预算耗尽时用这个枚举在遥测与日志里标明是哪一道，
 * 结束原因本身仍统一记为 BUDGET_EXHAUSTED。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上，只用于遥测与日志的元数据。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public enum BudgetGate {

    /** 回合数达到上限，不能开始下一回合。 */
    TURNS("turns"),

    /** 工具调用数达到上限，不能继续派发。 */
    TOOL_CALLS("tool_calls"),

    /** token 用量达到上限。 */
    TOKENS("tokens"),

    /** 墙钟时限到达。 */
    WALL_CLOCK("wall_clock");

    /** 遥测里使用的稳定代码。 */
    private final String code;

    /**
     * 用稳定代码构造。
     *
     * @param code 稳定代码
     */
    BudgetGate(String code) {
        this.code = code;
    }

    /**
     * 遥测里使用的稳定代码。
     *
     * @return 稳定代码
     */
    public String code() {
        return code;
    }
}
