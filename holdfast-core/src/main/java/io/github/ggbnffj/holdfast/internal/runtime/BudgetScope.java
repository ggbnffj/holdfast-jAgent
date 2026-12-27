package io.github.ggbnffj.holdfast.internal.runtime;

/**
 * 预算耗尽的作用域：整次运行还是 DAG 的单个节点。
 *
 * 职责说明：
 * DAG 节点预算开启后，预算耗尽可能来自节点自身的上限，也可能来自整次运行的剩余额度。
 * 遥测与日志用这个作用域区分两者，节点标识只进入事件元数据与日志，不进入低基数指标属性。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上，只用于遥测与日志的元数据。
 *
 * @author liushuo
 * @date 2026/12/26
 */
public enum BudgetScope {

    /** 整次运行的预算耗尽。 */
    RUN("run"),

    /** DAG 节点的预算耗尽。 */
    NODE("node");

    /** 遥测里使用的稳定代码。 */
    private final String code;

    /**
     * 用稳定代码构造。
     *
     * @param code 稳定代码
     */
    BudgetScope(String code) {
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
