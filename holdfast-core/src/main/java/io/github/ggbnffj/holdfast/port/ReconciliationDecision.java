package io.github.ggbnffj.holdfast.port;

/**
 * 对账裁决：人工对一次结果未知的写调用给出的结论。
 *
 * 职责说明：
 * 成功与失败都把人工结论作为工具结果注入后继运行，原调用不再执行；重试则沿用原调用的幂等键与调用标识，
 * 由后继运行重新执行一次。三种结论都写 reconciliation.decided 条目，并用稳定的代码落库。
 *
 * 约束说明：
 * 属于公开面，落库时用稳定的大写代码保存，回放与审计按它辨认结论。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public enum ReconciliationDecision {

    /** 人工确认原写调用已经生效，后续按成功继续。 */
    SUCCEEDED("SUCCEEDED"),

    /** 人工确认原写调用没有生效，后续按失败继续。 */
    FAILED("FAILED"),

    /** 人工要求重新执行原调用，沿用原幂等键与调用标识。 */
    RETRY("RETRY");

    /** 落库使用的稳定代码。 */
    private final String code;

    /**
     * 用稳定代码构造一个对账裁决。
     *
     * @param code 稳定代码
     */
    ReconciliationDecision(String code) {
        this.code = code;
    }

    /**
     * 裁决的稳定代码。
     *
     * @return 代码
     */
    public String code() {
        return code;
    }

    /**
     * 是否把人工结论作为工具结果注入后继运行、不再执行原调用。
     *
     * @return 成功或失败时为 true
     */
    public boolean injectsResult() {
        return this != RETRY;
    }

    /**
     * 按代码取裁决。
     *
     * @param code 稳定代码
     * @return 裁决
     * @throws IllegalArgumentException 没有这个代码
     */
    public static ReconciliationDecision fromCode(String code) {
        for (ReconciliationDecision decision : values()) {
            if (decision.code.equals(code)) {
                return decision;
            }
        }
        throw new IllegalArgumentException("没有这个对账裁决代码：" + code);
    }
}
