package io.github.ggbnffj.holdfast.architecture.fixtures.internal.governance;

import io.github.ggbnffj.holdfast.architecture.fixtures.internal.context.SampleContext;

/**
 * 架构边界测试的自检样例：治理层访问了同在编排层之下的 context，属于横向访问，故意违规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class LateralReference {

    /**
     * 违规访问的入口：治理层直接调用了 context 层的样例。
     *
     * @return context 层样例的名字
     */
    public static String lateral() {
        return SampleContext.name();
    }
}
