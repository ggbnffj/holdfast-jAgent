package io.github.ggbnffj.holdfast.architecture.fixtures.internal.state;

import io.github.ggbnffj.holdfast.architecture.fixtures.internal.orchestration.SampleOrchestration;

/**
 * 架构边界测试的自检样例：状态层访问了在它之上的编排层，属于向上访问，故意违规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class UpwardReference {

    /**
     * 违规访问的入口：状态层直接调用了在它之上的编排层样例。
     *
     * @return orchestration 层样例的名字
     */
    public static String upward() {
        return SampleOrchestration.name();
    }
}
