package io.github.ggbnffj.holdfast.architecture.fixtures.internal.orchestration;

import io.github.ggbnffj.holdfast.architecture.fixtures.internal.context.SampleContext;
import io.github.ggbnffj.holdfast.architecture.fixtures.internal.port.SamplePort;
import io.github.ggbnffj.holdfast.architecture.fixtures.internal.state.SampleState;

/**
 * 架构边界测试的自检样例：编排层，只向下访问 context、state 与 port，合规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class SampleOrchestration {

    /**
     * 本层的名字，供其它样例向下访问时拼进结果。
     *
     * @return 名字
     */
    public static String name() {
        return "orchestration";
    }

    /**
     * 向下访问的入口：把 context、state 与 port 三层样例的名字拼在一起，证明这一层只向下依赖。
     *
     * @return 被访问各层的名字
     */
    public static String[] downward() {
        return new String[] {SampleState.name(), SamplePort.name(), SampleContext.name()};
    }
}
