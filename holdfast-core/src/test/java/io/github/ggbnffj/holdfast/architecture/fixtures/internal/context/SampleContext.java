package io.github.ggbnffj.holdfast.architecture.fixtures.internal.context;

import io.github.ggbnffj.holdfast.architecture.fixtures.internal.port.SamplePort;
import io.github.ggbnffj.holdfast.architecture.fixtures.internal.state.SampleState;

/**
 * 架构边界测试的自检样例：上下文层，只依赖 state 与 port，不依赖 governance，合规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class SampleContext {

    /**
     * 本层的名字，供其它样例向下访问时拼进结果。
     *
     * @return 名字
     */
    public static String name() {
        return "context";
    }

    /**
     * 向下访问的入口：把 state 与 port 两层样例的名字拼在一起，证明这一层只向下依赖。
     *
     * @return 被访问各层的名字
     */
    public static String[] downward() {
        return new String[] {SampleState.name(), SamplePort.name()};
    }
}
