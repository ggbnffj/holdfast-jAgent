package io.github.ggbnffj.holdfast.architecture.fixtures.internal.state;

import io.github.ggbnffj.holdfast.architecture.fixtures.internal.port.SamplePort;

/**
 * 架构边界测试的自检样例：状态层，只向下访问 port，合规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class SampleState {

    /**
     * 本层的名字，供其它样例向下访问时拼进结果。
     *
     * @return 名字
     */
    public static String name() {
        return "state";
    }

    /**
     * 向下访问的入口：调用 port 层的样例，证明这一层只依赖 port。
     *
     * @return port 层样例的名字
     */
    public static String downward() {
        return SamplePort.name();
    }
}
