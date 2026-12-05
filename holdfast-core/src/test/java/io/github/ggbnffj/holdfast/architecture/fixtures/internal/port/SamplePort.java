package io.github.ggbnffj.holdfast.architecture.fixtures.internal.port;

/**
 * 架构边界测试的自检样例：最底下的 port 层，不依赖任何内部层，合规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class SamplePort {

    /**
     * 本层的名字，供其它样例向下访问时拼进结果。
     *
     * @return 名字
     */
    public static String name() {
        return "port";
    }
}
