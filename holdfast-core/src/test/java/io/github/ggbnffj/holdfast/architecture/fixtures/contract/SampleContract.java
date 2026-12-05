package io.github.ggbnffj.holdfast.architecture.fixtures.contract;

/**
 * 架构边界测试的自检样例：internal 之外的公开类型，只依赖 JDK，合规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class SampleContract {

    /**
     * 本层的名字，供其它样例向下访问时拼进结果。
     *
     * @return 名字
     */
    public static String name() {
        return "contract";
    }
}
