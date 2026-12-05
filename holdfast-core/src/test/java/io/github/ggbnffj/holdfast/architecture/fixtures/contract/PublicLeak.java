package io.github.ggbnffj.holdfast.architecture.fixtures.contract;

import io.github.ggbnffj.holdfast.architecture.fixtures.internal.state.SampleState;

/**
 * 架构边界测试的自检样例：internal 之外的公开类型依赖了 internal 包，故意违规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class PublicLeak {

    /**
     * 违规访问的入口：直接调用 internal 里 state 层的样例。
     *
     * @return state 层样例的名字
     */
    public static String leak() {
        return SampleState.name();
    }

    /**
     * 把违规访问包装成实例方法，让依赖同时出现在静态与实例两种调用形式里。
     *
     * @return 说明文字
     */
    public String describe() {
        return "public type depending on " + leak();
    }
}
