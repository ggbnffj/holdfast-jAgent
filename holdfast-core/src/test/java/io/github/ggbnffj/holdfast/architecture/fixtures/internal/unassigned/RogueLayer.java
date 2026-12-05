package io.github.ggbnffj.holdfast.architecture.fixtures.internal.unassigned;

/**
 * 架构边界测试的自检样例：internal 下分层图里没有的包，故意违规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class RogueLayer {

    /**
     * 本层的名字。这个包不在分层图里，规则应该报出它无层可归。
     *
     * @return 名字
     */
    public static String name() {
        return "unassigned";
    }
}
