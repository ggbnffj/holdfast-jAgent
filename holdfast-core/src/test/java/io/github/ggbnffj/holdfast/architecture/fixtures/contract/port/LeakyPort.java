package io.github.ggbnffj.holdfast.architecture.fixtures.contract.port;

import io.github.ggbnffj.holdfast.architecture.fixtures.contract.PublicLeak;

/**
 * 架构边界测试的自检样例：放在端口包里的类型依赖了另一个公开包，端口不是叶子，故意违规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class LeakyPort {

    /**
     * 违规访问的入口：端口包里的类型依赖了另一个公开包。
     *
     * @return 另一个公开类型的说明文字
     */
    public static String leak() {
        return new PublicLeak().describe();
    }
}
