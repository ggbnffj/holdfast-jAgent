package io.github.ggbnffj.holdfast.internal.runtime;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * 常规套件里的随机交错测试：固定迭代上限，失败消息带种子。
 *
 * 测试接缝说明：两个内核共享内存存储与虚拟时钟，随机受理、取消、巡检、拨钟与提交故障；
 * 断言存储等于提交重放、序号连续、工具配对与持有者唯一。更长迭代的变体在慢测试类里。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@Timeout(120L)
class RandomizedInterleavingTest {

    private static final int ITERATIONS = 15;

    @Test
    void shouldKeepInvariantsAcrossRandomInterleavings() {
        RandomizedInterleavingHarness.run(ITERATIONS);
    }
}
