package io.github.ggbnffj.holdfast.internal.runtime;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * 常规套件里的审批随机交错测试：固定迭代上限，失败消息带种子。
 *
 * 测试接缝说明：两个内核共享内存存储、提交记录器与虚拟时钟，随机批准、拒绝、取消、拨钟与实例切换；
 * 断言条目等于提交重放、序号连续、调用成对、写调用不被执行两次。更长的变体在慢测试类里。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Timeout(120L)
class ApprovalInterleavingTest {

    private static final int ITERATIONS = 8;

    @Test
    void shouldKeepApprovalInvariantsAcrossRandomInterleavings() {
        ApprovalInterleavingHarness.run(ITERATIONS);
    }
}
