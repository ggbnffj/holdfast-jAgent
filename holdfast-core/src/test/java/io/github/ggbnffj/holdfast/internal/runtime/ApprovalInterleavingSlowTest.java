package io.github.ggbnffj.holdfast.internal.runtime;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * 慢测试套件里的审批随机交错测试：更长迭代，用于压出低频交错。
 *
 * 测试接缝说明：与常规套件共用驱动器，只增加迭代数；带 slow 标签，CI 可按标签分流。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Tag("slow")
@Timeout(300L)
class ApprovalInterleavingSlowTest {

    private static final int ITERATIONS = 30;

    @Test
    void shouldKeepApprovalInvariantsUnderLongerInterleavings() {
        ApprovalInterleavingHarness.run(ITERATIONS);
    }
}
