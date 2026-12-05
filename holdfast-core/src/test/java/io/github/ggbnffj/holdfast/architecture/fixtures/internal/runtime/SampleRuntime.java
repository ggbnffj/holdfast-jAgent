package io.github.ggbnffj.holdfast.architecture.fixtures.internal.runtime;

import io.github.ggbnffj.holdfast.architecture.fixtures.internal.context.SampleContext;
import io.github.ggbnffj.holdfast.architecture.fixtures.internal.orchestration.SampleOrchestration;
import io.github.ggbnffj.holdfast.architecture.fixtures.internal.port.SamplePort;
import io.github.ggbnffj.holdfast.architecture.fixtures.internal.state.SampleState;

/**
 * 架构边界测试的自检样例：最上层的 runtime 包，只向下访问其余各层，合规。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class SampleRuntime {

    /**
     * 向下访问的入口：把其余四层样例的名字拼在一起，证明 runtime 可以访问全部内部层。
     *
     * @return 被访问各层的名字
     */
    public static String[] downward() {
        return new String[] {SampleState.name(), SamplePort.name(), SampleContext.name(), SampleOrchestration.name()};
    }
}
