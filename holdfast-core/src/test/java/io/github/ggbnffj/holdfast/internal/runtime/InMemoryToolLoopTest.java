package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.port.ExecutionStore;

/**
 * 只读工具回路在内存存储上的契约运行。
 *
 * 测试接缝说明：
 * 内存适配器不依赖外部系统，全部用例都可以快速跑完。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class InMemoryToolLoopTest extends AbstractToolLoopContract {

    /**
     * 用内存适配器作为存储。接口说明见工具回路契约。
     *
     * @param clock 内核的时钟
     * @return 内存执行存储
     */
    @Override
    protected ExecutionStore newStore(Clock clock) {
        return new InMemoryExecutionStore(clock);
    }
}
