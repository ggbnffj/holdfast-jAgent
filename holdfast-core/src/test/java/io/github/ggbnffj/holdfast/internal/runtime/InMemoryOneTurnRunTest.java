package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.port.ExecutionStore;

/**
 * 内核骨架在内存存储上跑一问一答的端到端契约。
 *
 * 测试接缝说明：
 * 契约的用例全部继承自 AbstractOneTurnRunContract，这里只负责提供存储。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class InMemoryOneTurnRunTest extends AbstractOneTurnRunContract {

    @Override
    protected ExecutionStore newStore(Clock clock) {
        return new InMemoryExecutionStore(clock);
    }
}
