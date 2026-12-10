package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.AbstractPhase2StoreContract;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import org.junit.jupiter.api.BeforeEach;

/**
 * 内存执行存储跑二期新增能力的契约。
 *
 * 测试接缝说明：
 * 使用虚拟时钟的内存存储；契约本身不依赖时钟，所有时间都由用例显式给出。
 *
 * @author liushuo
 * @date 2026/12/08
 */
class InMemoryPhase2StoreContractTest extends AbstractPhase2StoreContract {

    private InMemoryExecutionStore store;

    @BeforeEach
    void createStore() {
        store = new InMemoryExecutionStore(new VirtualClock());
    }

    @Override
    protected ExecutionStore store() {
        return store;
    }
}
