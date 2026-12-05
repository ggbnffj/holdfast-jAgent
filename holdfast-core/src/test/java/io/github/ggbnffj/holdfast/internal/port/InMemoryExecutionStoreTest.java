package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.AbstractExecutionStoreContract;
import io.github.ggbnffj.holdfast.port.SessionId;
import org.junit.jupiter.api.BeforeEach;

import java.time.Duration;

/**
 * 内存执行存储跑存储契约。
 *
 * 测试接缝说明：
 * 契约要求的三样东西在这里是：一个以虚拟时钟计时的内存存储、拨动虚拟时钟、以及存储自带的只读探针。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class InMemoryExecutionStoreTest extends AbstractExecutionStoreContract {

    private final VirtualClock clock = new VirtualClock();

    private InMemoryExecutionStore store;

    @BeforeEach
    void createStore() {
        store = new InMemoryExecutionStore(clock);
    }

    @Override
    protected ExecutionStore store() {
        return store;
    }

    @Override
    protected void elapse(Duration duration) {
        clock.advance(duration);
    }

    @Override
    protected boolean executionRightHeld(SessionId sessionId) {
        return store.executionRightHeld(sessionId);
    }
}
