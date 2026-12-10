package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.AbstractQuotaStoreContract;
import io.github.ggbnffj.holdfast.port.QuotaStore;

/**
 * 内存配额存储的契约测试。
 *
 * 测试接缝说明：
 * 每个用例使用一个空的 InMemoryQuotaStore。
 *
 * @author liushuo
 * @date 2026/12/09
 */
class InMemoryQuotaStoreContractTest extends AbstractQuotaStoreContract {

    /**
     * 提供一个空的配额存储。
     *
     * @return 配额存储
     */
    @Override
    protected QuotaStore store() {
        return new InMemoryQuotaStore();
    }
}
