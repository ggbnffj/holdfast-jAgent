package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.AbstractBlobStoreContract;
import io.github.ggbnffj.holdfast.port.BlobStore;

/**
 * 内存大对象存储的契约测试。
 *
 * 测试接缝说明：
 * 每个用例使用一个上限为 1 KB 的空存储。
 *
 * @author liushuo
 * @date 2026/12/09
 */
class InMemoryBlobStoreContractTest extends AbstractBlobStoreContract {

    /**
     * 提供一个空的大对象存储。
     *
     * @return 大对象存储
     */
    @Override
    protected BlobStore store() {
        return new InMemoryBlobStore(1024);
    }
}
