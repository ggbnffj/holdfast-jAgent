package io.github.ggbnffj.holdfast.port;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 大对象存储的契约测试：写入、去重、读取、删除与超限拒绝。
 *
 * 测试接缝说明：
 * 子类提供一个空的大对象存储；内存与 JDBC 适配器跑同一套断言。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public abstract class AbstractBlobStoreContract {

    /**
     * 提供一个空的大对象存储。
     *
     * @return 大对象存储
     */
    protected abstract BlobStore store();

    @Test
    void shouldStoreDeduplicateAndDelete() {
        BlobStore store = store();
        String content = "工具结果的全文";

        BlobRecord first = store.put("text/plain", content);
        BlobRecord second = store.put("text/plain", content);

        assertThat(first.sha256()).isEqualTo(BlobStore.sha256(content));
        assertThat(first.sizeBytes()).isEqualTo(BlobStore.utf8Length(content));
        assertThat(second.sha256()).isEqualTo(first.sha256());
        assertThat(store.get(first.sha256())).isPresent();
        assertThat(store.delete(first.sha256())).isTrue();
        assertThat(store.get(first.sha256())).isEmpty();
    }

    @Test
    void shouldRejectContentAboveTheLimit() {
        BlobStore store = store();
        String oversized = "x".repeat(store.maxBytes() + 1);

        assertThatThrownBy(() -> store.put("text/plain", oversized))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldParseReferencesBackToHashes() {
        String hash = "a".repeat(64);
        String reference = BlobStore.reference(hash);

        assertThat(BlobStore.hashOf(reference)).contains(hash);
        assertThat(BlobStore.hashOf("not-a-reference")).isEmpty();
    }
}
