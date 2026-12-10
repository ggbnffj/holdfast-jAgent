package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.BlobRecord;
import io.github.ggbnffj.holdfast.port.BlobStore;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * 大对象的测试内存适配器：按 SHA-256 去重，与 JDBC 适配器同契约。
 *
 * 职责说明：
 * 在内存里保存正文、内容类型与字节数，超过上限时拒绝写入。读取与删除按哈希完成。
 *
 * 约束说明：
 * 只用于测试，不在公开面上。实现线程安全；不模拟外部存储引用。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class InMemoryBlobStore implements BlobStore {

    /** 内容类型。 */
    private static final String CONTENT_TYPE = "text/plain";

    /** 已保存的大对象。 */
    private final Map<String, BlobRecord> blobs = new LinkedHashMap<>();

    /** 单条上限。 */
    private final int maxBytes;

    /**
     * 用单条上限构造。
     *
     * @param maxBytes 字节上限
     */
    public InMemoryBlobStore(int maxBytes) {
        if (maxBytes < 1) {
            throw new IllegalArgumentException("大对象上限必须为正数");
        }
        this.maxBytes = maxBytes;
    }

    /**
     * 保存一段文本，按 SHA-256 去重。
     *
     * @param contentType 内容类型
     * @param content     正文
     * @return 已保存的大对象
     */
    @Override
    public synchronized BlobRecord put(String contentType, String content) {
        Objects.requireNonNull(content, "大对象正文不能为空");
        int bytes = BlobStore.utf8Length(content);
        if (bytes > maxBytes) {
            throw new IllegalArgumentException("大对象超过上限 " + maxBytes + " 字节，实际是 " + bytes);
        }
        String sha256 = BlobStore.sha256(content);
        BlobRecord existing = blobs.get(sha256);
        if (existing != null) {
            return existing;
        }
        BlobRecord record = new BlobRecord(sha256, contentType == null || contentType.isBlank()
                ? CONTENT_TYPE : contentType, bytes, content, null, Instant.EPOCH);
        blobs.put(sha256, record);
        return record;
    }

    /**
     * 按内容哈希读大对象。
     *
     * @param sha256 内容哈希
     * @return 大对象记录
     */
    @Override
    public synchronized Optional<BlobRecord> get(String sha256) {
        return Optional.ofNullable(blobs.get(sha256));
    }

    /**
     * 按内容哈希删除大对象。
     *
     * @param sha256 内容哈希
     * @return 删除了一行时为 true
     */
    @Override
    public synchronized boolean delete(String sha256) {
        return blobs.remove(sha256) != null;
    }

    /**
     * 单条上限。
     *
     * @return 字节上限
     */
    @Override
    public int maxBytes() {
        return maxBytes;
    }
}
