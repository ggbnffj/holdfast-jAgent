package io.github.ggbnffj.holdfast.store.jdbc;

import io.github.ggbnffj.holdfast.port.BlobRecord;
import io.github.ggbnffj.holdfast.port.BlobStore;
import io.github.ggbnffj.holdfast.port.ExecutionStore;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * 大对象的 JDBC 适配器：把 agent_blob 表包装成大对象端口。
 *
 * 职责说明：
 * 写入按 SHA-256 去重，正文与外部引用都交给执行存储保存；读取与删除直接委托。超过单条上限时拒绝写入。
 * 表结构由二期模式脚本创建，适配器不另建表。
 *
 * 约束说明：
 * 执行存储不能为空；上限必须为正数。存储错误由执行存储抛出的运行时异常向上传递。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class JdbcBlobStore implements BlobStore {

    /** 默认上限，与工具结果内联上限一致。 */
    private static final int DEFAULT_MAX_BYTES = 256 * 1024;

    /** 内容类型。 */
    private static final String CONTENT_TYPE = "text/plain";

    /** 执行存储。 */
    private final ExecutionStore store;

    /** 单条上限。 */
    private final int maxBytes;

    /**
     * 用执行存储与上限构造。
     *
     * @param store    执行存储
     * @param maxBytes 单条上限，非正数时取默认的 256 KB
     */
    public JdbcBlobStore(ExecutionStore store, int maxBytes) {
        this.store = Objects.requireNonNull(store, "执行存储不能为空");
        this.maxBytes = maxBytes > 0 ? maxBytes : DEFAULT_MAX_BYTES;
    }

    /**
     * 保存一段文本，按 SHA-256 去重。
     *
     * @param contentType 内容类型
     * @param content     正文
     * @return 已保存的大对象记录
     * @throws IllegalArgumentException 内容超过上限
     */
    @Override
    public BlobRecord put(String contentType, String content) {
        Objects.requireNonNull(content, "大对象正文不能为空");
        int bytes = BlobStore.utf8Length(content);
        if (bytes > maxBytes) {
            throw new IllegalArgumentException("大对象超过上限 " + maxBytes + " 字节，实际是 " + bytes);
        }
        String sha256 = BlobStore.sha256(content);
        BlobRecord record = new BlobRecord(sha256, contentType == null || contentType.isBlank()
                ? CONTENT_TYPE : contentType, bytes, content, null, Instant.now());
        store.saveBlob(record);
        return store.blob(sha256).orElse(record);
    }

    /**
     * 按内容哈希读大对象。
     *
     * @param sha256 内容哈希
     * @return 大对象记录，不存在时为空
     */
    @Override
    public Optional<BlobRecord> get(String sha256) {
        return store.blob(sha256);
    }

    /**
     * 按内容哈希删除大对象。
     *
     * @param sha256 内容哈希
     * @return 删除了一行时为 true
     */
    @Override
    public boolean delete(String sha256) {
        return store.deleteBlob(sha256);
    }

    /**
     * 单条大对象的字节上限。
     *
     * @return 字节上限
     */
    @Override
    public int maxBytes() {
        return maxBytes;
    }
}
