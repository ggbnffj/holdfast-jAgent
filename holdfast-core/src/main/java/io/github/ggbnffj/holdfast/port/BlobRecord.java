package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.Objects;

/**
 * 大对象记录：超过内联上限的工具结果正文。
 *
 * 职责说明：
 * 按内容哈希去重保存正文或外部存储引用，条目只保留引用、摘要与截断标记。读取时按哈希取回，缺失是明确错误。
 *
 * 约束说明：
 * 内容哈希必填并唯一，内容与存储引用至少有一个。字节数不能为负数。
 *
 * @param sha256      内容的 SHA-256 十六进制文本
 * @param contentType 内容类型
 * @param sizeBytes   字节数
 * @param content     内容正文，外置存储时为空
 * @param storageRef  外部存储引用，内联存储时为空
 * @param createdAt   创建时间
 * @author liushuo
 * @date 2026/12/08
 */
public record BlobRecord(String sha256, String contentType, long sizeBytes, String content, String storageRef,
        Instant createdAt) {

    /** 哈希为空白时报告的原因。 */
    private static final String HASH_BLANK = "内容哈希不能为空白";

    /** 字节数为负数时报告的原因。 */
    private static final String NEGATIVE = "大对象字节数不能为负数，实际是 ";

    /** 正文与引用都缺失时报告的原因。 */
    private static final String NO_CONTENT = "大对象必须至少提供内容或外部存储引用之一";

    /**
     * 校验各组成部分存在，正文与引用至少有一个。
     */
    public BlobRecord {
        Objects.requireNonNull(sha256, HASH_BLANK);
        Objects.requireNonNull(contentType, "内容类型不能为空");
        Objects.requireNonNull(createdAt, "创建时间不能为空");
        if (sha256.isBlank()) {
            throw new IllegalArgumentException(HASH_BLANK);
        }
        if (sizeBytes < 0L) {
            throw new IllegalArgumentException(NEGATIVE + sizeBytes);
        }
        if (content == null && storageRef == null) {
            throw new IllegalArgumentException(NO_CONTENT);
        }
    }
}
