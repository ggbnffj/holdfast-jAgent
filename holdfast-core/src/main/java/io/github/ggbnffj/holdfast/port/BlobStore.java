package io.github.ggbnffj.holdfast.port;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Optional;

/**
 * 大对象存储端口：工具结果溢出时的正式出口。
 *
 * 职责说明：
 * 按内容哈希去重保存正文，读取时按哈希取回。写入计算 SHA-256 与字节数，超过上限时拒绝；
 * 条目只保留引用、摘要与截断标记，全文不在模型输入里。引用失效是明确错误，不降级为静默截断。
 *
 * 约束说明：
 * 端口只依赖 JDK。实现必须线程安全；适配器无法完成读写时抛出运行时异常，由调用方决定是否退回截断。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public interface BlobStore {

    /** 引用前缀。 */
    String REFERENCE_PREFIX = "holdfast-blob:";

    /**
     * 保存一段文本，按 SHA-256 去重。
     *
     * @param contentType 内容类型
     * @param content     正文
     * @return 已保存的大对象记录，内容已经存在时返回已有记录
     * @throws IllegalArgumentException 内容超过上限
     */
    BlobRecord put(String contentType, String content);

    /**
     * 按内容哈希读大对象。
     *
     * @param sha256 内容哈希
     * @return 大对象记录，不存在时为空
     */
    Optional<BlobRecord> get(String sha256);

    /**
     * 按内容哈希删除大对象。
     *
     * @param sha256 内容哈希
     * @return 删除了一行时为 true
     */
    boolean delete(String sha256);

    /**
     * 单条大对象的字节上限。
     *
     * @return 字节上限
     */
    int maxBytes();

    /**
     * 计算文本的 SHA-256 十六进制摘要。
     *
     * @param content 正文
     * @return 十六进制摘要
     */
    static String sha256(String content) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(content.getBytes(StandardCharsets.UTF_8));
            StringBuilder text = new StringBuilder(hash.length * 2);
            for (byte value : hash) {
                text.append(String.format("%02x", value));
            }
            return text.toString();
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("JVM 不支持 SHA-256", exception);
        }
    }

    /**
     * 文本的 UTF-8 字节数。
     *
     * @param content 正文
     * @return 字节数
     */
    static int utf8Length(String content) {
        return content.getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * 生成一个引用文本。
     *
     * @param sha256 内容哈希
     * @return 引用文本
     */
    static String reference(String sha256) {
        return REFERENCE_PREFIX + sha256;
    }

    /**
     * 从引用文本里解析内容哈希。
     *
     * @param reference 引用文本
     * @return 内容哈希，引用不合法时为空
     */
    static Optional<String> hashOf(String reference) {
        if (reference == null || !reference.startsWith(REFERENCE_PREFIX)) {
            return Optional.empty();
        }
        String hash = reference.substring(REFERENCE_PREFIX.length());
        return hash.length() == 64 ? Optional.of(hash) : Optional.empty();
    }
}
