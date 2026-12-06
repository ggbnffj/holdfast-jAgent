package io.github.ggbnffj.holdfast.model.openai.internal;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * 密钥指纹：把密钥哈希之后只留最后几位，用于日志与遥测。
 *
 * 职责说明：
 * 同一个密钥得到同一个指纹，不同密钥的指纹不同；指纹本身不足以还原密钥。只用 JDK 自带的摘要算法，
 * 不引第三方库，也不缓存密钥。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。指纹位数固定为四位十六进制字符。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class KeyFingerprint {

    /** 摘要算法名。 */
    private static final String ALGORITHM = "SHA-256";

    /** 保留的十六进制位数。 */
    private static final int VISIBLE_DIGITS = 4;

    /** 十六进制格式化工具。 */
    private static final HexFormat HEX = HexFormat.of();

    /** 摘要算法不可用时记录的说明。 */
    private static final String ALGORITHM_MISSING = "当前 JDK 没有可用的摘要算法：";

    /**
     * 工具类，不允许实例化。
     */
    private KeyFingerprint() {
    }

    /**
     * 计算密钥指纹的最后四位。
     *
     * @param secret 密钥
     * @return 四位十六进制指纹
     */
    public static String of(String secret) {
        try {
            byte[] digest = MessageDigest.getInstance(ALGORITHM)
                    .digest(secret.getBytes(StandardCharsets.UTF_8));
            String hex = HEX.formatHex(digest);
            return hex.substring(hex.length() - VISIBLE_DIGITS);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException(ALGORITHM_MISSING + ALGORITHM, exception);
        }
    }
}
