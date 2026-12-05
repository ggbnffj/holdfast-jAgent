package io.github.ggbnffj.holdfast.port;

import java.util.Objects;
import java.util.UUID;

/**
 * 持有者令牌的值对象：当前握有会话执行权的运行实例的身份凭据。
 *
 * 职责说明：
 * 获取执行权时写入会话行，之后每一次过闸提交都带着它。令牌不匹配的提交影响行数为 0，
 * 整批写入作废，所以被接管取代的旧持有者无论何时醒来都写不进去。
 *
 * @param value 令牌内容，不为空白
 * @author liushuo
 * @date 2026/12/05
 */
public record HolderToken(String value) {

    /** 令牌内容缺失或为空白时报告的原因。 */
    private static final String BLANK_MESSAGE = "持有者令牌不能为空白";

    /**
     * 校验令牌内容存在且不为空白。
     */
    public HolderToken {
        Objects.requireNonNull(value, BLANK_MESSAGE);
        if (value.isBlank()) {
            throw new IllegalArgumentException(BLANK_MESSAGE);
        }
    }

    /**
     * 签发一枚新的持有者令牌，内容取自随机生成的 UUID，每次都不同。
     *
     * @return 新令牌
     */
    public static HolderToken issue() {
        return new HolderToken(UUID.randomUUID().toString());
    }

    /**
     * 令牌内容本身，便于日志与排查信息使用。
     *
     * @return 令牌内容
     */
    @Override
    public String toString() {
        return value;
    }
}
