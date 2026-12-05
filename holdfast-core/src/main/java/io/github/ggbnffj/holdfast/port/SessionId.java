package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 会话标识的值对象。
 *
 * 职责说明：
 * 包一层文本，避免与运行标识、调用者标识这些同样是字符串的量混用。标识由执行存储分配，
 * 内核与宿主只透传，不解释内容。
 *
 * @param value 标识文本，不为空白
 * @author liushuo
 * @date 2026/12/05
 */
public record SessionId(String value) {

    /** 标识文本缺失或为空白时报告的原因。 */
    private static final String BLANK_MESSAGE = "会话标识不能为空白";

    /**
     * 校验标识文本存在且不为空白。
     */
    public SessionId {
        Objects.requireNonNull(value, BLANK_MESSAGE);
        if (value.isBlank()) {
            throw new IllegalArgumentException(BLANK_MESSAGE);
        }
    }

    /**
     * 标识文本本身，便于阅读与拼接事件标识。
     *
     * @return 标识文本
     */
    @Override
    public String toString() {
        return value;
    }
}
