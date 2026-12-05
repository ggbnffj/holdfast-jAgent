package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 配置快照哈希的值对象：一份智能体定义按内容算出的哈希。
 *
 * 职责说明：
 * 运行在受理时钉住它，之后配置怎么改都不影响进行中的运行；接管与回放时按它取回当时的配置快照。
 * 这里只承载哈希值，规范化与计算由内核完成。
 *
 * @param value 哈希的十六进制文本，不为空白
 * @author liushuo
 * @date 2026/12/05
 */
public record ConfigSnapshotHash(String value) {

    /** 哈希文本缺失或为空白时报告的原因。 */
    private static final String BLANK_MESSAGE = "配置快照哈希不能为空白";

    /**
     * 校验哈希文本存在且不为空白。
     */
    public ConfigSnapshotHash {
        Objects.requireNonNull(value, BLANK_MESSAGE);
        if (value.isBlank()) {
            throw new IllegalArgumentException(BLANK_MESSAGE);
        }
    }

    /**
     * 哈希文本本身，便于日志与排查信息使用。
     *
     * @return 哈希文本
     */
    @Override
    public String toString() {
        return value;
    }
}
