package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 模型输入里一个片段的来源：它来自哪个分区、由谁提供、占多少字符、是否被截断。
 *
 * 职责说明：
 * 模型输入按分区装配，每个片段都记一条来源。宿主可以据此向用户解释模型为什么知道某件事，
 * 遥测也只使用这里的元数据，不记录片段正文。
 *
 * @param partition 分区代码，例如 system、persona、business_snapshot、summary、recent_entries
 * @param source    来源说明，例如内核系统指令、智能体配置快照、摘要条目、会话条目
 * @param chars     这个片段进入模型输入的字符数
 * @param truncated 这个片段是否因为预算被截断
 * @author liushuo
 * @date 2026/12/06
 */
public record ContextSource(String partition, String source, int chars, boolean truncated) {

    /** 分区代码或来源说明缺失时报告的原因。 */
    private static final String REQUIRED = "分区代码与来源说明都不能为空";

    /** 字符数为负数时报告的原因。 */
    private static final String CHARS_NEGATIVE = "片段字符数不能是负数，实际是 ";

    /**
     * 校验分区代码与来源说明存在，字符数非负。
     */
    public ContextSource {
        Objects.requireNonNull(partition, REQUIRED);
        Objects.requireNonNull(source, REQUIRED);
        if (partition.isBlank() || source.isBlank()) {
            throw new IllegalArgumentException(REQUIRED);
        }
        if (chars < 0) {
            throw new IllegalArgumentException(CHARS_NEGATIVE + chars);
        }
    }
}
