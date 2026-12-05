package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 模型可见的工具描述：名称、说明与参数结构。
 *
 * 职责说明：
 * 由工具注解生成，随模型输入一起交给模型。参数结构是合法的 JSON Schema 文本，模型适配器原样放进请求。
 *
 * @param name           工具名
 * @param description    工具说明
 * @param parametersJson 参数结构，合法 JSON 文本
 * @author liushuo
 * @date 2026/12/06
 */
public record ToolSpec(String name, String description, String parametersJson) {

    /** 组成部分缺失时报告的原因。 */
    private static final String REQUIRED = "工具名、说明与参数结构都不能为空";

    /**
     * 校验三个组成部分存在且工具名非空白。
     */
    public ToolSpec {
        Objects.requireNonNull(name, REQUIRED);
        Objects.requireNonNull(description, REQUIRED);
        Objects.requireNonNull(parametersJson, REQUIRED);
        if (name.isBlank()) {
            throw new IllegalArgumentException(REQUIRED);
        }
    }
}
