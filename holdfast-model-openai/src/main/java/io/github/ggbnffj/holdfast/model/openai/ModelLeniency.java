package io.github.ggbnffj.holdfast.model.openai;

/**
 * 流式解析的宽容种类：每做一次宽容，适配器报告一条对应的计数事件。
 *
 * 职责说明：
 * 枚举项是低基数维度，遥测票把它接到指标上，就能看出某个网关有多少不合规之处。
 * 宽容不等于静默忽略：缺字段按这里声明的默认值补齐，不认识的事件跳过，但都会留下计数。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public enum ModelLeniency {

    /** 不认识的事件或结构，已忽略。 */
    UNKNOWN_EVENT,

    /** 响应没有带用量，按零用量处理。 */
    MISSING_USAGE,

    /** 整条流都没有出现结束原因字段，按正常结束处理。 */
    MISSING_FINISH_REASON,

    /** 结束原因不是已知取值，归为未知。 */
    UNKNOWN_FINISH_REASON,

    /** 响应内容类型不是事件流，仍按事件流尝试解析。 */
    UNEXPECTED_CONTENT_TYPE,

    /** 工具调用增量缺少下标，按到达顺序补一个。 */
    MISSING_TOOL_INDEX,

    /** 工具调用增量缺少调用标识，按顺序补一个。 */
    MISSING_TOOL_ID,

    /** 工具调用缺少名称或参数，缺名称的调用丢弃，缺参数补空对象。 */
    INCOMPLETE_TOOL_CALL
}
