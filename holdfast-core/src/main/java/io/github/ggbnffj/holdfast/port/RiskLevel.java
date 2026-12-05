package io.github.ggbnffj.holdfast.port;

/**
 * 工具的风险等级：决定内核在派发前要不要额外把关。
 *
 * 职责说明：
 * 一期只读工具直接执行。写与敏感工具默认需要人工确认，没有确认机制时在派发前拒绝；
 * 显式声明免确认的写工具在执行前必须先经放行提交。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public enum RiskLevel {

    /** 只读工具：重复执行没有副作用，直接执行。 */
    READ_ONLY,

    /** 写工具：会改变外部状态，默认需要确认。 */
    WRITE,

    /** 敏感工具：涉及权限、资金或隐私，默认需要确认。 */
    SENSITIVE
}
