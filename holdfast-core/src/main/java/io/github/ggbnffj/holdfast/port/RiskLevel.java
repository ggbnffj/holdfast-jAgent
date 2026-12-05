package io.github.ggbnffj.holdfast.port;

/**
 * 工具的风险等级：决定内核在派发前要不要额外把关。
 *
 * 职责说明：
 * 一期只有只读工具直接执行。写与敏感工具默认拒绝；显式免确认与人工确认机制由后续的台账与写策略实现。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public enum RiskLevel {

    /** 只读工具：重复执行没有副作用，直接执行。 */
    READ_ONLY,

    /** 写工具：会改变外部状态，一期默认拒绝。 */
    WRITE,

    /** 敏感工具：涉及权限、资金或隐私，一期默认拒绝。 */
    SENSITIVE
}
