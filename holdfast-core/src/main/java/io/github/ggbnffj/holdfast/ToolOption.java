package io.github.ggbnffj.holdfast;

/**
 * 工具属性的三态开关：默认按风险等级取，或显式开启、关闭。
 *
 * 职责说明：
 * 注解里的布尔属性需要区分「没有声明」与「显式声明为否」，因为默认值随风险等级变化。
 * 幂等与重放安全的默认值是只读工具为是、写与敏感工具为否；是否需要确认的默认值相反。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public enum ToolOption {

    /** 没有声明，按风险等级对应的默认值取。 */
    DEFAULT,

    /** 显式开启。 */
    ENABLED,

    /** 显式关闭。 */
    DISABLED
}
