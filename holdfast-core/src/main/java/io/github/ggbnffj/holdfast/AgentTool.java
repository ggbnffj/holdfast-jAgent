package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.RiskLevel;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 工具声明：加在业务方法上，方法就成为智能体可调用的工具。
 *
 * 职责说明：
 * 内核从注解生成模型可见的工具描述与参数结构，并按风险等级、确认策略、幂等与重放安全属性管理执行。
 * 方法必须在注册的 Bean 上公开可调用，参数用 ToolParam 描述，返回值可以是字符串或能经 JSON 编解码端口序列化的对象。
 *
 * 约束说明：
 * 名称在注册表里必须唯一且非空白；说明必填。同一个方法只能声明一次。
 * 幂等、重放安全与是否需要确认是随风险等级取默认值的三态开关：只读工具默认可幂等、可重放、免确认，
 * 写与敏感工具默认不可幂等、不可重放、需要确认。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface AgentTool {

    /**
     * 模型看到的工具名，在注册表里唯一。
     *
     * @return 工具名
     */
    String name();

    /**
     * 模型看到的工具说明。
     *
     * @return 工具说明
     */
    String description();

    /**
     * 风险等级，默认只读。
     *
     * @return 风险等级
     */
    RiskLevel riskLevel() default RiskLevel.READ_ONLY;

    /**
     * 相同幂等键重复调用是否安全；默认只读为是，写与敏感为否。
     *
     * @return 三态开关
     */
    ToolOption idempotent() default ToolOption.DEFAULT;

    /**
     * 结果未知时能否重放；默认只读为是，写与敏感为否。
     *
     * @return 三态开关
     */
    ToolOption replaySafe() default ToolOption.DEFAULT;

    /**
     * 是否需要人工确认；默认只读为否，写与敏感为是。一期没有确认机制，需要确认的调用在派发时被拒绝。
     *
     * @return 三态开关
     */
    ToolOption requiresApproval() default ToolOption.DEFAULT;

    /**
     * 不可重放的写调用结果未知时如何处理，默认停下交人工。
     *
     * @return 结果未知处理方式
     */
    UnknownOutcome onUnknownOutcome() default UnknownOutcome.STOP_FOR_MANUAL;

    /**
     * 单次调用超时，毫秒。不大于零表示使用全局配置。
     *
     * @return 超时毫秒数
     */
    long timeoutMs() default -1L;

    /**
     * 执行方式，默认自动。显式顺序的只读工具会让同一批调用整批退化为顺序。
     *
     * @return 执行方式
     */
    ToolExecutionMode executionMode() default ToolExecutionMode.AUTO;
}
