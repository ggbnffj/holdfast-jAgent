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
 * 内核从注解生成模型可见的工具描述与参数结构，并按风险等级与超时管理执行。方法必须在注册的 Bean 上公开可调用，
 * 参数用 ToolParam 描述，返回值可以是字符串或能经 JSON 编解码端口序列化的对象。
 *
 * 约束说明：
 * 名称在注册表里必须唯一且非空白；说明必填。同一个方法只能声明一次。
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
     * 单次调用超时，毫秒。不大于零表示使用全局配置。
     *
     * @return 超时毫秒数
     */
    long timeoutMillis() default -1L;
}
