package io.github.ggbnffj.holdfast;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 工具参数声明：描述方法参数在模型看到的参数结构里的名称、说明与是否必填。
 *
 * 职责说明：
 * 名称缺省时用 Java 参数名，所以宿主编译时要保留参数名（本仓库的编译配置已打开 -parameters）。
 * 说明进入模型可见的参数结构；必填参数缺失时调用按参数校验失败处理。
 *
 * 约束说明：
 * 只支持字符串、整数、小数与布尔这类标量参数；其他类型在注册工具时就被拒绝。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.PARAMETER)
public @interface ToolParam {

    /**
     * 参数的说明，给模型看。
     *
     * @return 参数说明
     */
    String value() default "";

    /**
     * 参数名，缺省时用 Java 参数名。
     *
     * @return 参数名
     */
    String name() default "";

    /**
     * 是否必填，默认必填。
     *
     * @return 必填时为 true
     */
    boolean required() default true;
}
