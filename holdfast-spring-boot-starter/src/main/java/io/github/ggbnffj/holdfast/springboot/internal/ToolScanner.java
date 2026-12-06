package io.github.ggbnffj.holdfast.springboot.internal;

import io.github.ggbnffj.holdfast.AgentTool;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * 工具 Bean 扫描：找出类路径里带 AgentTool 方法的 Bean，交给内核生成工具描述。
 *
 * 职责说明：
 * 只负责发现与收集，不解释注解、不生成参数结构，也不执行任何工具；这些都由内核完成。
 * 对 CGLIB 代理取用户类来发现注解，实际交给内核的仍是 Spring 容器里的 Bean。
 *
 * 约束说明：
 * 属于 starter 内部，不在公开面上。扫描会实例化命中的 Bean，这与 Spring 的正常生命周期一致。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class ToolScanner {

    /**
     * 工具类，不允许实例化。
     */
    private ToolScanner() {
    }

    /**
     * 扫描容器里的工具 Bean。
     *
     * @param beanFactory Bean 工厂
     * @return 带工具方法的 Bean，按 Bean 名顺序
     */
    public static List<Object> scan(ConfigurableListableBeanFactory beanFactory) {
        Objects.requireNonNull(beanFactory, "Bean 工厂不能为空");
        List<Object> tools = new ArrayList<>();
        for (String name : beanFactory.getBeanDefinitionNames()) {
            Class<?> type;
            try {
                type = beanFactory.getType(name);
            } catch (BeansException exception) {
                continue;
            }
            if (type == null || !hasTool(type)) {
                continue;
            }
            tools.add(beanFactory.getBean(name));
        }
        return List.copyOf(tools);
    }

    /**
     * 类型上是否有带 AgentTool 的方法。
     *
     * @param type Bean 类型
     * @return 有工具方法时为 true
     */
    private static boolean hasTool(Class<?> type) {
        Class<?> userClass = ClassUtils.getUserClass(type);
        boolean[] found = {false};
        ReflectionUtils.doWithMethods(userClass, method -> {
            if (hasAnnotation(method)) {
                found[0] = true;
            }
        });
        return found[0];
    }

    /**
     * 方法上是否有 AgentTool 注解。
     *
     * @param method 方法
     * @return 有注解时为 true
     */
    private static boolean hasAnnotation(Method method) {
        return AnnotatedElementUtils.hasAnnotation(method, AgentTool.class);
    }
}
