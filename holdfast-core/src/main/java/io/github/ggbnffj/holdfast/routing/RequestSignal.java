package io.github.ggbnffj.holdfast.routing;

import java.util.Map;
import java.util.Objects;

/**
 * 场景信号：宿主随请求传入的路由依据，内核只透传，不解释它的含义。
 *
 * 职责说明：
 * 场景名与一组字符串属性由宿主定义，例如「客服」「代码审查」或渠道、产品线。内核不内置任何业务场景，
 * 也不做自然语言意图分类；宿主可以自己实现分类，再把结果作为信号传进来。
 *
 * 约束说明：
 * 场景名必填且非空白；属性可为空，构造时冻结成不可变副本。属于公开面。
 *
 * @param name       场景名，不能为空白
 * @param attributes 场景属性，可为空
 * @author liushuo
 * @date 2026/12/09
 */
public record RequestSignal(String name, Map<String, String> attributes) {

    /** 场景名缺失或为空白时报告的原因。 */
    private static final String NAME_REQUIRED = "场景名不能为空白";

    /**
     * 校验场景名存在且非空白，冻结属性映射。
     */
    public RequestSignal {
        Objects.requireNonNull(name, NAME_REQUIRED);
        if (name.isBlank()) {
            throw new IllegalArgumentException(NAME_REQUIRED);
        }
        attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
    }

    /**
     * 不带属性的场景信号。
     *
     * @param name 场景名
     */
    public RequestSignal(String name) {
        this(name, Map.of());
    }
}
