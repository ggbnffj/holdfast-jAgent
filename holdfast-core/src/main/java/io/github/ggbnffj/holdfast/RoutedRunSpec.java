package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.routing.RequestSignal;

import java.util.Objects;

/**
 * 带场景信号的一次性运行请求：没有显式智能体键，由宿主注册的路由器选择。
 *
 * 职责说明：
 * 宿主只想按场景、规则或实验分流时用这个入口，把选择权交给 RequestRouter；路由器返回空或没有
 * 智能体键时内核拒绝受理，不猜。没有场景信号时仍用 RunSpec 的显式智能体键。
 *
 * 约束说明：
 * 场景信号、调用者与输入必填；请求标识与作用域可空，带了不能是空白；请求级执行计划沿用 PlanSpec，
 * 受理后钉住。属于公开面。
 *
 * @param callerRef 调用者标识
 * @param input     用户输入
 * @param requestId 请求标识，不带时为空
 * @param scopeRef  作用域引用，不带时为空
 * @param plan      请求级执行计划，不带时为空
 * @param signal    场景信号，不能为空
 * @author liushuo
 * @date 2026/12/09
 */
public record RoutedRunSpec(String callerRef, String input, String requestId, String scopeRef, PlanSpec plan,
        RequestSignal signal) {

    /** 调用者、输入或场景信号缺失时报告的原因。 */
    private static final String REQUIRED = "调用者、输入与场景信号都不能为空";

    /** 可选标识带了却是空白时报告的原因。 */
    private static final String BLANK = "请求标识与作用域不带时传空，带了不能是空白";

    /** 请求级计划与编排模式不匹配时报告的原因。 */
    private static final String PLAN_MODE_INVALID = "请求级执行计划不能是 ReAct 模式";

    /**
     * 校验必填项存在且非空白，可选标识与计划合法。
     */
    public RoutedRunSpec {
        Objects.requireNonNull(callerRef, REQUIRED);
        Objects.requireNonNull(input, REQUIRED);
        Objects.requireNonNull(signal, REQUIRED);
        if (callerRef.isBlank() || input.isBlank()) {
            throw new IllegalArgumentException(REQUIRED);
        }
        if (requestId != null && requestId.isBlank() || scopeRef != null && scopeRef.isBlank()) {
            throw new IllegalArgumentException(BLANK);
        }
        if (plan != null && plan.mode() == OrchestrationMode.REACT) {
            throw new IllegalArgumentException(PLAN_MODE_INVALID);
        }
    }
}
