package io.github.ggbnffj.holdfast;

import java.util.Objects;

/**
 * 任务规格：创建一个任务时要声明的业务目标、验收条件与作用域。
 *
 * 职责说明：
 * 任务与一个会话一一对应，承载业务目标、验收条件、调用者与作用域；执行仍由会话里的运行完成。
 * 作用域由宿主自行解释，内核只透传与过滤，不在内核里解释租户。
 *
 * @param agentKey  任务使用的智能体键，不能为空白
 * @param callerRef 调用者标识，不能为空白
 * @param goal      业务目标，不能为空白
 * @param acceptance 验收条件，不能为空白
 * @param scopeRef  作用域引用，可空；带了不能为空白
 * @author liushuo
 * @date 2026/12/08
 */
public record TaskSpec(String agentKey, String callerRef, String goal, String acceptance, String scopeRef) {

    /** 必填项缺失或为空白时报告的原因。 */
    private static final String REQUIRED = "智能体、调用者、目标与验收条件都不能为空白";

    /** 作用域带了却是空白时报告的原因。 */
    private static final String SCOPE_BLANK = "作用域引用不带时传空，带了不能是空白";

    /**
     * 校验必填项存在且不为空白，作用域可空但带了不能为空白。
     */
    public TaskSpec {
        Objects.requireNonNull(agentKey, REQUIRED);
        Objects.requireNonNull(callerRef, REQUIRED);
        Objects.requireNonNull(goal, REQUIRED);
        Objects.requireNonNull(acceptance, REQUIRED);
        if (agentKey.isBlank() || callerRef.isBlank() || goal.isBlank() || acceptance.isBlank()) {
            throw new IllegalArgumentException(REQUIRED);
        }
        if (scopeRef != null && scopeRef.isBlank()) {
            throw new IllegalArgumentException(SCOPE_BLANK);
        }
    }

    /**
     * 不带作用域的任务规格。
     *
     * @param agentKey   智能体键
     * @param callerRef  调用者标识
     * @param goal       业务目标
     * @param acceptance 验收条件
     * @return 任务规格
     */
    public static TaskSpec of(String agentKey, String callerRef, String goal, String acceptance) {
        return new TaskSpec(agentKey, callerRef, goal, acceptance, null);
    }
}
