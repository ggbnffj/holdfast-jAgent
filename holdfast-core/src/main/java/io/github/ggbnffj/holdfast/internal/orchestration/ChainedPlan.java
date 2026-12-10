package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.ChainedDefinition;

import java.util.List;
import java.util.Objects;

/**
 * 链式执行计划：按阶段顺序消费内部执行计划，不执行任何阶段。
 *
 * 职责说明：
 * 由编译器产出的内部计划包一层，提供按名定位阶段、取下一阶段与校验跳过是否合法这几件只读能力。
 * 阶段内仍是有界 ReAct，本类不碰模型、工具、存储或治理。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。计划必须是 CHAINED 类型且至少有一个阶段，否则构造失败。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class ChainedPlan {

    /** 计划类型不是链式时报告的原因。 */
    private static final String KIND_REQUIRED = "链式执行计划的类型必须是 CHAINED";

    /** 计划没有阶段时报告的原因。 */
    private static final String STAGES_REQUIRED = "链式执行计划至少需要一个阶段";

    /** 阶段列表，按定义顺序。 */
    private final List<ExecutionPlan.StagePlan> stages;

    /**
     * 包住一份已经编译的链式执行计划。
     *
     * @param plan 链式执行计划
     */
    private ChainedPlan(ExecutionPlan plan) {
        if (plan.kind() != ExecutionPlan.Kind.CHAINED) {
            throw new IllegalArgumentException(KIND_REQUIRED);
        }
        if (plan.stages().isEmpty()) {
            throw new IllegalArgumentException(STAGES_REQUIRED);
        }
        this.stages = plan.stages();
    }

    /**
     * 由一份已经编译的链式执行计划构造。
     *
     * @param plan 链式执行计划
     * @return 链式计划
     */
    public static ChainedPlan from(ExecutionPlan plan) {
        return new ChainedPlan(Objects.requireNonNull(plan, "执行计划不能为空"));
    }

    /**
     * 编译一份链式定义并包成链式计划。
     *
     * @param definition 链式定义
     * @param references 可用的模型渠道与工具
     * @return 链式计划
     */
    public static ChainedPlan compile(ChainedDefinition definition, DefinitionReferences references) {
        return from(ExecutionPlanCompiler.compile(definition, references));
    }

    /**
     * 阶段数量。
     *
     * @return 阶段数量
     */
    public int size() {
        return stages.size();
    }

    /**
     * 按位置取阶段。
     *
     * @param index 位置，从 0 起
     * @return 阶段计划
     */
    public ExecutionPlan.StagePlan stage(int index) {
        return stages.get(index);
    }

    /**
     * 按名取阶段位置。
     *
     * @param name 阶段名
     * @return 位置，不存在时为 -1
     */
    public int indexOf(String name) {
        for (int index = 0; index < stages.size(); index++) {
            if (stages.get(index).name().equals(name)) {
                return index;
            }
        }
        return -1;
    }

    /**
     * 下一个阶段的位置。
     *
     * @param index 当前阶段位置
     * @return 下一个阶段位置，已经是最后一个时为 -1
     */
    public int nextIndex(int index) {
        int next = index + 1;
        return next < stages.size() ? next : -1;
    }

    /**
     * 跳过中间阶段是否合法：当前位置与目标位置之间的每个阶段都必须声明可跳过。
     *
     * @param from 当前阶段位置
     * @param to   目标阶段位置，必须大于当前
     * @return 全部中间阶段都可跳过时为 true
     */
    public boolean canSkip(int from, int to) {
        if (to <= from) {
            return false;
        }
        for (int index = from + 1; index < to; index++) {
            if (!stages.get(index).skippable()) {
                return false;
            }
        }
        return true;
    }
}
