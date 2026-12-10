package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * 链式检查点游标：当前阶段、已完成阶段、阶段内回合与阶段起点用量。
 *
 * 职责说明：
 * 游标只是索引，事实在条目里。接管或唤醒时按运行标识扫描条目，从 stage.started 与 stage.finished 重建；
 * 新运行时从第一个阶段开始。已完成阶段不再执行，当前阶段尚未开始时由运行层补写阶段开始条目。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。构造时只做不可变复制，不执行任何存储写入。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public record ChainedCursor(int currentIndex, boolean started, Set<String> completed, int stageTurns,
        Usage stageStartUsage) {

    /** 计划为空时报告的原因。 */
    private static final String PLAN_REQUIRED = "链式计划不能为空";

    /** 阶段名指向不存在的阶段时报告的原因。 */
    private static final String STAGE_UNKNOWN = "条目引用了不存在的阶段：";

    /**
     * 冻结已完成阶段集合，缺失时按空集合处理。
     */
    public ChainedCursor {
        Objects.requireNonNull(stageStartUsage, "阶段起点用量不能为空");
        completed = completed == null ? Set.of() : Set.copyOf(completed);
        if (stageTurns < 0) {
            throw new IllegalArgumentException("阶段内回合数不能为负数，实际是 " + stageTurns);
        }
    }

    /**
     * 新运行从第一个阶段开始，还没有写阶段开始条目。
     *
     * @param plan 链式计划
     * @return 初始游标
     */
    public static ChainedCursor initial(ChainedPlan plan) {
        Objects.requireNonNull(plan, PLAN_REQUIRED);
        return new ChainedCursor(0, false, Set.of(), 0, Usage.NONE);
    }

    /**
     * 从条目重建游标：以最后一条阶段开始或阶段结束条目为准，并统计之后发生的助手回合。
     *
     * @param plan    链式计划
     * @param entries 会话条目，按顺序号升序
     * @param runId   运行标识
     * @return 重建后的游标
     * @throws IllegalArgumentException 条目引用了计划里不存在的阶段
     */
    public static ChainedCursor rebuild(ChainedPlan plan, List<Entry> entries, RunId runId) {
        Objects.requireNonNull(plan, PLAN_REQUIRED);
        Objects.requireNonNull(entries, "条目列表不能为空");
        Objects.requireNonNull(runId, "运行标识不能为空");
        int currentIndex = -1;
        boolean started = false;
        int stageTurns = 0;
        Usage stageStartUsage = Usage.NONE;
        Set<String> completed = new LinkedHashSet<>();
        for (Entry entry : entries) {
            if (!entry.runId().equals(runId)) {
                continue;
            }
            EntryPayload payload = entry.payload();
            if (payload instanceof EntryPayload.StageStarted stage) {
                currentIndex = indexOf(plan, stage.stage());
                started = true;
                stageTurns = 0;
                stageStartUsage = stage.usageAtStart();
            } else if (payload instanceof EntryPayload.StageFinished stage) {
                completed.add(stage.stage());
                currentIndex = stage.nextStage() == null ? -1 : indexOf(plan, stage.nextStage());
                started = false;
                stageTurns = 0;
                stageStartUsage = Usage.NONE;
            } else if (started && payload instanceof EntryPayload.AssistantMessage) {
                stageTurns++;
            }
        }
        if (currentIndex < 0 && completed.isEmpty()) {
            return initial(plan);
        }
        return new ChainedCursor(currentIndex, started, completed, stageTurns, stageStartUsage);
    }

    /**
     * 是否已经没有待执行的阶段。
     *
     * @return 没有当前阶段时为 true
     */
    public boolean finished() {
        return currentIndex < 0;
    }

    /**
     * 当前阶段已经写了阶段开始条目。
     *
     * @param usageAtStart 阶段起点的累计用量
     * @return 写入阶段开始条目之后的游标
     */
    public ChainedCursor start(Usage usageAtStart) {
        return new ChainedCursor(currentIndex, true, completed, 0, usageAtStart);
    }

    /**
     * 进入下一个阶段，等待运行层补写阶段开始条目。
     *
     * @param index 下一阶段位置，-1 表示没有下一阶段
     * @return 前进后的游标
     */
    public ChainedCursor advanceTo(int index) {
        return new ChainedCursor(index, false, completed, 0, Usage.NONE);
    }

    /**
     * 按名定位阶段，找不到时抛出可读异常。
     *
     * @param plan  链式计划
     * @param stage 阶段名
     * @return 阶段位置
     */
    private static int indexOf(ChainedPlan plan, String stage) {
        int index = plan.indexOf(stage);
        if (index < 0) {
            throw new IllegalArgumentException(STAGE_UNKNOWN + stage);
        }
        return index;
    }
}
