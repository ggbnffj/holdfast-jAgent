package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.TaskRecord;

import java.util.List;
import java.util.Objects;

/**
 * 任务视图：一个任务对外的一次性业务视图。
 *
 * 职责说明：
 * 任务没有独立的状态机，状态从它下面的运行派生；同时给出当前运行、排队运行、最近失败运行与回放入口，
 * 前端一次就能拿到业务视图。当前运行指最新的运行中或等待中的运行；回放入口指最近失败运行的标识。
 *
 * 约束说明：
 * 状态优先级是已取消、失败、活跃、已完成，按最近一次运行的终态派生。任务关闭（取消）后直接是已取消，
 * 不改变历史运行的状态。
 *
 * @param task                  任务记录
 * @param status                派生状态
 * @param currentRun            当前运行，没有运行中或等待中的运行时为空
 * @param queuedRuns            排队中的运行，按受理顺序
 * @param latestFailedRun       最近失败的运行，没有失败运行时为空
 * @param replayRunId           回放入口对应的运行标识，没有可回放的运行时为空
 * @param recentRuns            最近运行列表，按受理时间倒序，供任务历史展示
 * @param pendingApprovals      待确认审批数，跨任务的运行汇总
 * @param pendingReconciliations 待对账运行数，跨任务的运行汇总
 * @author liushuo
 * @date 2026/12/08
 */
public record TaskView(TaskRecord task, Status status, RunRecord currentRun, List<RunRecord> queuedRuns,
        RunRecord latestFailedRun, RunId replayRunId, List<RunRecord> recentRuns, int pendingApprovals,
        int pendingReconciliations) {

    /**
     * 校验组成部分存在，冻结排队运行与历史运行列表。
     */
    public TaskView {
        Objects.requireNonNull(task, "任务记录不能为空");
        Objects.requireNonNull(status, "任务状态不能为空");
        Objects.requireNonNull(queuedRuns, "排队运行不能为空");
        queuedRuns = List.copyOf(queuedRuns);
        recentRuns = recentRuns == null ? List.of() : List.copyOf(recentRuns);
        if (pendingApprovals < 0 || pendingReconciliations < 0) {
            throw new IllegalArgumentException("待办计数不能为负数");
        }
    }

    /**
     * 任务视图的派生状态。
     *
     * @author liushuo
     * @date 2026/12/08
     */
    public enum Status {

        /** 已取消：任务已关闭，或最近一次运行被取消。 */
        CANCELLED,

        /** 失败：没有取消，但最近一次运行以失败结束。 */
        FAILED,

        /** 活跃：最近一次运行仍在排队、运行中或等待中，或任务还没有任何运行。 */
        ACTIVE,

        /** 已完成：最近一次运行以完成结束。 */
        COMPLETED
    }
}
