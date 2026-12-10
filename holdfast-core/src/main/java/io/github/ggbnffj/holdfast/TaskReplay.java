package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.replay.ReplayReport;

import java.util.Objects;

/**
 * 任务级回放结果：回放后的任务视图与回放报告。
 *
 * 职责说明：
 * 任务级回放只回放该任务最近失败的运行，不做跨运行重放；回放完成后同时给出任务的最新业务视图，
 * 宿主据此刷新历史运行、审批与对账摘要，不需要再发一次查询。
 *
 * 约束说明：
 * 回放本身使用隔离的临时会话，原任务、原运行与原条目只读；任务级回放不改变原运行终态。
 *
 * @param view   回放后的任务视图
 * @param report 回放报告
 * @author liushuo
 * @date 2026/12/09
 */
public record TaskReplay(TaskView view, ReplayReport report) {

    /**
     * 校验组成部分存在。
     */
    public TaskReplay {
        Objects.requireNonNull(view, "任务视图不能为空");
        Objects.requireNonNull(report, "回放报告不能为空");
    }
}
