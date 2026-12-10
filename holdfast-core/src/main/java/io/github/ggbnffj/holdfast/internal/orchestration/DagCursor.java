package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * DAG 检查点游标：已完成节点、待执行节点、节点输出与当前并行前沿。
 *
 * 职责说明：
 * 游标只是索引，事实在条目里。接管或唤醒时按运行标识扫描条目，从 node.started 与 node.finished 重建；
 * 新运行时全部节点都是待执行。节点结束时把结果记进游标，运行层据此选择下一批可派发节点。
 * 已完成节点不重复执行；只读节点失败且还有重试次数时重新进入待执行；写节点无论成败都不再重跑。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。条目引用了计划里不存在的节点时抛出可读异常，由恢复路径以 RECOVERY_FAILED 结束。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class DagCursor {

    /** 计划缺失时报告的原因。 */
    private static final String PLAN_REQUIRED = "DAG 计划不能为空";

    /** 条目引用了计划里不存在的节点时报告的原因。 */
    private static final String NODE_UNKNOWN = "DAG 节点进度引用了不存在的节点：";

    /** 所属的 DAG 计划。 */
    private final DagPlan plan;

    /** 节点标识到进度的映射，按计划顺序。 */
    private final Map<String, NodeProgress> progress;

    /**
     * 为一个计划建立全部节点都待执行的游标。
     *
     * @param plan DAG 计划
     */
    private DagCursor(DagPlan plan) {
        this.plan = Objects.requireNonNull(plan, PLAN_REQUIRED);
        this.progress = new LinkedHashMap<>(plan.nodes().size());
        for (ExecutionPlan.NodePlan node : plan.nodes()) {
            progress.put(node.id(), new NodeProgress(node.id(), false, null, "", Usage.NONE, "", 0, false));
        }
    }

    /**
     * 新运行的游标：全部节点待执行。
     *
     * @param plan DAG 计划
     * @return 初始游标
     */
    public static DagCursor initial(DagPlan plan) {
        return new DagCursor(plan);
    }

    /**
     * 从条目重建游标：节点开始累加尝试次数，节点结束记录终态、输出与用量。
     *
     * @param plan    DAG 计划
     * @param entries 会话条目，按顺序号升序
     * @param runId   运行标识
     * @return 重建后的游标
     * @throws IllegalArgumentException 条目引用了计划里不存在的节点
     */
    public static DagCursor rebuild(DagPlan plan, List<Entry> entries, RunId runId) {
        Objects.requireNonNull(entries, "条目列表不能为空");
        Objects.requireNonNull(runId, "运行标识不能为空");
        DagCursor cursor = new DagCursor(plan);
        for (Entry entry : entries) {
            if (!entry.runId().equals(runId)) {
                continue;
            }
            if (entry.payload() instanceof EntryPayload.NodeStarted started) {
                cursor.recordStarted(started.nodeId());
            } else if (entry.payload() instanceof EntryPayload.NodeFinished finished) {
                cursor.recordFinished(finished.nodeId(), finished.status(), finished.output(), finished.usage(),
                        finished.error());
            }
        }
        return cursor;
    }

    /**
     * 一个节点的进度。
     *
     * @param nodeId 节点标识
     * @return 进度
     * @throws IllegalArgumentException 没有这个节点
     */
    public NodeProgress progress(String nodeId) {
        NodeProgress node = progress.get(nodeId);
        if (node == null) {
            throw new IllegalArgumentException(NODE_UNKNOWN + nodeId);
        }
        return node;
    }

    /**
     * 已完成节点：状态为成功的节点。
     *
     * @return 已完成节点标识，按计划顺序
     */
    public Set<String> completed() {
        Set<String> completed = new LinkedHashSet<>();
        for (NodeProgress node : progress.values()) {
            if (node.status() == ToolStatus.SUCCEEDED) {
                completed.add(node.nodeId());
            }
        }
        return completed;
    }

    /**
     * 待执行节点：还没有终态的节点，包括失败但可重试的只读节点。
     *
     * @return 待执行节点标识，按计划顺序
     */
    public Set<String> pending() {
        Set<String> pending = new LinkedHashSet<>();
        for (NodeProgress node : progress.values()) {
            if (!terminal(node)) {
                pending.add(node.nodeId());
            }
        }
        return pending;
    }

    /**
     * 已完成节点的输出：节点标识到输出正文的映射。
     *
     * @return 输出映射，按计划顺序
     */
    public Map<String, String> outputs() {
        Map<String, String> outputs = new LinkedHashMap<>();
        for (NodeProgress node : progress.values()) {
            if (node.status() == ToolStatus.SUCCEEDED) {
                outputs.put(node.nodeId(), node.output());
            }
        }
        return outputs;
    }

    /**
     * 当前并行前沿：待执行且全部前驱已有终态的节点。
     *
     * @return 前沿节点标识，按计划顺序
     */
    public Set<String> frontier() {
        Set<String> frontier = new LinkedHashSet<>();
        for (NodeProgress node : progress.values()) {
            if (terminal(node)) {
                continue;
            }
            boolean ready = true;
            for (String predecessor : plan.predecessors(node.nodeId())) {
                if (!terminal(progress.get(predecessor))) {
                    ready = false;
                    break;
                }
            }
            if (ready) {
                frontier.add(node.nodeId());
            }
        }
        return frontier;
    }

    /**
     * 全部节点是否已经有终态。
     *
     * @return 全部终态时为 true
     */
    public boolean allTerminal() {
        for (NodeProgress node : progress.values()) {
            if (!terminal(node)) {
                return false;
            }
        }
        return true;
    }

    /**
     * 一个节点是否已经有终态。
     *
     * @param nodeId 节点标识
     * @return 已有终态时为 true
     */
    public boolean terminal(String nodeId) {
        return terminal(progress(nodeId));
    }

    /**
     * 已完成节点数。
     *
     * @return 数量
     */
    public int completedCount() {
        return completed().size();
    }

    /**
     * 待执行节点数。
     *
     * @return 数量
     */
    public int pendingCount() {
        return pending().size();
    }

    /**
     * 记一次节点开始：尝试次数加一，清掉上一次结束状态。
     *
     * @param nodeId 节点标识
     */
    public void recordStarted(String nodeId) {
        NodeProgress current = progress(nodeId);
        progress.put(nodeId, new NodeProgress(nodeId, true, null, current.output(), current.usage(),
                current.error(), current.attempts() + 1, false));
    }

    /**
     * 记一次节点结束：写入终态、输出、用量与错误。
     *
     * @param nodeId 节点标识
     * @param status 节点终态
     * @param output 输出正文
     * @param usage  节点用量
     * @param error  错误说明
     */
    public void recordFinished(String nodeId, ToolStatus status, String output, Usage usage, String error) {
        recordFinished(nodeId, status, output, usage, error,
                status == ToolStatus.FAILED || status == ToolStatus.TIMEOUT);
    }

    /**
     * 记一次节点结束，并显式给出这个失败是否还能重试。
     *
     * @param nodeId    节点标识
     * @param status    节点终态
     * @param output    输出正文
     * @param usage     节点用量
     * @param error     错误说明
     * @param retryable 失败是否还能重试；成功等终态不受它影响
     */
    public void recordFinished(String nodeId, ToolStatus status, String output, Usage usage, String error,
            boolean retryable) {
        NodeProgress current = progress(nodeId);
        int attempts = Math.max(current.attempts(), 1);
        progress.put(nodeId, new NodeProgress(nodeId, false, status, output == null ? "" : output,
                usage == null ? Usage.NONE : usage, error == null ? "" : error, attempts, retryable));
    }

    /**
     * 判断一个节点是否已经有终态：成功、拒绝、取消与参数非法都算终态；
     * 失败与超时只有写节点、不可重试或重试次数已经用完时才算终态。
     *
     * @param node 节点进度
     * @return 已有终态时为 true
     */
    private boolean terminal(NodeProgress node) {
        ToolStatus status = node.status();
        if (status == null) {
            return false;
        }
        if (status == ToolStatus.SUCCEEDED || status == ToolStatus.REJECTED || status == ToolStatus.CANCELLED
                || status == ToolStatus.INVALID_ARGUMENTS) {
            return true;
        }
        if (status != ToolStatus.FAILED && status != ToolStatus.TIMEOUT) {
            return false;
        }
        if (!node.retryable()) {
            return true;
        }
        ExecutionPlan.NodePlan planned = plan.node(node.nodeId());
        return planned.write() || node.attempts() > planned.maxRetries();
    }

    /**
     * 一个 DAG 节点的进度快照。
     *
     * @param nodeId   节点标识
     * @param started  最近一次尝试是否已经开始但没有结束
     * @param status   最近一次结束的状态，没有结束时为空
     * @param output   最近一次成功结束的输出
     * @param usage    最近一次结束的用量
     * @param error    最近一次结束的错误说明
     * @param attempts 已经开始的尝试次数
     * @param retryable 最近一次失败是否还能重试；不可重试的失败直接进入终态
     * @author liushuo
     * @date 2026/12/09
     */
    public record NodeProgress(String nodeId, boolean started, ToolStatus status, String output, Usage usage,
            String error, int attempts, boolean retryable) {

        /**
         * 校验节点标识、输出、用量与错误存在，尝试次数非负。
         */
        public NodeProgress {
            Objects.requireNonNull(nodeId, "节点标识不能为空");
            output = output == null ? "" : output;
            usage = usage == null ? Usage.NONE : usage;
            error = error == null ? "" : error;
            if (attempts < 0) {
                throw new IllegalArgumentException("节点尝试次数不能为负数，实际是 " + attempts);
            }
        }
    }
}
