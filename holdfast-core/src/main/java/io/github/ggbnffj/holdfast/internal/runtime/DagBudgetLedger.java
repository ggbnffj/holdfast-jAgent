package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.internal.orchestration.DagPlan;
import io.github.ggbnffj.holdfast.internal.orchestration.ExecutionPlan;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.Usage;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * DAG 节点预算与 Run 联合约束的共享账本。
 *
 * 职责说明：
 * 开启节点预算后，DAG 调度线程在每次派发前检查「节点预算」与「Run 剩余约束」中更严格者，并按剩余额度预占；
 * 节点结束后按实际用量结算，释放未用预占。同一份 Run 剩余额度只被预占一次，并发只读分支合计不会超额派发。
 * 已用量从运行记录与条目恢复：Run 的回合、token 与墙钟来自运行记录；节点的工具尝试、token 与首次开始时刻
 * 来自 node.started 与 node.finished 条目，所以审批等待、取消与接管后都不复位。
 *
 * 适用维度按节点类型区分：工具节点适用工具调用与墙钟；模型节点适用 token 与墙钟；规则节点只适用墙钟；
 * 轮次对单步节点均不适用。不适用的维度不参与判断，不会误判耗尽。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。所有检查、预占与结算都同步执行，保证同一账本上的检查与预占是原子的；
 * 实际由 DAG 调度线程串行调用。节点标识只进入返回的预算耗尽结果，不进入低基数指标属性。
 *
 * @author liushuo
 * @date 2026/12/26
 */
final class DagBudgetLedger {

    /** 整次运行的预算。 */
    private final Budget runBudget;

    /** 运行已经用过的工具调用次数，从条目恢复并随每次工具节点尝试递增。 */
    private int runToolCallsUsed;

    /** 每个节点已经用过的工具调用次数（尝试次数）。 */
    private final Map<String, Integer> nodeToolCalls = new LinkedHashMap<>();

    /** 每个节点已经用过的 token 数。 */
    private final Map<String, Long> nodeTokens = new LinkedHashMap<>();

    /** 每个节点首次开始时刻，墙钟从这里起算。 */
    private final Map<String, Instant> nodeWallStart = new LinkedHashMap<>();

    /** 在途节点预占的 token 数。 */
    private final Map<String, Long> reservedTokens = new HashMap<>();

    /** 在途节点预占的 token 总量。 */
    private long reservedTokensTotal;

    /** 在途节点按更严格约束折算后的节点 token 总上限。 */
    private final Map<String, Long> effectiveTokenLimits = new HashMap<>();

    /** 在途节点按更严格约束折算后的节点墙钟总上限。 */
    private final Map<String, Long> effectiveWallLimits = new HashMap<>();

    /** 已经预占回合、尚未结束的节点。 */
    private final Set<String> inFlightTurns = new HashSet<>();

    /** 接管时从已完成节点条目发现的初始超限，先于新派发报告。 */
    private final Breach initialBreach;

    /**
     * 从运行记录与条目恢复共享账本。
     *
     * @param definition 运行钉住的智能体定义
     * @param run        运行记录
     * @param plan       DAG 计划
     * @param entries    会话条目，按顺序号升序
     */
    DagBudgetLedger(AgentDefinition definition, RunRecord run, DagPlan plan, List<Entry> entries) {
        this.runBudget = definition.budget();
        int toolCalls = 0;
        Set<String> finishedNodes = new HashSet<>();
        Map<String, Instant> wallEnd = new HashMap<>();
        for (Entry entry : entries) {
            if (!entry.runId().equals(run.runId())) {
                continue;
            }
            if (entry.payload() instanceof EntryPayload.ToolCallRequest) {
                toolCalls++;
                continue;
            }
            if (entry.payload() instanceof EntryPayload.NodeStarted started) {
                if (!plan.contains(started.nodeId())) {
                    continue;
                }
                ExecutionPlan.NodePlan node = plan.node(started.nodeId());
                nodeWallStart.merge(started.nodeId(), started.startedAt(),
                        (left, right) -> left.isBefore(right) ? left : right);
                if (node.type() == DagDefinition.NodeType.TOOL) {
                    toolCalls++;
                    nodeToolCalls.merge(started.nodeId(), 1, Integer::sum);
                }
                continue;
            }
            if (entry.payload() instanceof EntryPayload.NodeFinished finished) {
                if (!plan.contains(finished.nodeId())) {
                    continue;
                }
                ExecutionPlan.NodePlan node = plan.node(finished.nodeId());
                if (node.type() == DagDefinition.NodeType.MODEL) {
                    nodeTokens.merge(finished.nodeId(), total(finished.usage()), Long::sum);
                }
                finishedNodes.add(finished.nodeId());
                wallEnd.merge(finished.nodeId(), finished.finishedAt(),
                        (left, right) -> left.isAfter(right) ? left : right);
            }
        }
        this.runToolCallsUsed = toolCalls;
        this.initialBreach = initialBreach(plan, finishedNodes, wallEnd);
    }

    /**
     * 接管时检查已经结束的节点是否超限：上一条执行者在提交结果后、检查预算前崩溃时，这里补上判定。
     * 成功与失败的结束结果都算，失败的节点可能已终止重试，不会再经过派发前检查。
     *
     * @param plan          DAG 计划
     * @param finishedNodes 已经有结束条目的节点
     * @param wallEnd       节点最近一次结束时刻
     * @return 超限结果，没有超限时为空
     */
    private Breach initialBreach(DagPlan plan, Set<String> finishedNodes, Map<String, Instant> wallEnd) {
        for (ExecutionPlan.NodePlan node : plan.nodes()) {
            Budget budget = node.budget();
            if (budget == null || !finishedNodes.contains(node.id())) {
                continue;
            }
            if (node.type() == DagDefinition.NodeType.MODEL
                    && nodeTokens.getOrDefault(node.id(), 0L) > budget.maxTokens()) {
                return new Breach(BudgetScope.NODE, BudgetGate.TOKENS, nodeTokens.get(node.id()),
                        budget.maxTokens(), node.id());
            }
            if (node.type() == DagDefinition.NodeType.TOOL
                    && nodeToolCalls.getOrDefault(node.id(), 0) > budget.maxToolCalls()) {
                return new Breach(BudgetScope.NODE, BudgetGate.TOOL_CALLS,
                        nodeToolCalls.get(node.id()), budget.maxToolCalls(), node.id());
            }
            Instant start = nodeWallStart.get(node.id());
            Instant end = wallEnd.get(node.id());
            if (start != null && end != null && elapsedMillis(start, end) > budget.maxWallClock().toMillis()) {
                return new Breach(BudgetScope.NODE, BudgetGate.WALL_CLOCK, elapsedMillis(start, end),
                        budget.maxWallClock().toMillis(), node.id());
            }
        }
        return null;
    }

    /**
     * 派发前检查：Run 剩余约束与节点预算取更严格者，并计入在途预占。不修改账本。
     *
     * @param node   待派发节点
     * @param record 当前运行记录
     * @param now    当前时刻
     * @return 阻止派发的预算耗尽结果，可以派发时为空
     */
    synchronized Breach checkStart(ExecutionPlan.NodePlan node, RunRecord record, Instant now) {
        if (initialBreach != null) {
            return initialBreach;
        }
        long maxTurns = runBudget.maxTurns();
        long usedTurns = (long) record.turnCount() + inFlightTurns.size();
        if (usedTurns >= maxTurns) {
            return new Breach(BudgetScope.RUN, BudgetGate.TURNS, usedTurns, maxTurns, null);
        }
        long maxToolCalls = runBudget.maxToolCalls();
        boolean runToolBreach = runToolCallsUsed >= maxToolCalls;
        int nodeToolUsed = nodeToolCalls.getOrDefault(node.id(), 0);
        Integer nodeToolLimit = node.type() == DagDefinition.NodeType.TOOL && node.budget() != null
                ? node.budget().maxToolCalls() : null;
        boolean nodeToolBreach = nodeToolLimit != null && nodeToolUsed >= nodeToolLimit;
        if (nodeToolBreach) {
            if (runToolBreach && maxToolCalls < nodeToolLimit) {
                return new Breach(BudgetScope.RUN, BudgetGate.TOOL_CALLS, runToolCallsUsed, maxToolCalls, null);
            }
            return new Breach(BudgetScope.NODE, BudgetGate.TOOL_CALLS, nodeToolUsed, nodeToolLimit, node.id());
        }
        if (runToolBreach) {
            return new Breach(BudgetScope.RUN, BudgetGate.TOOL_CALLS, runToolCallsUsed, maxToolCalls, null);
        }
        long maxTokens = runBudget.maxTokens();
        long runTokens = total(record.usage()) + reservedTokensTotal;
        boolean runTokenBreach = runTokens >= maxTokens;
        long nodeTokenUsed = nodeTokens.getOrDefault(node.id(), 0L);
        Long nodeTokenLimit = node.type() == DagDefinition.NodeType.MODEL && node.budget() != null
                ? node.budget().maxTokens() : null;
        boolean nodeTokenBreach = nodeTokenLimit != null && nodeTokenUsed >= nodeTokenLimit;
        if (nodeTokenBreach) {
            if (runTokenBreach && maxTokens < nodeTokenLimit) {
                return new Breach(BudgetScope.RUN, BudgetGate.TOKENS, runTokens, maxTokens, null);
            }
            return new Breach(BudgetScope.NODE, BudgetGate.TOKENS, nodeTokenUsed, nodeTokenLimit, node.id());
        }
        if (runTokenBreach) {
            return new Breach(BudgetScope.RUN, BudgetGate.TOKENS, runTokens, maxTokens, null);
        }
        long maxWall = runBudget.maxWallClock().toMillis();
        long runElapsed = elapsedMillis(record.createdAt(), now);
        boolean runWallBreach = runElapsed >= maxWall;
        Long nodeWallLimit = node.budget() != null ? node.budget().maxWallClock().toMillis() : null;
        Instant wallStart = nodeWallStart.get(node.id());
        long nodeElapsed = wallStart == null ? 0L : elapsedMillis(wallStart, now);
        boolean nodeWallBreach = nodeWallLimit != null && nodeElapsed >= nodeWallLimit;
        if (nodeWallBreach) {
            long runRemainingAtNodeStart = wallStart == null
                    ? maxWall : Math.max(0L, maxWall - elapsedMillis(record.createdAt(), wallStart));
            if (runWallBreach && nodeWallLimit > runRemainingAtNodeStart) {
                return new Breach(BudgetScope.RUN, BudgetGate.WALL_CLOCK, runElapsed, maxWall, null);
            }
            return new Breach(BudgetScope.NODE, BudgetGate.WALL_CLOCK, nodeElapsed, nodeWallLimit, node.id());
        }
        if (runWallBreach) {
            return new Breach(BudgetScope.RUN, BudgetGate.WALL_CLOCK, runElapsed, maxWall, null);
        }
        return null;
    }

    /**
     * 为一次节点尝试预占额度：计入工具尝试、按更严格约束预占 token 与墙钟、预占回合。
     * 必须在 checkStart 通过之后、写入 node.started 之前调用。
     *
     * @param node        节点
     * @param record      当前运行记录
     * @param now         当前时刻
     * @param countsTurn  这次尝试结束时是否会给 Run 记一个回合
     */
    synchronized void startAttempt(ExecutionPlan.NodePlan node, RunRecord record, Instant now, boolean countsTurn) {
        nodeWallStart.putIfAbsent(node.id(), now);
        if (countsTurn) {
            inFlightTurns.add(node.id());
        }
        if (node.type() == DagDefinition.NodeType.TOOL) {
            nodeToolCalls.merge(node.id(), 1, Integer::sum);
            runToolCallsUsed++;
        }
        if (node.type() == DagDefinition.NodeType.MODEL) {
            long maxTokens = runBudget.maxTokens();
            long available = Math.max(0L, maxTokens - total(record.usage()) - reservedTokensTotal);
            long nodeTokensBefore = nodeTokens.getOrDefault(node.id(), 0L);
            Long nodeLimit = node.budget() != null ? node.budget().maxTokens() : null;
            long reservation;
            if (nodeLimit == null) {
                reservation = available;
            } else {
                reservation = Math.min(Math.max(0L, nodeLimit - nodeTokensBefore), available);
            }
            reservedTokens.put(node.id(), reservation);
            reservedTokensTotal += reservation;
            effectiveTokenLimits.put(node.id(), nodeTokensBefore + reservation);
        }
        long maxWall = runBudget.maxWallClock().toMillis();
        long runRemainingWall = Math.max(0L, maxWall - elapsedMillis(record.createdAt(), now));
        Instant wallStart = nodeWallStart.get(node.id());
        long nodeElapsedBefore = Math.max(0L, elapsedMillis(wallStart, now));
        long nodeRemainingWall = Long.MAX_VALUE;
        if (node.budget() != null) {
            nodeRemainingWall = Math.max(0L, node.budget().maxWallClock().toMillis() - nodeElapsedBefore);
        }
        effectiveWallLimits.put(node.id(), nodeElapsedBefore + Math.min(nodeRemainingWall, runRemainingWall));
    }

    /**
     * 结算一次节点尝试：释放预占、累计实际用量，并判断是否超出节点预算或 Run 约束。
     *
     * @param node   节点
     * @param usage  这次尝试的实际用量
     * @param record 提交之后的运行记录
     * @param now    当前时刻
     * @return 超限结果，没有超限时为空
     */
    synchronized Breach settle(ExecutionPlan.NodePlan node, Usage usage, RunRecord record, Instant now) {
        inFlightTurns.remove(node.id());
        Long reserved = reservedTokens.remove(node.id());
        if (reserved != null) {
            reservedTokensTotal -= reserved;
        }
        Long effectiveTokens = effectiveTokenLimits.remove(node.id());
        Long effectiveWall = effectiveWallLimits.remove(node.id());
        long added = total(usage);
        if (added > 0L) {
            nodeTokens.merge(node.id(), added, Long::sum);
        }
        if (node.type() == DagDefinition.NodeType.MODEL) {
            long nodeUsed = nodeTokens.getOrDefault(node.id(), 0L);
            long runUsed = total(record.usage());
            Long nodeLimit = node.budget() != null ? node.budget().maxTokens() : null;
            boolean nodeOver = nodeLimit != null && nodeUsed > nodeLimit;
            boolean runOver = runUsed > runBudget.maxTokens();
            boolean effectiveOver = effectiveTokens != null && nodeUsed > effectiveTokens;
            if (nodeOver || runOver || effectiveOver) {
                if (nodeOver && (effectiveTokens == null || nodeLimit <= effectiveTokens)) {
                    return new Breach(BudgetScope.NODE, BudgetGate.TOKENS, nodeUsed, nodeLimit, node.id());
                }
                return new Breach(BudgetScope.RUN, BudgetGate.TOKENS, runUsed, runBudget.maxTokens(), null);
            }
        }
        long maxWall = runBudget.maxWallClock().toMillis();
        long runElapsed = elapsedMillis(record.createdAt(), now);
        Instant wallStart = nodeWallStart.get(node.id());
        long nodeElapsed = wallStart == null ? 0L : elapsedMillis(wallStart, now);
        Long nodeWallLimit = node.budget() != null ? node.budget().maxWallClock().toMillis() : null;
        boolean nodeWallOver = nodeWallLimit != null && nodeElapsed > nodeWallLimit;
        boolean runWallOver = runElapsed > maxWall;
        boolean effectiveWallOver = effectiveWall != null && nodeElapsed > effectiveWall;
        if (nodeWallOver || runWallOver || effectiveWallOver) {
            if (nodeWallOver && (effectiveWall == null || nodeWallLimit <= effectiveWall)) {
                return new Breach(BudgetScope.NODE, BudgetGate.WALL_CLOCK, nodeElapsed, nodeWallLimit, node.id());
            }
            return new Breach(BudgetScope.RUN, BudgetGate.WALL_CLOCK, runElapsed, maxWall, null);
        }
        return null;
    }

    /**
     * 放弃一个在途节点的预占：收尾时宽限内没有完成而被取消的只读节点不再占用剩余额度。
     *
     * @param nodeId 节点标识
     */
    synchronized void abandon(String nodeId) {
        inFlightTurns.remove(nodeId);
        Long reserved = reservedTokens.remove(nodeId);
        if (reserved != null) {
            reservedTokensTotal -= reserved;
        }
        effectiveTokenLimits.remove(nodeId);
        effectiveWallLimits.remove(nodeId);
    }

    /**
     * 全部节点结束后的超限判定：严格大于上限才判超限，等于上限允许完成。
     *
     * @param record 提交之后的运行记录
     * @param now    当前时刻
     * @return 超限结果，没有超限时为空
     */
    synchronized Breach overrun(RunRecord record, Instant now) {
        if (initialBreach != null) {
            return initialBreach;
        }
        if (record.turnCount() > runBudget.maxTurns()) {
            return new Breach(BudgetScope.RUN, BudgetGate.TURNS, record.turnCount(), runBudget.maxTurns(), null);
        }
        if (runToolCallsUsed > runBudget.maxToolCalls()) {
            return new Breach(BudgetScope.RUN, BudgetGate.TOOL_CALLS, runToolCallsUsed,
                    runBudget.maxToolCalls(), null);
        }
        long tokens = total(record.usage());
        if (tokens > runBudget.maxTokens()) {
            return new Breach(BudgetScope.RUN, BudgetGate.TOKENS, tokens, runBudget.maxTokens(), null);
        }
        long elapsed = elapsedMillis(record.createdAt(), now);
        if (elapsed > runBudget.maxWallClock().toMillis()) {
            return new Breach(BudgetScope.RUN, BudgetGate.WALL_CLOCK, elapsed,
                    runBudget.maxWallClock().toMillis(), null);
        }
        return null;
    }

    /**
     * 一次运行累计的 token 数。
     *
     * @param usage 累计用量
     * @return token 总数
     */
    private static long total(Usage usage) {
        return (long) usage.inputTokens() + usage.outputTokens();
    }

    /**
     * 两个时刻之间的毫秒数，负数按零处理。
     *
     * @param start 起始时刻
     * @param end   结束时刻
     * @return 毫秒数
     */
    private static long elapsedMillis(Instant start, Instant end) {
        long millis = Duration.between(start, end).toMillis();
        return Math.max(0L, millis);
    }

    /**
     * 一次预算耗尽判断的结果：作用域、闸门、已用量、上限与触发节点。
     *
     * @param scope  预算作用域：整次运行或单个节点
     * @param gate   预算闸
     * @param used   已用量
     * @param limit  上限
     * @param nodeId 触发节点标识，Run 预算耗尽时为空
     * @author liushuo
     * @date 2026/12/26
     */
    record Breach(BudgetScope scope, BudgetGate gate, long used, long limit, String nodeId) {
    }
}
