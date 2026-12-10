package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * 一次运行的预算与无进展记账。
 *
 * 职责说明：
 * 四道闸按运行计：回合数、工具调用数、token 与墙钟。回合结束时用量已经落进运行记录，这里只做判断，
 * 不改状态。无进展看两件事：连续多个回合没有产生成功的新工具结果，或重复发起名称与参数都相同的工具调用。
 * 记账从获权时的条目恢复，所以接管续跑仍是同一个运行，预算不会重置。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。判断只依赖运行记录、条目与当前时刻，便于用虚拟时钟做确定性测试。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class RunBudget {

    /** 预算与阈值。 */
    private final Budget budget;

    /** 连续多少个没有新工具结果的回合判为无进展。 */
    private final int noProgressTurns;

    /** 运行的受理时刻，墙钟从这里起算。 */
    private final Instant startedAt;

    /** 本运行已经发起过的工具调用签名。 */
    private final Set<String> seenCalls;

    /** 本运行已经发起过的工具调用数。 */
    private int toolCalls;

    /** 连续没有成功工具结果的回合数。 */
    private int idleTurns;

    /**
     * 用预算、阈值、起算时刻与初始记账构造。
     *
     * @param budget         预算
     * @param noProgressTurns 无进展阈值
     * @param startedAt      受理时刻
     * @param seenCalls      已发起过的调用签名
     * @param toolCalls      已发起过的调用数
     * @param idleTurns      连续空闲回合数
     */
    private RunBudget(Budget budget, int noProgressTurns, Instant startedAt, Set<String> seenCalls, int toolCalls,
            int idleTurns) {
        this.budget = budget;
        this.noProgressTurns = noProgressTurns;
        this.startedAt = startedAt;
        this.seenCalls = seenCalls;
        this.toolCalls = toolCalls;
        this.idleTurns = idleTurns;
    }

    /**
     * 从运行记录与条目恢复记账：接管或恢复时从已落库的调用与结果继续，不重置预算。
     *
     * @param run        运行记录
     * @param definition 运行钉住的智能体定义
     * @param entries    会话的全部条目
     * @return 预算记账
     */
    static RunBudget restore(RunRecord run, AgentDefinition definition, List<Entry> entries) {
        Set<String> seen = new HashSet<>();
        int calls = 0;
        for (Entry entry : entries) {
            if (entry.runId().equals(run.runId()) && entry.payload() instanceof EntryPayload.ToolCallRequest call) {
                seen.add(signature(call));
                calls++;
            }
        }
        calls += dagToolCalls(run, definition, entries);
        return new RunBudget(definition.budget(), definition.noProgressTurns(), run.createdAt(), seen, calls,
                idleTurns(entries, run.runId()));
    }

    /**
     * 从已经落库的 node.started 恢复 DAG 工具节点的调用数：只有节点类型是 TOOL 的节点计入，
     * 每次尝试各计一次，与工具调用的记账口径一致。
     *
     * @param run        运行记录
     * @param definition 运行钉住的智能体定义
     * @param entries    会话的全部条目
     * @return 已经开始的 DAG 工具节点数
     */
    private static int dagToolCalls(RunRecord run, AgentDefinition definition, List<Entry> entries) {
        if (definition.dag() == null) {
            return 0;
        }
        Set<String> toolNodes = new HashSet<>();
        for (DagDefinition.Node node : definition.dag().nodes()) {
            if (node.type() == DagDefinition.NodeType.TOOL) {
                toolNodes.add(node.id());
            }
        }
        int calls = 0;
        for (Entry entry : entries) {
            if (entry.runId().equals(run.runId()) && entry.payload() instanceof EntryPayload.NodeStarted started
                    && toolNodes.contains(started.nodeId())) {
                calls++;
            }
        }
        return calls;
    }

    /**
     * 记下一个工具回合：累计调用数，判断是否有重复调用，并按是否产生成功结果更新连续空闲回合。
     *
     * @param calls        这个回合的工具调用条目
     * @param anySucceeded 这个回合是否至少有一个工具成功返回
     * @return 这个回合是否重复发起了之前已经发起过的调用
     */
    boolean recordToolTurn(List<Entry> calls, boolean anySucceeded) {
        boolean repeated = false;
        for (Entry entry : calls) {
            EntryPayload.ToolCallRequest call = (EntryPayload.ToolCallRequest) entry.payload();
            repeated = repeated || seenCalls.contains(signature(call));
        }
        for (Entry entry : calls) {
            EntryPayload.ToolCallRequest call = (EntryPayload.ToolCallRequest) entry.payload();
            seenCalls.add(signature(call));
        }
        toolCalls += calls.size();
        if (!calls.isEmpty()) {
            idleTurns = anySucceeded ? 0 : idleTurns + 1;
        }
        return repeated;
    }

    /**
     * 记一个 DAG 工具节点的一次尝试：计入工具调用数，与 ReAct 的工具调用共用同一道预算闸。
     *
     * @param signature 调用签名，用于重复调用判断
     */
    void recordDagToolCall(String signature) {
        seenCalls.add(signature);
        toolCalls++;
    }

    /**
     * 是否命中无进展。
     *
     * @param repeatedCall 这个回合是否重复发起了调用
     * @return 命中时为 true
     */
    boolean noProgress(boolean repeatedCall) {
        return repeatedCall || idleTurns >= noProgressTurns;
    }

    /**
     * 还能不能开始下一个回合：任一道闸已经用完就返回它。回合数与工具调用数用达到上限判定，
     * token 与墙钟也用达到上限判定，因为下一回合至少要再消耗一次。
     *
     * @param turns 已经完成的回合数
     * @param usage 累计用量
     * @param now   当前时刻
     * @return 阻止继续的预算闸与用量，还能继续时为空
     */
    Breach gate(int turns, Usage usage, Instant now) {
        if (turns >= budget.maxTurns()) {
            return new Breach(BudgetGate.TURNS, turns, budget.maxTurns());
        }
        if (toolCalls >= budget.maxToolCalls()) {
            return new Breach(BudgetGate.TOOL_CALLS, toolCalls, budget.maxToolCalls());
        }
        long tokens = totalTokens(usage);
        if (tokens >= budget.maxTokens()) {
            return new Breach(BudgetGate.TOKENS, tokens, budget.maxTokens());
        }
        long elapsed = elapsedMillis(now);
        if (elapsed >= budget.maxWallClock().toMillis()) {
            return new Breach(BudgetGate.WALL_CLOCK, elapsed, budget.maxWallClock().toMillis());
        }
        return null;
    }

    /**
     * 是否已经超过某道闸：只在已经用了却没有下一回合时判定，严格大于上限。
     *
     * @param turns 已经完成的回合数
     * @param usage 累计用量
     * @param now   当前时刻
     * @return 超出的预算闸与用量，没有超出时为空
     */
    Breach overrun(int turns, Usage usage, Instant now) {
        if (turns > budget.maxTurns()) {
            return new Breach(BudgetGate.TURNS, turns, budget.maxTurns());
        }
        if (toolCalls > budget.maxToolCalls()) {
            return new Breach(BudgetGate.TOOL_CALLS, toolCalls, budget.maxToolCalls());
        }
        long tokens = totalTokens(usage);
        if (tokens > budget.maxTokens()) {
            return new Breach(BudgetGate.TOKENS, tokens, budget.maxTokens());
        }
        long elapsed = elapsedMillis(now);
        if (elapsed > budget.maxWallClock().toMillis()) {
            return new Breach(BudgetGate.WALL_CLOCK, elapsed, budget.maxWallClock().toMillis());
        }
        return null;
    }

    /**
     * 连续没有成功工具结果的回合数。
     *
     * @return 回合数
     */
    int idleTurns() {
        return idleTurns;
    }

    /**
     * 从受理时刻到现在的毫秒数，负数按零处理。
     *
     * @param now 当前时刻
     * @return 毫秒数
     */
    private long elapsedMillis(Instant now) {
        long millis = Duration.between(startedAt, now).toMillis();
        return Math.max(0L, millis);
    }

    /**
     * 一次运行累计的 token 数。
     *
     * @param usage 累计用量
     * @return token 总数
     */
    private static long totalTokens(Usage usage) {
        return (long) usage.inputTokens() + usage.outputTokens();
    }

    /**
     * 工具调用签名：名称与参数都相同视为同一次调用。
     *
     * @param call 工具调用条目
     * @return 签名
     */
    private static String signature(EntryPayload.ToolCallRequest call) {
        return call.toolName() + "\u0000" + call.arguments();
    }

    /**
     * 从条目恢复连续空闲回合数：从最早的回合起，遇到有成功工具结果的回合清零，否则加一。
     *
     * @param entries 会话的全部条目
     * @param runId   运行标识
     * @return 连续空闲回合数
     */
    private static int idleTurns(List<Entry> entries, RunId runId) {
        Map<Integer, Boolean> progressed = new TreeMap<>();
        for (Entry entry : entries) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.ToolCallRequest) {
                progressed.putIfAbsent(entry.turnNo(), Boolean.FALSE);
            }
        }
        for (Entry entry : entries) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.ToolResult result
                    && result.status() == ToolStatus.SUCCEEDED && progressed.containsKey(entry.turnNo())) {
                progressed.put(entry.turnNo(), Boolean.TRUE);
            }
        }
        int idle = 0;
        for (boolean value : progressed.values()) {
            idle = value ? 0 : idle + 1;
        }
        return idle;
    }

    /**
     * 一次预算判断的结果：哪一道闸、已用量与上限。
     *
     * @param gate  预算闸
     * @param used  已用量
     * @param limit 上限
     */
    record Breach(BudgetGate gate, long used, long limit) {
    }
}
