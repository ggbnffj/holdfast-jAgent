package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 预算记账从条目恢复：接管续跑仍是同一个运行，预算与无进展不重置。
 *
 * 测试接缝说明：
 * 接管流程本身在 ticket 17，这里只钉住记账的恢复规则：调用数、已见签名与连续空闲回合都从条目重建。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class RunBudgetTest {

    private static final SessionId SESSION = new SessionId("s1");
    private static final RunId RUN = new RunId("r1");
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";
    private static final String OTHER_ARGUMENTS = "{\"text\":\"再见\"}";
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private static final int MAX_TURNS = 5;
    private static final int MAX_TOOL_CALLS = 3;
    private static final long MAX_TOKENS = 1000L;
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Usage USAGE = new Usage(10, 5);

    @Test
    void shouldRestoreToolCallsAndSeenSignaturesFromEntries() {
        List<Entry> entries = List.of(
                call(1L, 1, "c1", ARGUMENTS),
                result(2L, 1, "c1", ToolStatus.FAILED),
                call(3L, 2, "c2", OTHER_ARGUMENTS),
                result(4L, 2, "c2", ToolStatus.SUCCEEDED),
                call(5L, 3, "c3", OTHER_ARGUMENTS),
                result(6L, 3, "c3", ToolStatus.FAILED));
        RunBudget budget = RunBudget.restore(record(3), definition(2), entries);

        assertThat(budget.gate(3, USAGE, START.plusSeconds(1)).gate()).isEqualTo(BudgetGate.TOOL_CALLS);

        boolean repeated = budget.recordToolTurn(List.of(call(7L, 4, "c4", ARGUMENTS)), false);
        assertThat(repeated).as("从条目恢复的签名也应参与重复调用判定").isTrue();
    }

    @Test
    void shouldRestoreConsecutiveIdleTurnsFromEntries() {
        List<Entry> entries = List.of(
                call(1L, 1, "c1", ARGUMENTS),
                result(2L, 1, "c1", ToolStatus.FAILED),
                call(3L, 2, "c2", OTHER_ARGUMENTS),
                result(4L, 2, "c2", ToolStatus.SUCCEEDED),
                call(5L, 3, "c3", OTHER_ARGUMENTS),
                result(6L, 3, "c3", ToolStatus.FAILED));

        RunBudget budget = RunBudget.restore(record(3), definition(2), entries);

        assertThat(budget.idleTurns()).isEqualTo(1);
        assertThat(budget.noProgress(false)).isFalse();
        assertThat(RunBudget.restore(record(3), definition(1), entries).noProgress(false)).isTrue();
    }

    @Test
    void shouldNotResetTheTurnOrTokenBudgetAfterRestore() {
        RunBudget budget = RunBudget.restore(record(5), definition(3), List.of());

        assertThat(budget.gate(5, new Usage(600, 500), START.plusSeconds(1)).gate())
                .isEqualTo(BudgetGate.TURNS);
        RunBudget token = RunBudget.restore(record(1), definition(3), List.of());
        assertThat(token.gate(1, new Usage(600, 500), START.plusSeconds(1)).gate())
                .isEqualTo(BudgetGate.TOKENS);
    }

    /**
     * 造一条运行记录。
     *
     * @param turns 已经完成的回合数
     * @return 运行记录
     */
    private static RunRecord record(int turns) {
        return new RunRecord(RUN, SESSION, RunStatus.RUNNING, "alice", null, new ConfigSnapshotHash("abc123"),
                "你好", null, turns, 0, USAGE, START, null);
    }

    /**
     * 造一套智能体定义。
     *
     * @param noProgressTurns 无进展阈值
     * @return 智能体定义
     */
    private static AgentDefinition definition(int noProgressTurns) {
        return AgentDefinition.builder()
                .key("assistant")
                .modelChannel("default")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, MAX_TOKENS, WALL_CLOCK))
                .noProgressTurns(noProgressTurns)
                .build();
    }

    /**
     * 造一条工具调用条目。
     *
     * @param seq       顺序号
     * @param turnNo    回合序号
     * @param callId    调用标识
     * @param arguments 参数
     * @return 条目
     */
    private static Entry call(long seq, int turnNo, String callId, String arguments) {
        return new Entry(SESSION, RUN, seq, turnNo,
                new EntryPayload.ToolCallRequest(callId, "echo", arguments, RiskLevel.READ_ONLY));
    }

    /**
     * 造一条工具结果条目。
     *
     * @param seq    顺序号
     * @param turnNo 回合序号
     * @param callId 调用标识
     * @param status 终态
     * @return 条目
     */
    private static Entry result(long seq, int turnNo, String callId, ToolStatus status) {
        return new Entry(SESSION, RUN, seq, turnNo, new EntryPayload.ToolResult(callId, status, "结果", false));
    }
}
