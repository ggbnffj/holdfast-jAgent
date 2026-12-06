package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 门面契约的规则测试：宿主直接构造的值对象自己守住的约束。
 *
 * 测试接缝说明：
 * 纯内存对象，不涉及内核与存储。宿主最先碰到的是这些类型，构造时把不合法的输入挡回去，
 * 错误信息才落在调用点附近，而不是等运行受理之后才暴露。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class FacadeContractsTest {

    private static final String KEY = "assistant";
    private static final String CHANNEL = "default";
    private static final String CALLER = "alice";
    private static final String INPUT = "你好";
    private static final String BLANK = " ";
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final long MAX_TOKENS = 40000L;
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration NO_TIME = Duration.ZERO;

    private static Budget budget() {
        return new Budget(MAX_TURNS, MAX_TOOL_CALLS, MAX_TOKENS, WALL_CLOCK);
    }

    private static RunOutcome outcome(RunStatus status) {
        return new RunOutcome(new RunId("r1"), new SessionId("s1"), status, FinishCause.CALL_FAILED, "",
                Usage.NONE);
    }

    @Test
    void aMessageShouldNeedTextAndAnOptionalNonBlankRequestId() {
        assertThat(Message.of(INPUT).requestId()).isNull();
        assertThat(Message.of(INPUT, "req-1").requestId()).isEqualTo("req-1");
        assertThatThrownBy(() -> Message.of(BLANK)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Message.of(INPUT, BLANK)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aRunSpecShouldNeedAgentCallerAndInput() {
        RunSpec spec = RunSpec.builder().agent(KEY).caller(CALLER).input(INPUT).build();

        assertThat(spec.requestId()).as("不带请求标识就不参与受理幂等").isNull();
        assertThatThrownBy(() -> RunSpec.builder().caller(CALLER).input(INPUT).build())
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> RunSpec.builder().agent(BLANK).caller(CALLER).input(INPUT).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RunSpec.builder().agent(KEY).input(INPUT).build())
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> RunSpec.builder().agent(KEY).caller(CALLER).build())
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void aSessionSpecShouldOfferEitherAnAgentOrAnExistingSession() {
        SessionId sessionId = new SessionId("s1");

        assertThat(SessionSpec.of(KEY, CALLER).sessionId()).isNull();
        assertThat(SessionSpec.resume(sessionId, CALLER).agentKey()).isNull();
        assertThatThrownBy(() -> new SessionSpec(KEY, CALLER, sessionId)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SessionSpec(null, CALLER, null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SessionSpec(KEY, BLANK, null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aBudgetShouldNeedEveryLimitToBePositive() {
        assertThat(budget().maxTurns()).isEqualTo(MAX_TURNS);
        assertThatThrownBy(() -> new Budget(0, MAX_TOOL_CALLS, MAX_TOKENS, WALL_CLOCK))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Budget(MAX_TURNS, 0, MAX_TOKENS, WALL_CLOCK))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Budget(MAX_TURNS, MAX_TOOL_CALLS, 0L, WALL_CLOCK))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Budget(MAX_TURNS, MAX_TOOL_CALLS, MAX_TOKENS, NO_TIME))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Budget(MAX_TURNS, MAX_TOOL_CALLS, MAX_TOKENS, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void anAgentDefinitionShouldNeedKeyChannelAndBudget() {
        assertThatThrownBy(() -> AgentDefinition.builder().modelChannel(CHANNEL).budget(budget()).build())
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AgentDefinition.builder().key(BLANK).modelChannel(CHANNEL).budget(budget()).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AgentDefinition.builder().key(KEY).budget(budget()).build())
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AgentDefinition.builder().key(KEY).modelChannel(CHANNEL).build())
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AgentDefinition.builder().key(KEY).modelChannel(CHANNEL).tools(BLANK)
                .budget(budget()).build()).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anAgentDefinitionShouldFreezeItsToolAllowList() {
        AgentDefinition definition = AgentDefinition.builder().key(KEY).modelChannel(CHANNEL)
                .tools("search", "fetch", "search").budget(budget()).build();

        assertThat(definition.tools()).containsExactlyInAnyOrder("search", "fetch");
        assertThatThrownBy(() -> definition.tools().add("write")).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void anAgentDefinitionShouldDefaultToReactAndAnEmptyPrompt() {
        AgentDefinition definition = AgentDefinition.builder().key(KEY).modelChannel(CHANNEL).budget(budget()).build();

        assertThat(definition.mode()).isEqualTo(OrchestrationMode.REACT);
        assertThat(definition.systemPrompt()).isEmpty();
        assertThat(definition.tools()).isEmpty();
        assertThat(definition.defaultBusyPolicy()).isEqualTo(BusyPolicy.FOLLOW_UP);
        assertThat(definition.noProgressTurns()).isEqualTo(AgentDefinition.DEFAULT_NO_PROGRESS_TURNS);
        assertThatThrownBy(() -> AgentDefinition.builder().key(KEY).modelChannel(CHANNEL).budget(budget())
                .noProgressTurns(0).build()).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anOutcomeShouldOnlyDescribeAFinishedRun() {
        assertThat(outcome(RunStatus.COMPLETED).succeeded()).isTrue();
        assertThat(outcome(RunStatus.FAILED).succeeded()).isFalse();
        assertThatThrownBy(() -> outcome(RunStatus.RUNNING)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anEventIdentifierShouldJoinTheSessionAndTheSequence() {
        SessionId sessionId = new SessionId("s1");
        RunId runId = new RunId("r1");
        AgentEvent.RunStarted started = new AgentEvent.RunStarted(sessionId, 2L, runId);

        assertThat(started.eventId()).isEqualTo("s1:2");
        assertThat(started.sessionId()).isEqualTo(sessionId);
        assertThat(started.seq()).isEqualTo(2L);
        assertThat(started.runId()).isEqualTo(runId);
    }
}
