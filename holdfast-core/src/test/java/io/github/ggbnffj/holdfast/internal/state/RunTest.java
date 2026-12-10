package io.github.ggbnffj.holdfast.internal.state;

import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 运行聚合的规则测试：状态只能按状态机流转，计数只随回合累加。
 *
 * 测试接缝说明：
 * 纯内存对象，不涉及存储。重点验证设计 7.5 的状态机：排队中到运行中，经过收尾中才到终态，
 * 终态由结束原因决定；跳步、回头、在终态上继续干活都要被拒绝。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class RunTest {

    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    private static final String CALLER = "alice";
    private static final String INPUT = "你好";
    private static final int TWO_TURNS = 2;

    private static RunRecord recordWithStatus(RunStatus status) {
        return new RunRecord(new RunId("1"), new SessionId("1"), status, CALLER, null,
                new ConfigSnapshotHash("abc123"), INPUT, null, 0, 0, Usage.NONE, T0, null);
    }

    @Test
    void shouldMoveFromQueuedToRunningWhenTheExecutionRightIsAcquired() {
        Run run = Run.acquire(recordWithStatus(RunStatus.QUEUED));

        assertThat(run.record().status()).isEqualTo(RunStatus.RUNNING);
    }

    @Test
    void shouldRefuseToAcquireARunThatIsNotQueued() {
        assertThatThrownBy(() -> Run.acquire(recordWithStatus(RunStatus.RUNNING)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldPassThroughFinishingBeforeTheTerminalState() {
        Run finishing = Run.acquire(recordWithStatus(RunStatus.QUEUED)).beginFinishing();
        assertThat(finishing.record().status()).isEqualTo(RunStatus.FINISHING);

        Run completed = finishing.settle(FinishCause.GOAL_REACHED, T0);

        assertThat(completed.record().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(completed.record().finishCause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(completed.record().finishedAt()).isEqualTo(T0);
    }

    @Test
    void shouldSettleARunIntoTheTerminalStateImpliedByItsCause() {
        Run finishing = Run.acquire(recordWithStatus(RunStatus.QUEUED)).beginFinishing();

        assertThat(finishing.settle(FinishCause.CALL_FAILED, T0).record().status()).isEqualTo(RunStatus.FAILED);
        assertThat(finishing.settle(FinishCause.CANCELLED, T0).record().status()).isEqualTo(RunStatus.CANCELLED);
    }

    @Test
    void shouldCountTurnsAndAccumulateUsage() {
        Run run = Run.acquire(recordWithStatus(RunStatus.QUEUED)).recordTurn(new Usage(3, 5))
                .recordTurn(new Usage(2, 1));

        assertThat(run.record().turnCount()).isEqualTo(TWO_TURNS);
        assertThat(run.record().usage()).isEqualTo(new Usage(5, 6));
    }

    @Test
    void shouldAccumulateUsageWithoutCountingATurn() {
        Run run = Run.acquire(recordWithStatus(RunStatus.QUEUED)).recordTurn(new Usage(3, 5))
                .recordUsage(new Usage(2, 1));

        assertThat(run.record().turnCount()).isEqualTo(1);
        assertThat(run.record().usage()).isEqualTo(new Usage(5, 6));
    }

    @Test
    void shouldCountInterruptionsAndClearThemWhenANewStateIsCommitted() {
        Run interrupted = Run.restore(recordWithStatus(RunStatus.RUNNING)).interrupted();

        assertThat(interrupted.record().interruptions()).isEqualTo(1);
        assertThat(interrupted.recordTurn(new Usage(1, 1)).record().interruptions()).isZero();
        assertThat(Run.restore(interrupted.record()).recordUsage(new Usage(1, 1)).record().interruptions()).isZero();
    }

    @Test
    void shouldRefuseToSettleARunThatIsNotFinishing() {
        Run running = Run.acquire(recordWithStatus(RunStatus.QUEUED));

        assertThatThrownBy(() -> running.settle(FinishCause.GOAL_REACHED, T0))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldSuspendAndWakeWithoutCountingAnInterruption() {
        Run waiting = Run.acquire(recordWithStatus(RunStatus.QUEUED)).suspend();

        assertThat(waiting.record().status()).isEqualTo(RunStatus.WAITING);
        assertThat(Run.restore(waiting.record()).resume().record().status()).isEqualTo(RunStatus.RUNNING);
        assertThat(waiting.record().interruptions()).isZero();
    }

    @Test
    void shouldSettleAWaitingRunDirectlyOnCancellationOrFailure() {
        Run waiting = Run.acquire(recordWithStatus(RunStatus.QUEUED)).suspend();

        assertThat(waiting.settleWaiting(FinishCause.CANCELLED, T0).record().status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(waiting.settleWaiting(FinishCause.INPUT_TIMEOUT, T0).record().status()).isEqualTo(RunStatus.FAILED);
        assertThat(waiting.settleWaiting(FinishCause.INPUT_TIMEOUT, T0).record().finishCause())
                .isEqualTo(FinishCause.INPUT_TIMEOUT);
    }

    @Test
    void shouldRefuseIllegalTransitionsIntoAndOutOfWaiting() {
        assertThatThrownBy(() -> Run.acquire(recordWithStatus(RunStatus.QUEUED)).settleWaiting(
                FinishCause.CANCELLED, T0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> Run.restore(recordWithStatus(RunStatus.WAITING)).suspend())
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> Run.acquire(recordWithStatus(RunStatus.QUEUED)).beginFinishing().resume())
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldRefuseFurtherWorkOnceTheResultIsSettled() {
        Run completed = Run.acquire(recordWithStatus(RunStatus.QUEUED)).beginFinishing()
                .settle(FinishCause.GOAL_REACHED, T0);

        assertThatThrownBy(() -> completed.recordTurn(new Usage(1, 1))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> completed.recordUsage(new Usage(1, 1))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(completed::beginFinishing).isInstanceOf(IllegalStateException.class);
    }
}
