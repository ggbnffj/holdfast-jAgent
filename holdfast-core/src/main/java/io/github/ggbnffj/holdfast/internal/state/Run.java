package io.github.ggbnffj.holdfast.internal.state;

import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.Usage;

import java.time.Instant;
import java.util.Objects;

/**
 * 运行聚合：一次运行的状态与它的流转规则。
 *
 * 职责说明：
 * 运行记录是数据的载体，流转规则写在这里。每次流转都返回一个新的运行，旧的不受影响。
 * 获得执行权后从排队中到运行中；回合结束时累加计数；结果已定后先进入收尾中，再按结束原因进入终态。
 *
 * 约束说明：
 * 只存在于内存里，并且只在持有者握有执行权期间有意义。落库由持有者通过过闸提交完成。
 * 属于内核内部，不在公开面上，供运行层使用。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class Run {

    /** 运行不在运行中却要记录回合时报告的原因。 */
    private static final String TURN_REJECTED = "只有运行中的运行才能记录回合，实际是 ";

    /** 运行不在运行中却要记录用量时报告的原因。 */
    private static final String USAGE_REJECTED = "只有运行中的运行才能记录用量，实际是 ";

    /** 每记录一个回合，回合数加一。 */
    private static final int ONE_TURN = 1;

    /** 成功提交新状态之后的被打断次数。 */
    private static final int NO_INTERRUPTIONS = 0;

    /** 当前的运行记录。 */
    private final RunRecord record;

    /**
     * 用一条运行记录构造。
     *
     * @param record 运行记录
     */
    private Run(RunRecord record) {
        this.record = record;
    }

    /**
     * 用一条已经落库的运行记录恢复聚合：供接管者重建状态、从收尾中直接走结束路径，或转入恢复中之前使用。
     * 不做状态流转。
     *
     * @param record 运行记录
     * @return 包住这条记录的运行
     */
    public static Run restore(RunRecord record) {
        return new Run(Objects.requireNonNull(record, "运行记录不能为空"));
    }

    /**
     * 持有者获得执行权：从排队中流转到运行中。
     *
     * @param queued 排队中的运行记录
     * @return 运行中的运行
     * @throws IllegalStateException 运行不在排队中
     */
    public static Run acquire(RunRecord queued) {
        RunStatusMachine.requireTransition(queued.status(), RunStatus.RUNNING);
        return new Run(withStatus(queued, RunStatus.RUNNING));
    }

    /**
     * 接管者获权：从运行中或排队中流转到恢复中，随后从存储重建。
     *
     * @return 恢复中的运行
     * @throws IllegalStateException 运行不在运行中或排队中
     */
    public Run beginRecovery() {
        RunStatusMachine.requireTransition(record.status(), RunStatus.RECOVERING);
        return new Run(withStatus(record, RunStatus.RECOVERING));
    }

    /**
     * 重建完成：从恢复中或挂起中流转到运行中，接着续跑。
     *
     * @return 运行中的运行
     * @throws IllegalStateException 运行不在恢复中或挂起中
     */
    public Run resume() {
        RunStatusMachine.requireTransition(record.status(), RunStatus.RUNNING);
        return new Run(withStatus(record, RunStatus.RUNNING));
    }

    /**
     * 挂起：从运行中流转到挂起中，交出执行权与线程。等待条件另行落库，不在运行行上保存。
     *
     * @return 挂起中的运行
     * @throws IllegalStateException 运行不在运行中
     */
    public Run suspend() {
        RunStatusMachine.requireTransition(record.status(), RunStatus.WAITING);
        return new Run(withStatus(record, RunStatus.WAITING));
    }

    /**
     * 挂起中直接结束：截止时间先到、且策略要求结束运行，或唤醒后发现不能再续跑。
     *
     * @param cause 结束原因
     * @param at    结束时间
     * @return 终态的运行
     * @throws IllegalStateException 运行不在挂起中
     */
    public Run settleWaiting(FinishCause cause, Instant at) {
        RunStatus terminal = Objects.requireNonNull(cause, "结束原因不能为空").terminalStatus();
        RunStatusMachine.requireTransition(record.status(), terminal);
        RunRecord settled = new RunRecord(record.runId(), record.sessionId(), terminal, record.callerRef(),
                record.requestId(), record.configHash(), record.input(), cause, record.turnCount(),
                record.interruptions(), record.usage(), record.createdAt(), at,
                record.scopeRef(), record.resumeFromRunId(), record.resumeSeq(),
                record.quotaReservationId(), record.quotaBinding());
        return new Run(settled);
    }

    /**
     * 记一次被打断：进程死亡后由接管者调用，次数加一，其余字段不变。
     *
     * @return 次数加一后的运行
     */
    public Run interrupted() {
        RunRecord counted = new RunRecord(record.runId(), record.sessionId(), record.status(), record.callerRef(),
                record.requestId(), record.configHash(), record.input(), record.finishCause(), record.turnCount(),
                record.interruptions() + 1, record.usage(), record.createdAt(), record.finishedAt(),
                record.scopeRef(), record.resumeFromRunId(),
                record.resumeSeq(), record.quotaReservationId(), record.quotaBinding());
        return new Run(counted);
    }

    /**
     * 恢复中直接结束：版本不兼容、待对账或重试超限时，从恢复中进入结束原因对应的终态。不猜测、不续跑。
     *
     * @param cause 结束原因
     * @param at    结束时间
     * @return 终态的运行
     * @throws IllegalStateException 运行不在恢复中
     */
    public Run recoverySettled(FinishCause cause, Instant at) {
        RunStatus terminal = Objects.requireNonNull(cause, "结束原因不能为空").terminalStatus();
        RunStatusMachine.requireTransition(record.status(), terminal);
        RunRecord settled = new RunRecord(record.runId(), record.sessionId(), terminal, record.callerRef(),
                record.requestId(), record.configHash(), record.input(), cause, record.turnCount(),
                record.interruptions(), record.usage(), record.createdAt(), at,
                record.scopeRef(), record.resumeFromRunId(), record.resumeSeq(),
                record.quotaReservationId(), record.quotaBinding());
        return new Run(settled);
    }

    /**
     * 主动写回排队：优雅停机在安全点把运行交回队列，由别的实例接手。计数与用量原样保留。
     *
     * @return 排队中的运行
     * @throws IllegalStateException 运行不在运行中
     */
    public Run requeue() {
        RunStatusMachine.requireTransition(record.status(), RunStatus.QUEUED);
        return new Run(withStatus(record, RunStatus.QUEUED));
    }

    /**
     * 结果已定：从运行中流转到收尾中，等自己拥有的在途工作退出。
     *
     * @return 收尾中的运行
     * @throws IllegalStateException 运行不在运行中
     */
    public Run beginFinishing() {
        RunStatusMachine.requireTransition(record.status(), RunStatus.FINISHING);
        return new Run(withStatus(record, RunStatus.FINISHING));
    }

    /**
     * 按结束原因进入终态。终态由结束原因决定，两者的对应关系只在结束原因上写一份。
     *
     * @param cause 结束原因
     * @param at    结束时间
     * @return 终态的运行
     * @throws IllegalStateException 运行不在收尾中
     */
    public Run settle(FinishCause cause, Instant at) {
        RunStatus terminal = Objects.requireNonNull(cause, "结束原因不能为空").terminalStatus();
        RunStatusMachine.requireTransition(record.status(), terminal);
        RunRecord settled = new RunRecord(record.runId(), record.sessionId(), terminal, record.callerRef(),
                record.requestId(), record.configHash(), record.input(), cause, record.turnCount(),
                record.interruptions(), record.usage(), record.createdAt(), at,
                record.scopeRef(), record.resumeFromRunId(), record.resumeSeq(),
                record.quotaReservationId(), record.quotaBinding());
        return new Run(settled);
    }

    /**
     * 记录一个回合：回合数加一，用量累加。成功提交新状态之后被打断次数清零。
     *
     * @param turnUsage 这个回合的用量
     * @return 计数更新后的运行
     * @throws IllegalStateException 运行不在运行中
     */
    public Run recordTurn(Usage turnUsage) {
        if (record.status() != RunStatus.RUNNING) {
            throw new IllegalStateException(TURN_REJECTED + record.status());
        }
        RunRecord counted = new RunRecord(record.runId(), record.sessionId(), record.status(), record.callerRef(),
                record.requestId(), record.configHash(), record.input(), null, record.turnCount() + ONE_TURN,
                NO_INTERRUPTIONS, record.usage().plus(turnUsage), record.createdAt(), null, record.scopeRef(),
                record.resumeFromRunId(), record.resumeSeq(), record.quotaReservationId(), record.quotaBinding());
        return new Run(counted);
    }

    /**
     * 记录一笔不产生回合的用量，例如压缩时的摘要调用：只累加用量，不动回合数。成功提交新状态之后被打断次数清零。
     *
     * @param extraUsage 这笔用量
     * @return 用量更新后的运行
     * @throws IllegalStateException 运行不在运行中
     */
    public Run recordUsage(Usage extraUsage) {
        if (record.status() != RunStatus.RUNNING) {
            throw new IllegalStateException(USAGE_REJECTED + record.status());
        }
        RunRecord counted = new RunRecord(record.runId(), record.sessionId(), record.status(), record.callerRef(),
                record.requestId(), record.configHash(), record.input(), null, record.turnCount(),
                NO_INTERRUPTIONS, record.usage().plus(extraUsage), record.createdAt(), null, record.scopeRef(),
                record.resumeFromRunId(), record.resumeSeq(), record.quotaReservationId(), record.quotaBinding());
        return new Run(counted);
    }

    /**
     * 当前的运行记录。
     *
     * @return 运行记录
     */
    public RunRecord record() {
        return record;
    }

    /**
     * 复制一条运行记录，只换掉运行状态，并清掉与旧状态绑定的结束信息。
     *
     * @param source 源记录
     * @param status 新的运行状态
     * @return 换了状态的记录
     */
    private static RunRecord withStatus(RunRecord source, RunStatus status) {
        return new RunRecord(source.runId(), source.sessionId(), status, source.callerRef(), source.requestId(),
                source.configHash(), source.input(), null, source.turnCount(), source.interruptions(),
                source.usage(), source.createdAt(), null, source.scopeRef(), source.resumeFromRunId(),
                source.resumeSeq(), source.quotaReservationId(), source.quotaBinding());
    }
}
