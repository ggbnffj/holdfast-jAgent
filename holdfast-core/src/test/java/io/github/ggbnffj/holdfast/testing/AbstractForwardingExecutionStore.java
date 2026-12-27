package io.github.ggbnffj.holdfast.testing;

import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.BlobRecord;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ReconciliationRecord;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunWaitRecord;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SignalDelivery;
import io.github.ggbnffj.holdfast.port.TaskRecord;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * 转发型存储包装的基类：把二期新增的读取与外部写入原样交给被包装的存储。
 *
 * 测试接缝说明：
 * 一期的测试装饰器只需要覆盖少量方法，二期给端口加了新操作之后，从这里继承就不必逐个补齐。
 * 子类继续实现一期的方法，并按需覆盖这里的新操作。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public abstract class AbstractForwardingExecutionStore implements ExecutionStore {

    /** 被包住的执行存储。 */
    protected final ExecutionStore delegate;

    /**
     * 包住一个执行存储。
     *
     * @param delegate 被包住的执行存储
     */
    protected AbstractForwardingExecutionStore(ExecutionStore delegate) {
        this.delegate = Objects.requireNonNull(delegate, "被包住的执行存储不能为空");
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @return 被包装的存储是否具备配额绑定确认能力
     */
    @Override
    public boolean supportsQuotaBinding() {
        return delegate.supportsQuotaBinding();
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param reservationId 临时配额预占凭据
     * @return 关联的运行记录
     */
    @Override
    public Optional<RunRecord> runByQuotaReservation(String reservationId) {
        return delegate.runByQuotaReservation(reservationId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId 运行标识
     * @return 确认成功时为 true
     */
    @Override
    public boolean markQuotaBound(RunId runId) {
        return delegate.markQuotaBound(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId 运行标识
     * @return 清除成功时为 true
     */
    @Override
    public boolean clearQuotaBinding(RunId runId) {
        return delegate.clearQuotaBinding(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param limit 最多取几条
     * @return 等待配额绑定的运行记录
     */
    @Override
    public List<RunRecord> runsPendingQuotaBinding(int limit) {
        return delegate.runsPendingQuotaBinding(limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId      运行标识
     * @param finishedAt 结束时间
     * @return 本次调用把运行安全收口时为 true
     */
    @Override
    public boolean closeUnboundQuotaRun(RunId runId, Instant finishedAt) {
        return delegate.closeUnboundQuotaRun(runId, finishedAt);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId 原运行标识
     * @return 后继运行
     */
    @Override
    public Optional<RunRecord> successorOf(RunId runId) {
        return delegate.successorOf(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId 原运行标识
     * @return 对账记录
     */
    @Override
    public List<ReconciliationRecord> reconciliations(RunId runId) {
        return delegate.reconciliations(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId  原运行标识
     * @param callId 调用标识
     * @return 对账记录
     */
    @Override
    public Optional<ReconciliationRecord> reconciliation(RunId runId, String callId) {
        return delegate.reconciliation(runId, callId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param scopeRef 作用域引用
     * @param from     受理时间下界
     * @param to       受理时间上界
     * @param limit    最多取几条
     * @return 待对账运行
     */
    @Override
    public List<RunRecord> pendingReconciliations(String scopeRef, Instant from, Instant to, int limit) {
        return delegate.pendingReconciliations(scopeRef, from, to, limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param scopeRef       作用域引用
     * @param from           受理时间下界，可空
     * @param to             受理时间上界，可空
     * @param afterCreatedAt 游标的受理时间，第一页为空
     * @param afterRunId     游标的运行标识，第一页为空
     * @param limit          最多取几条
     * @return 待对账的运行记录
     */
    @Override
    public List<RunRecord> pendingReconciliations(String scopeRef, Instant from, Instant to, Instant afterCreatedAt,
            RunId afterRunId, int limit) {
        return delegate.pendingReconciliations(scopeRef, from, to, afterCreatedAt, afterRunId, limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param scopeRef 作用域引用
     * @param decision 裁决
     * @param from     决定时间下界
     * @param to       决定时间上界
     * @param limit    最多取几条
     * @return 对账记录
     */
    @Override
    public List<ReconciliationRecord> queryReconciliations(String scopeRef, ReconciliationDecision decision,
            Instant from, Instant to, int limit) {
        return delegate.queryReconciliations(scopeRef, decision, from, to, limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param record 对账记录
     * @return 本次写入生效时为 true
     */
    @Override
    public boolean recordReconciliationDecision(ReconciliationRecord record) {
        return delegate.recordReconciliationDecision(record);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param sessionId  所属会话
     * @param agentKey   任务使用的智能体
     * @param callerRef  调用者标识
     * @param scopeRef   作用域引用
     * @param goal       业务目标
     * @param acceptance 验收条件
     * @param createdAt  创建时间
     * @return 带标识的任务记录
     */
    @Override
    public TaskRecord createTask(SessionId sessionId, String agentKey, String callerRef, String scopeRef,
            String goal, String acceptance, Instant createdAt) {
        return delegate.createTask(sessionId, agentKey, callerRef, scopeRef, goal, acceptance, createdAt);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param taskId 任务标识
     * @return 任务记录
     */
    @Override
    public Optional<TaskRecord> task(String taskId) {
        return delegate.task(taskId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param sessionId 会话标识
     * @return 任务记录
     */
    @Override
    public Optional<TaskRecord> taskBySession(SessionId sessionId) {
        return delegate.taskBySession(sessionId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param taskId   任务标识
     * @param closedAt 关闭时间
     * @return 首次关闭时为 true
     */
    @Override
    public boolean closeTask(String taskId, Instant closedAt) {
        return delegate.closeTask(taskId, closedAt);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param sessionId 会话标识
     * @param limit     最多取几条
     * @return 运行记录
     */
    @Override
    public List<RunRecord> runsBySession(SessionId sessionId, int limit) {
        return delegate.runsBySession(sessionId, limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param scopeRef 作用域引用
     * @param limit    最多取几条
     * @return 任务记录
     */
    @Override
    public List<TaskRecord> tasks(String scopeRef, int limit) {
        return delegate.tasks(scopeRef, limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId 运行标识
     * @return 等待记录
     */
    @Override
    public Optional<RunWaitRecord> runWait(RunId runId) {
        return delegate.runWait(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param now   当前时间
     * @param limit 最多取几条
     * @return 到期的等待记录
     */
    @Override
    public List<RunWaitRecord> dueRunWaits(Instant now, int limit) {
        return delegate.dueRunWaits(now, limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId     运行标识
     * @param signalKey 信号键
     * @param at        投递时间
     * @return 投递结论
     */
    @Override
    public SignalDelivery deliverSignal(RunId runId, String signalKey, Instant at) {
        return delegate.deliverSignal(runId, signalKey, at);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId    运行标识
     * @param status   关闭后的等待状态
     * @param closedAt 关闭时间
     * @return 本次关闭了一个未关闭的等待时为 true
     */
    @Override
    public boolean closeRunWait(RunId runId, String status, Instant closedAt) {
        return delegate.closeRunWait(runId, status, closedAt);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId      运行标识
     * @param finishedAt 结束时刻
     * @return 本次把运行推进到已取消时为 true
     */
    @Override
    public boolean cancelWaiting(RunId runId, Instant finishedAt) {
        return delegate.cancelWaiting(runId, finishedAt);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId 运行标识
     * @return 审批记录列表
     */
    @Override
    public List<ApprovalRecord> approvals(RunId runId) {
        return delegate.approvals(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param scopeRef 作用域引用
     * @param limit    最多取几条
     * @return 待确认的审批记录
     */
    @Override
    public List<ApprovalRecord> pendingApprovals(String scopeRef, int limit) {
        return delegate.pendingApprovals(scopeRef, limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param scopeRef 作用域引用
     * @param status   审批状态，可空
     * @param from     创建时间下界，可空
     * @param to       创建时间上界，可空
     * @param limit    最多取几条
     * @return 审批记录
     */
    @Override
    public List<ApprovalRecord> queryApprovals(String scopeRef, ApprovalStatus status, Instant from, Instant to,
            int limit) {
        return delegate.queryApprovals(scopeRef, status, from, to, limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param scopeRef       作用域引用
     * @param status         审批状态，可空
     * @param from           创建时间下界，可空
     * @param to             创建时间上界，可空
     * @param afterCreatedAt 游标的创建时间，第一页为空
     * @param afterRunId     游标的运行标识，第一页为空
     * @param afterCallId    游标的调用标识，第一页为空
     * @param limit          最多取几条
     * @return 审批记录
     */
    @Override
    public List<ApprovalRecord> queryApprovals(String scopeRef, ApprovalStatus status, Instant from, Instant to,
            Instant afterCreatedAt, RunId afterRunId, String afterCallId, int limit) {
        return delegate.queryApprovals(scopeRef, status, from, to, afterCreatedAt, afterRunId, afterCallId, limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId       运行标识
     * @param callId      调用标识
     * @param status      决定后的状态
     * @param approverRef 审批人标识
     * @param reason      决定理由
     * @param decidedAt   决定时间
     * @return 本次调用把审批推进到终态时为 true
     */
    @Override
    public boolean recordApprovalDecision(RunId runId, String callId, ApprovalStatus status, String approverRef,
            String reason, Instant decidedAt) {
        return delegate.recordApprovalDecision(runId, callId, status, approverRef, reason, decidedAt);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param attempt 尝试记录
     */
    @Override
    public void appendRunAttempt(RunAttemptRecord attempt) {
        delegate.appendRunAttempt(attempt);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId 运行标识
     * @return 尝试记录列表
     */
    @Override
    public List<RunAttemptRecord> runAttempts(RunId runId) {
        return delegate.runAttempts(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param cutoff 截止时刻
     * @return 删除的尝试记录数
     */
    @Override
    public int deleteRunAttemptsBefore(Instant cutoff) {
        return delegate.deleteRunAttemptsBefore(cutoff);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param cutoff 截止时刻
     * @param limit  单次最多删除几行
     * @return 删除的尝试记录数
     */
    @Override
    public int deleteRunAttemptsBefore(Instant cutoff, int limit) {
        return delegate.deleteRunAttemptsBefore(cutoff, limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @return 配额用量
     */
    @Override
    public Optional<QuotaUsage> quotaUsage(String scopeRef, Instant periodStart) {
        return delegate.quotaUsage(scopeRef, periodStart);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param scopeRef    作用域引用
     * @param callerRef   调用者标识
     * @param periodStart 周期起点
     * @param runs        运行次数增量
     * @param tokens      token 数增量
     * @param updatedAt   更新时间
     * @return 累加后的配额用量
     */
    @Override
    public QuotaUsage addQuotaUsage(String scopeRef, String callerRef, Instant periodStart, int runs, long tokens,
            Instant updatedAt) {
        return delegate.addQuotaUsage(scopeRef, callerRef, periodStart, runs, tokens, updatedAt);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param blob 大对象记录
     * @return 本次写入了一个新大对象时为 true
     */
    @Override
    public boolean saveBlob(BlobRecord blob) {
        return delegate.saveBlob(blob);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param sha256 内容哈希
     * @return 大对象记录
     */
    @Override
    public Optional<BlobRecord> blob(String sha256) {
        return delegate.blob(sha256);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param sha256 内容哈希
     * @return 删除了一行时为 true
     */
    @Override
    public boolean deleteBlob(String sha256) {
        return delegate.deleteBlob(sha256);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     *
     * @param runId  运行标识
     * @param nodeId 节点或阶段标识
     * @return 条目列表
     */
    @Override
    public List<Entry> entriesByNode(RunId runId, String nodeId) {
        return delegate.entriesByNode(runId, nodeId);
    }
}
