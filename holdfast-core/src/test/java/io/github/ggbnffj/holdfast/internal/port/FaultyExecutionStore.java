package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunInputRecord;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.testing.AbstractForwardingExecutionStore;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 故障注入装饰器：包住一个执行存储，按测试要求在提交或读取时注入存储错误。
 *
 * 测试接缝说明：
 * 提交故障分两种：提交之前断连，委托没有执行，写入确定没有发生；提交之后断连，委托已经提交，结果未知。
 * 读取故障可选，注入后 run、entries、toolCalls 三个读入口抛出存储错误。计数器记录提交总次数，测试据此
 * 确认内核没有原地重试。只用于测试。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class FaultyExecutionStore extends AbstractForwardingExecutionStore {

    /**
     * 提交故障的位置。
     */
    public enum CommitFault {

        /** 提交之前断连，写入确定没有发生。 */
        BEFORE,

        /** 提交之后断连，写入已经发生但结果未知。 */
        AFTER
    }

    /** 提交总次数。 */
    private final AtomicInteger commits = new AtomicInteger();

    /** 从第几次提交开始注入故障，从 1 起；负数表示不注入。 */
    private volatile int failFromCommit = -1;

    /** 还要注入几次提交故障。 */
    private volatile int failCommitCount;

    /** 提交故障的位置。 */
    private volatile CommitFault commitFault = CommitFault.BEFORE;

    /** 是否让读入口抛出存储错误。 */
    private volatile boolean failReads;

    /** 下一次审批裁决写入要注入的故障，为空表示不注入。 */
    private volatile CommitFault decisionFault;

    /**
     * 包住一个执行存储。
     *
     * @param delegate 被包住的执行存储
     */
    public FaultyExecutionStore(ExecutionStore delegate) {
        super(delegate);
    }

    /**
     * 从指定的提交序号开始注入若干次提交故障。
     *
     * @param commitNumber 从第几次提交开始，从 1 起
     * @param count        注入几次
     * @param fault        故障位置
     */
    public synchronized void failCommits(int commitNumber, int count, CommitFault fault) {
        failFromCommit = commitNumber;
        failCommitCount = count;
        commitFault = Objects.requireNonNull(fault, "提交故障位置不能为空");
    }

    /**
     * 在下一次审批裁决写入上注入一次断连：BEFORE 表示写入之前断连，结果确定没有落库；
     * AFTER 表示写入之后断连，审批已经改成终态但调用方看到错误。
     *
     * @param fault 故障位置
     */
    public synchronized void failNextDecision(CommitFault fault) {
        decisionFault = Objects.requireNonNull(fault, "审批裁决故障位置不能为空");
    }

    /**
     * 清除全部注入的故障。
     */
    public synchronized void heal() {
        failFromCommit = -1;
        failCommitCount = 0;
        failReads = false;
        decisionFault = null;
    }

    /**
     * 让读入口是否抛出存储错误。
     *
     * @param enabled 为 true 时 run、entries 与 toolCalls 抛出存储错误
     */
    public void failReads(boolean enabled) {
        this.failReads = enabled;
    }

    /**
     * 提交总次数。
     *
     * @return 提交次数
     */
    public int commits() {
        return commits.get();
    }

    /**
     * 取这次提交要注入的故障。
     *
     * @param number 提交序号，从 1 起
     * @return 要注入的故障，不注入时为空
     */
    private synchronized CommitFault faultFor(int number) {
        if (failCommitCount <= 0 || failFromCommit < 0 || number < failFromCommit) {
            return null;
        }
        failCommitCount--;
        return commitFault;
    }

    /**
     * 读入口的故障检查。
     */
    private void checkRead() {
        if (failReads) {
            throw new StorageException("注入的存储错误：读取失败");
        }
    }

    /**
     * 过闸提交，按配置注入提交前或提交后的断连。接口说明见执行存储端口。
     */
    @Override
    public boolean commit(SessionId sessionId, RunId runId, HolderToken token, Duration lease, List<Write> writes) {
        CommitFault fault = faultFor(commits.incrementAndGet());
        if (fault == CommitFault.BEFORE) {
            throw new StorageException("注入的存储错误：提交前断连");
        }
        boolean committed = delegate.commit(sessionId, runId, token, lease, writes);
        if (fault == CommitFault.AFTER) {
            throw new StorageException("注入的存储错误：提交后断连");
        }
        return committed;
    }

    /**
     * 写入审批裁决，按配置注入写入前或写入后的断连。接口说明见执行存储端口。
     */
    @Override
    public boolean recordApprovalDecision(RunId runId, String callId, ApprovalStatus status, String approverRef,
            String reason, Instant decidedAt) {
        CommitFault fault = takeDecisionFault();
        if (fault == CommitFault.BEFORE) {
            throw new StorageException("注入的存储错误：审批裁决写入前断连");
        }
        boolean applied = delegate.recordApprovalDecision(runId, callId, status, approverRef, reason, decidedAt);
        if (fault == CommitFault.AFTER) {
            throw new StorageException("注入的存储错误：审批裁决写入后断连");
        }
        return applied;
    }

    /**
     * 取走这次审批裁决要注入的故障。
     *
     * @return 要注入的故障，不注入时为空
     */
    private synchronized CommitFault takeDecisionFault() {
        CommitFault fault = decisionFault;
        decisionFault = null;
        return fault;
    }

    /**
     * 读运行，可选注入读取故障。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> run(RunId runId) {
        checkRead();
        return delegate.run(runId);
    }

    /**
     * 读条目，可选注入读取故障。接口说明见执行存储端口。
     */
    @Override
    public List<Entry> entries(SessionId sessionId, long afterSeq) {
        checkRead();
        return delegate.entries(sessionId, afterSeq);
    }

    /**
     * 读台账，可选注入读取故障。接口说明见执行存储端口。
     */
    @Override
    public List<ToolLedgerRecord> toolCalls(RunId runId) {
        checkRead();
        return delegate.toolCalls(runId);
    }

    /**
     * 创建会话。接口说明见执行存储端口。
     */
    @Override
    public SessionRecord createSession(String agentKey, String ownerRef, Instant createdAt) {
        return delegate.createSession(agentKey, ownerRef, createdAt);
    }

    /**
     * 受理运行。接口说明见执行存储端口。
     */
    @Override
    public AdmissionResult admitRun(SessionId sessionId, RunDraft draft, int queueLimit) {
        return delegate.admitRun(sessionId, draft, queueLimit);
    }

    /**
     * 取排队中的运行。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> queuedRuns(int limit) {
        return delegate.queuedRuns(limit);
    }

    /**
     * 取租约过期的会话。接口说明见执行存储端口。
     */
    @Override
    public List<ExpiredLease> expiredLeases(int limit) {
        return delegate.expiredLeases(limit);
    }

    /**
     * 条目结构版本是否可迁移。接口说明见执行存储端口。
     */
    @Override
    public boolean entriesCompatible(SessionId sessionId) {
        return delegate.entriesCompatible(sessionId);
    }

    /**
     * 按幂等键读运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> findRun(IdempotencyKey key) {
        return delegate.findRun(key);
    }

    /**
     * 前面的排队数。接口说明见执行存储端口。
     */
    @Override
    public int queuedPosition(RunId runId) {
        return delegate.queuedPosition(runId);
    }

    /**
     * 会话当前握有执行权的运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> activeRun(SessionId sessionId) {
        return delegate.activeRun(sessionId);
    }

    /**
     * 追加收件箱输入。接口说明见执行存储端口。
     */
    @Override
    public boolean appendRunInput(RunId runId, String text, Instant createdAt) {
        return delegate.appendRunInput(runId, text, createdAt);
    }

    /**
     * 读未取走的收件箱输入。接口说明见执行存储端口。
     */
    @Override
    public List<RunInputRecord> unconsumedRunInputs(RunId runId) {
        return delegate.unconsumedRunInputs(runId);
    }

    /**
     * 获取执行权。接口说明见执行存储端口。
     */
    @Override
    public boolean acquire(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        return delegate.acquire(sessionId, runId, token, lease);
    }

    /**
     * 续租。接口说明见执行存储端口。
     */
    @Override
    public boolean renew(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        return delegate.renew(sessionId, runId, token, lease);
    }

    /**
     * 读会话。接口说明见执行存储端口。
     */
    @Override
    public Optional<SessionRecord> session(SessionId sessionId) {
        return delegate.session(sessionId);
    }

    /**
     * 读生成中文本。接口说明见执行存储端口。
     */
    @Override
    public Optional<String> progress(RunId runId) {
        return delegate.progress(runId);
    }

    /**
     * 取会话下一个排队中的运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> nextQueuedRun(SessionId sessionId) {
        return delegate.nextQueuedRun(sessionId);
    }

    /**
     * 登记取消请求。接口说明见执行存储端口。
     */
    @Override
    public boolean requestCancel(RunId runId, Instant at) {
        return delegate.requestCancel(runId, at);
    }

    /**
     * 是否已经登记取消请求。接口说明见执行存储端口。
     */
    @Override
    public boolean cancelRequested(RunId runId) {
        return delegate.cancelRequested(runId);
    }

    /**
     * 取消排队中的运行。接口说明见执行存储端口。
     */
    @Override
    public boolean cancelQueued(RunId runId, Instant finishedAt) {
        return delegate.cancelQueued(runId, finishedAt);
    }

    /**
     * 保存配置快照。接口说明见执行存储端口。
     */
    @Override
    public boolean saveConfigSnapshot(ConfigSnapshot snapshot) {
        return delegate.saveConfigSnapshot(snapshot);
    }

    /**
     * 读配置快照。接口说明见执行存储端口。
     */
    @Override
    public Optional<ConfigSnapshot> configSnapshot(ConfigSnapshotHash hash) {
        return delegate.configSnapshot(hash);
    }
}
