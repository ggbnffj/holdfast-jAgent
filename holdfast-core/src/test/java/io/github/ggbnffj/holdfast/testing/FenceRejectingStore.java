package io.github.ggbnffj.holdfast.testing;

import io.github.ggbnffj.holdfast.port.AdmissionResult;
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
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * 故障注入装饰器：包住一个执行存储，让它拒绝指定序号的那一次过闸提交，其余照常。
 *
 * 职责说明：
 * 设计第 18 章要求出错点都在端口上，用装饰器包一层就能注入。过闸被拒意味着持有者失去了执行权，
 * 内核必须停在安全点。这里用来证明内核遇到拒绝后不再写入、也不释放别人的执行权。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class FenceRejectingStore implements ExecutionStore {

    private static final int NEVER = 0;

    private final ExecutionStore delegate;
    private int rejectedCommit = NEVER;
    private int commits;

    /**
     * 包住一个执行存储，默认不拒绝任何提交。
     *
     * @param delegate 被包装的存储
     */
    public FenceRejectingStore(ExecutionStore delegate) {
        this.delegate = delegate;
    }

    /**
     * 指定要拒绝的提交序号，从 1 开始。
     *
     * @param commitNumber 被拒绝的提交序号
     */
    public void rejectCommit(int commitNumber) {
        rejectedCommit = commitNumber;
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public SessionRecord createSession(String agentKey, String ownerRef, Instant createdAt) {
        return delegate.createSession(agentKey, ownerRef, createdAt);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public AdmissionResult admitRun(SessionId sessionId, RunDraft draft, int queueLimit) {
        return delegate.admitRun(sessionId, draft, queueLimit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> queuedRuns(int limit) {
        return delegate.queuedRuns(limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public List<ExecutionStore.ExpiredLease> expiredLeases(int limit) {
        return delegate.expiredLeases(limit);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public boolean entriesCompatible(SessionId sessionId) {
        return delegate.entriesCompatible(sessionId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> findRun(IdempotencyKey key) {
        return delegate.findRun(key);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public int queuedPosition(RunId runId) {
        return delegate.queuedPosition(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> activeRun(SessionId sessionId) {
        return delegate.activeRun(sessionId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public boolean appendRunInput(RunId runId, String text, Instant createdAt) {
        return delegate.appendRunInput(runId, text, createdAt);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public List<RunInputRecord> unconsumedRunInputs(RunId runId) {
        return delegate.unconsumedRunInputs(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public boolean acquire(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        return delegate.acquire(sessionId, runId, token, lease);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public boolean renew(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        return delegate.renew(sessionId, runId, token, lease);
    }

    /**
     * 先数提交次数，命中要拒绝的序号就返回 false，其余原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public boolean commit(SessionId sessionId, RunId runId, HolderToken token, Duration lease, List<Write> writes) {
        commits++;
        if (commits == rejectedCommit) {
            return false;
        }
        return delegate.commit(sessionId, runId, token, lease, writes);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public Optional<SessionRecord> session(SessionId sessionId) {
        return delegate.session(sessionId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> run(RunId runId) {
        return delegate.run(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> nextQueuedRun(SessionId sessionId) {
        return delegate.nextQueuedRun(sessionId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public boolean requestCancel(RunId runId, Instant at) {
        return delegate.requestCancel(runId, at);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public boolean cancelRequested(RunId runId) {
        return delegate.cancelRequested(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public boolean cancelQueued(RunId runId, Instant finishedAt) {
        return delegate.cancelQueued(runId, finishedAt);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public Optional<String> progress(RunId runId) {
        return delegate.progress(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public List<Entry> entries(SessionId sessionId, long afterSeq) {
        return delegate.entries(sessionId, afterSeq);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public List<ToolLedgerRecord> toolCalls(RunId runId) {
        return delegate.toolCalls(runId);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public boolean saveConfigSnapshot(ConfigSnapshot snapshot) {
        return delegate.saveConfigSnapshot(snapshot);
    }

    /**
     * 原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public Optional<ConfigSnapshot> configSnapshot(ConfigSnapshotHash hash) {
        return delegate.configSnapshot(hash);
    }

    /**
     * 截至目前收到的过闸提交次数，包括被拒绝的那一次。
     *
     * @return 提交次数
     */
    public int commits() {
        return commits;
    }
}
