package io.github.ggbnffj.holdfast.testing;

import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.ExecutionStore.UpdateProgress;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 提交记录器：包住一个执行存储，记下每一次成功的过闸提交里有哪些写入。
 *
 * 职责说明：
 * 用来守住「只有仅改动进度的提交可以延迟」：测试可以从记录里看出哪些提交只包含 UpdateProgress，
 * 哪些提交带了条目、运行状态或释放执行权。另有一个闩，第一次出现只含进度的提交时放开，
 * 测试据此等待延迟落库发生，不用轮询或睡眠。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class CommitRecordingStore implements ExecutionStore {

    private final ExecutionStore delegate;
    private final List<List<Write>> commits = new CopyOnWriteArrayList<>();
    private final List<List<Write>> progressOnly = new CopyOnWriteArrayList<>();
    private final CountDownLatch progressWritten = new CountDownLatch(1);
    private final AtomicInteger entriesReads = new AtomicInteger();
    private final Map<SessionId, HolderToken> holders = new HashMap<>();
    private final List<String> holderViolations = new CopyOnWriteArrayList<>();
    private final List<Long> commitDurationsNanos = new CopyOnWriteArrayList<>();

    /**
     * 包住一个执行存储。
     *
     * @param delegate 被包装的存储
     */
    public CommitRecordingStore(ExecutionStore delegate) {
        this.delegate = delegate;
    }

    /**
     * 记下提交内容，再原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public boolean renew(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        return delegate.renew(sessionId, runId, token, lease);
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
     * 记下提交内容，再原样转给被包装的存储。接口说明见执行存储端口。
     */
    @Override
    public boolean commit(SessionId sessionId, RunId runId, HolderToken token, Duration lease, List<Write> writes) {
        long started = System.nanoTime();
        boolean committed = delegate.commit(sessionId, runId, token, lease, writes);
        if (committed) {
            commitDurationsNanos.add(System.nanoTime() - started);
            synchronized (holders) {
                HolderToken current = holders.get(sessionId);
                if (current == null || !current.equals(token)) {
                    holderViolations.add("会话 " + sessionId.value() + " 的提交令牌是 " + token.value()
                            + "，当前持有者是 " + (current == null ? "无" : current.value()));
                }
                if (writes.stream().anyMatch(write -> write instanceof ReleaseExecutionRight)) {
                    holders.remove(sessionId);
                }
            }
            List<Write> copy = List.copyOf(writes);
            commits.add(copy);
            if (!copy.isEmpty() && copy.stream().allMatch(write -> write instanceof UpdateProgress)) {
                progressOnly.add(copy);
                progressWritten.countDown();
            }
        }
        return committed;
    }

    /**
     * 记下一次成功获取执行权。
     *
     * @param sessionId 会话标识
     * @param runId     运行标识
     * @param token     持有者令牌
     * @param lease     租约时长
     * @return 获取结果
     */
    @Override
    public boolean acquire(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        boolean acquired = delegate.acquire(sessionId, runId, token, lease);
        if (acquired) {
            synchronized (holders) {
                holders.put(sessionId, token);
            }
        }
        return acquired;
    }

    /**
     * 成功提交里出现的持有者令牌与当前获取的令牌不一致的记录。
     *
     * @return 违规描述
     */
    public List<String> holderViolations() {
        return List.copyOf(holderViolations);
    }

    /**
     * 成功提交的耗时，按提交顺序，单位纳秒。
     *
     * @return 每次成功提交的耗时
     */
    public List<Long> commitDurationsNanos() {
        return List.copyOf(commitDurationsNanos);
    }

    /**
     * 等第一次只含进度的提交。
     *
     * @param timeout 最长等待时间
     * @return 在时限内出现时为 true
     */
    public boolean awaitProgress(Duration timeout) {
        try {
            return progressWritten.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 成功提交的全部内容，按提交顺序。
     *
     * @return 每次提交的写入列表
     */
    public List<List<Write>> commits() {
        return List.copyOf(commits);
    }

    /**
     * 只包含进度写入的成功提交。
     *
     * @return 每次提交的写入列表
     */
    public List<List<Write>> progressOnlyCommits() {
        return List.copyOf(progressOnly);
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
    public Optional<String> progress(RunId runId) {
        return delegate.progress(runId);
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
    public List<Entry> entries(SessionId sessionId, long afterSeq) {
        entriesReads.incrementAndGet();
        return delegate.entries(sessionId, afterSeq);
    }

    /**
     * 从这里读条目存储的次数，用来守住「获权时只读一次」。
     *
     * @return 读取次数
     */
    public int entriesReads() {
        return entriesReads.get();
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
}
