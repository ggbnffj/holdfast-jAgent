package io.github.ggbnffj.holdfast.port;

import io.github.ggbnffj.holdfast.port.ExecutionStore.AppendEntry;
import io.github.ggbnffj.holdfast.port.ExecutionStore.AppendToolLedger;
import io.github.ggbnffj.holdfast.port.ExecutionStore.ConsumeRunInputs;
import io.github.ggbnffj.holdfast.port.ExecutionStore.FinishToolLedger;
import io.github.ggbnffj.holdfast.port.ExecutionStore.PermitToolLedger;
import io.github.ggbnffj.holdfast.port.ExecutionStore.ReleaseExecutionRight;
import io.github.ggbnffj.holdfast.port.ExecutionStore.RunDraft;
import io.github.ggbnffj.holdfast.port.ExecutionStore.UpdateProgress;
import io.github.ggbnffj.holdfast.port.ExecutionStore.UpdateRun;
import io.github.ggbnffj.holdfast.port.ExecutionStore.Write;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 执行存储的契约测试：内存适配器与 JDBC 适配器都跑这同一套。
 *
 * 测试接缝说明：
 * 子类只提供三样东西：一个空的存储、让存储自己的时钟走过一段长度的办法、以及一个只读探针。
 * 契约按决策记录 adr/0001 与 adr/0002 写：执行权记在会话行上，获取是带条件的更新，
 * 提交的第一句是过闸并顺带续租，过闸不通过则整批写入作废。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public abstract class AbstractExecutionStoreContract {

    /**
     * 契约测试统一使用的租约时长。
     */
    protected static final Duration LEASE = Duration.ofSeconds(30);

    /**
     * 契约测试统一使用的智能体键。
     */
    protected static final String AGENT_KEY = "assistant";

    /**
     * 契约测试统一使用的调用者。
     */
    protected static final String CALLER = "alice";

    private static final String INPUT = "你好";
    private static final String REQUEST_ID = "req-1";
    private static final ConfigSnapshotHash CONFIG = new ConfigSnapshotHash("abc123");
    private static final int TURN_ZERO = 0;
    private static final long FIRST_SEQ = 1L;
    private static final long SECOND_SEQ = 2L;
    private static final long THIRD_SEQ = 3L;
    private static final Duration TEN_SECONDS = Duration.ofSeconds(10);
    private static final Duration JUST_PAST_LEASE = LEASE.plusSeconds(1);
    private static final long JOIN_TIMEOUT_SECONDS = 5L;
    private static final String CALL_ONE = "c1";
    private static final String CALL_TWO = "c2";
    private static final String TOOL_NAME = "lookup";
    private static final long DURATION_MILLIS = 42L;
    private static final int QUEUE_LIMIT = 8;
    private static final int ONE_QUEUE_SLOT = 1;
    private static final String OTHER_INPUT = "另一句";

    /**
     * 提供一个空的存储。
     *
     * @return 存储适配器
     */
    protected abstract ExecutionStore store();

    /**
     * 让存储自己的时钟走过指定的长度。租约与过期的比较用的是数据库时钟，所以这里拨的是存储的时钟。
     *
     * @param duration 要走过的长度
     */
    protected abstract void elapse(Duration duration);

    /**
     * 只读探针：会话上当前是否有人握着未过期的执行权。
     *
     * @param sessionId 会话标识
     * @return 有未过期的租约时为 true
     */
    protected abstract boolean executionRightHeld(SessionId sessionId);

    /**
     * 建一个会话。
     *
     * @return 新建的会话记录
     */
    protected final SessionRecord newSession() {
        return store().createSession(AGENT_KEY, CALLER, Instant.EPOCH);
    }

    /**
     * 给会话受理一个排队中的运行。
     *
     * @param sessionId 会话标识
     * @return 受理后的运行记录
     */
    protected final RunRecord admit(SessionId sessionId) {
        RunDraft draft = new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH);
        return store().admitRun(sessionId, draft, QUEUE_LIMIT).run();
    }

    /**
     * 造一条用于写入的条目。
     *
     * @param sessionId 会话标识
     * @param runId     运行标识
     * @param seq       顺序号
     * @return 条目
     */
    protected final Entry entry(SessionId sessionId, RunId runId, long seq) {
        return new Entry(sessionId, runId, seq, TURN_ZERO, new EntryPayload.SessionCreated(AGENT_KEY));
    }

    /**
     * 造一条配置快照。
     *
     * @param hashValue 哈希文本
     * @return 配置快照
     */
    private static ConfigSnapshot configSnapshot(String hashValue) {
        return new ConfigSnapshot(new ConfigSnapshotHash(hashValue), AGENT_KEY, "你是助理。", "default",
                List.of("search"), "REACT", 12, 40, 40000L, Duration.ofMinutes(5), "FOLLOW_UP", 3,
                Map.of("search", "a".repeat(64)));
    }

    /**
     * 造一条待派发的台账行。
     *
     * @param run      所属运行
     * @param callId   调用标识
     * @param risk     风险等级
     * @param replaySafe 是否可重放
     * @return 台账行
     */
    protected final ToolLedgerRecord ledger(RunRecord run, String callId, RiskLevel risk, boolean replaySafe) {
        return new ToolLedgerRecord(run.runId(), callId, TOOL_NAME, risk, replaySafe, ToolLedgerStatus.PENDING,
                new ToolIdempotencyKey(run.runId(), callId), 0L);
    }

    @Test
    void shouldAllocateASessionIdentifier() {
        SessionRecord first = newSession();
        SessionRecord second = newSession();

        assertThat(first.sessionId()).isNotNull();
        assertThat(second.sessionId()).isNotEqualTo(first.sessionId());
        assertThat(store().session(first.sessionId())).contains(first);
    }

    @Test
    void shouldAdmitRunsAsQueuedInAdmissionOrder() {
        SessionRecord session = newSession();
        RunRecord first = admit(session.sessionId());
        RunRecord second = admit(session.sessionId());

        assertThat(first.runId()).isNotNull();
        assertThat(second.runId()).isNotEqualTo(first.runId());
        assertThat(first.status()).isEqualTo(RunStatus.QUEUED);
        assertThat(first.input()).isEqualTo(INPUT);
        assertThat(store().run(first.runId())).contains(first);
        assertThat(store().nextQueuedRun(session.sessionId())).contains(first);
    }

    @Test
    void shouldReturnTheExistingRunForTheSameKeyAndContent() {
        SessionRecord session = newSession();
        RunDraft keyed = new RunDraft(CALLER, REQUEST_ID, CONFIG, INPUT, Instant.EPOCH);

        AdmissionResult first = store().admitRun(session.sessionId(), keyed, QUEUE_LIMIT);
        AdmissionResult second = store().admitRun(session.sessionId(), keyed, QUEUE_LIMIT);

        assertThat(first.status()).isEqualTo(AdmissionResult.Status.CREATED);
        assertThat(second.status()).isEqualTo(AdmissionResult.Status.EXISTING);
        assertThat(second.run()).isEqualTo(first.run());
        assertThat(store().nextQueuedRun(session.sessionId())).contains(first.run());
    }

    @Test
    void shouldRejectTheSameKeyWithDifferentContent() {
        SessionRecord session = newSession();
        RunDraft keyed = new RunDraft(CALLER, REQUEST_ID, CONFIG, INPUT, Instant.EPOCH);
        AdmissionResult first = store().admitRun(session.sessionId(), keyed, QUEUE_LIMIT);

        RunDraft differentInput = new RunDraft(CALLER, REQUEST_ID, CONFIG, OTHER_INPUT, Instant.EPOCH);
        AdmissionResult conflict = store().admitRun(session.sessionId(), differentInput, QUEUE_LIMIT);

        assertThat(conflict.status()).isEqualTo(AdmissionResult.Status.CONFLICT);
        assertThat(conflict.run()).isEqualTo(first.run());
    }

    @Test
    void shouldReturnTheExistingRunForTheSameKeyUsedInAnotherSession() {
        SessionRecord first = newSession();
        SessionRecord second = newSession();
        RunDraft keyed = new RunDraft(CALLER, REQUEST_ID, CONFIG, INPUT, Instant.EPOCH);
        AdmissionResult created = store().admitRun(first.sessionId(), keyed, QUEUE_LIMIT);

        AdmissionResult existing = store().admitRun(second.sessionId(), keyed, QUEUE_LIMIT);

        assertThat(existing.status()).isEqualTo(AdmissionResult.Status.EXISTING);
        assertThat(existing.run()).isEqualTo(created.run());
    }

    @Test
    void shouldRejectTheSameKeyUsedInAnotherSessionWithDifferentContent() {
        SessionRecord first = newSession();
        SessionRecord second = newSession();
        RunDraft keyed = new RunDraft(CALLER, REQUEST_ID, CONFIG, INPUT, Instant.EPOCH);
        AdmissionResult created = store().admitRun(first.sessionId(), keyed, QUEUE_LIMIT);

        RunDraft different = new RunDraft(CALLER, REQUEST_ID, CONFIG, OTHER_INPUT, Instant.EPOCH);
        AdmissionResult conflict = store().admitRun(second.sessionId(), different, QUEUE_LIMIT);

        assertThat(conflict.status()).isEqualTo(AdmissionResult.Status.CONFLICT);
        assertThat(conflict.run()).isEqualTo(created.run());
    }

    @Test
    void shouldFindTheRunByItsIdempotencyKey() {
        SessionRecord session = newSession();
        RunDraft keyed = new RunDraft(CALLER, REQUEST_ID, CONFIG, INPUT, Instant.EPOCH);
        AdmissionResult created = store().admitRun(session.sessionId(), keyed, QUEUE_LIMIT);

        assertThat(store().findRun(IdempotencyKey.of(CALLER, REQUEST_ID))).contains(created.run());
        assertThat(store().findRun(IdempotencyKey.of(CALLER, "other"))).isEmpty();
    }

    @Test
    void shouldReportTheCurrentQueuePosition() {
        SessionRecord session = newSession();
        RunRecord first = admit(session.sessionId());
        RunRecord second = admit(session.sessionId());

        assertThat(store().queuedPosition(first.runId())).isZero();
        assertThat(store().queuedPosition(second.runId())).isEqualTo(1);
        assertThat(store().queuedPosition(new RunId("unknown"))).isZero();
    }

    @Test
    void shouldGrantTheExecutionRightOnlyToTheOldestQueuedRun() {
        SessionRecord session = newSession();
        RunRecord first = admit(session.sessionId());
        RunRecord second = admit(session.sessionId());
        HolderToken token = HolderToken.issue();

        assertThat(store().acquire(session.sessionId(), second.runId(), token, LEASE)).isFalse();
        assertThat(store().acquire(session.sessionId(), first.runId(), token, LEASE)).isTrue();
    }

    @Test
    void shouldNotDeduplicateWithoutARequestIdentifier() {
        SessionRecord session = newSession();
        RunDraft noKey = new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH);

        AdmissionResult first = store().admitRun(session.sessionId(), noKey, QUEUE_LIMIT);
        AdmissionResult second = store().admitRun(session.sessionId(), noKey, QUEUE_LIMIT);

        assertThat(first.status()).isEqualTo(AdmissionResult.Status.CREATED);
        assertThat(second.status()).isEqualTo(AdmissionResult.Status.CREATED);
        assertThat(second.run().runId()).isNotEqualTo(first.run().runId());
    }

    @Test
    void shouldRejectNewRunsWhenTheSessionQueueIsFull() {
        SessionRecord session = newSession();
        RunDraft firstDraft = new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH);
        store().admitRun(session.sessionId(), firstDraft, ONE_QUEUE_SLOT);

        RunDraft secondDraft = new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH);
        AdmissionResult full = store().admitRun(session.sessionId(), secondDraft, ONE_QUEUE_SLOT);

        assertThat(full.status()).isEqualTo(AdmissionResult.Status.QUEUE_FULL);
        RunDraft keyed = new RunDraft(CALLER, REQUEST_ID, CONFIG, INPUT, Instant.EPOCH);
        store().admitRun(session.sessionId(), keyed, QUEUE_LIMIT);
        assertThat(store().admitRun(session.sessionId(), keyed, 0).status())
                .as("命中幂等键不受队列上限影响").isEqualTo(AdmissionResult.Status.EXISTING);
    }

    @Test
    void shouldAllowAnIdleSessionWithAZeroQueueLimit() {
        SessionRecord session = newSession();
        RunDraft draft = new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH);

        AdmissionResult created = store().admitRun(session.sessionId(), draft, 0);

        assertThat(created.status()).isEqualTo(AdmissionResult.Status.CREATED);
        assertThat(created.queuePosition()).isZero();
        assertThat(store().admitRun(session.sessionId(), draft, 0).status())
                .as("第一个已经排队，第二个没有位置").isEqualTo(AdmissionResult.Status.QUEUE_FULL);
    }

    @Test
    void shouldReportTheQueuePositionAtAdmission() {
        SessionRecord session = newSession();
        RunDraft draft = new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH);

        assertThat(store().admitRun(session.sessionId(), draft, QUEUE_LIMIT).queuePosition()).isZero();
        assertThat(store().admitRun(session.sessionId(), draft, QUEUE_LIMIT).queuePosition()).isEqualTo(1);
        assertThat(store().admitRun(session.sessionId(), draft, QUEUE_LIMIT).queuePosition()).isEqualTo(2);

        SessionRecord busy = newSession();
        RunRecord running = admit(busy.sessionId());
        HolderToken token = HolderToken.issue();
        store().acquire(busy.sessionId(), running.runId(), token, LEASE);
        RunRecord runningRecord = new RunRecord(running.runId(), running.sessionId(), RunStatus.RUNNING,
                running.callerRef(), running.requestId(), running.configHash(), running.input(), null,
                running.turnCount(), running.interruptions(), running.usage(), running.createdAt(), null);
        store().commit(busy.sessionId(), running.runId(), token, LEASE,
                List.of(new UpdateRun(runningRecord)));
        assertThat(store().admitRun(busy.sessionId(), draft, QUEUE_LIMIT).queuePosition())
                .as("正在运行的运行不算排队").isZero();
    }

    @Test
    void shouldListQueuedRunsInAdmissionOrder() {
        SessionRecord session = newSession();
        RunRecord first = admit(session.sessionId());
        RunRecord second = admit(session.sessionId());

        assertThat(store().queuedRuns(ONE_QUEUE_SLOT)).extracting(RunRecord::runId)
                .containsExactly(first.runId());
        assertThat(store().queuedRuns(QUEUE_LIMIT)).extracting(RunRecord::runId)
                .containsExactly(first.runId(), second.runId());
        assertThatThrownBy(() -> store().queuedRuns(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldGrantExecutionRightToExactlyOneClaimant() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        HolderToken theirs = HolderToken.issue();

        assertThat(store().acquire(session.sessionId(), run.runId(), mine, LEASE)).isTrue();
        assertThat(store().acquire(session.sessionId(), run.runId(), theirs, LEASE)).isFalse();
        assertThat(executionRightHeld(session.sessionId())).isTrue();
    }

    @Test
    void shouldLetExactlyOneOfTwoConcurrentClaimantsAcquire() throws InterruptedException {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        AtomicBoolean firstWon = new AtomicBoolean(false);
        AtomicBoolean secondWon = new AtomicBoolean(false);
        CountDownLatch gate = new CountDownLatch(1);
        Thread first = new Thread(() -> {
            if (await(gate)) {
                firstWon.set(store().acquire(session.sessionId(), run.runId(), HolderToken.issue(), LEASE));
            }
        });
        Thread second = new Thread(() -> {
            if (await(gate)) {
                secondWon.set(store().acquire(session.sessionId(), run.runId(), HolderToken.issue(), LEASE));
            }
        });

        first.start();
        second.start();
        gate.countDown();
        first.join(TimeUnit.SECONDS.toMillis(JOIN_TIMEOUT_SECONDS));
        second.join(TimeUnit.SECONDS.toMillis(JOIN_TIMEOUT_SECONDS));

        assertThat(first.isAlive()).as("第一个争用者已经结束").isFalse();
        assertThat(second.isAlive()).as("第二个争用者已经结束").isFalse();
        assertThat(firstWon.get()).as("恰好一方获得执行权").isNotEqualTo(secondWon.get());
    }

    @Test
    void shouldReleaseExecutionRightThroughAFencedCommit() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);

        List<Write> release = List.of(new ReleaseExecutionRight());
        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE, release)).isTrue();
        assertThat(executionRightHeld(session.sessionId())).isFalse();
        assertThat(store().acquire(session.sessionId(), run.runId(), HolderToken.issue(), LEASE)).isTrue();
    }

    @Test
    void shouldLetAnotherClaimantTakeOverOnceTheLeaseExpires() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        HolderToken theirs = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);

        elapse(JUST_PAST_LEASE);

        assertThat(store().acquire(session.sessionId(), run.runId(), theirs, LEASE)).isTrue();
        List<Write> stale = List.of(new AppendEntry(entry(session.sessionId(), run.runId(), FIRST_SEQ)));
        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE, stale)).isFalse();
        assertThat(store().entries(session.sessionId(), 0)).isEmpty();
    }

    @Test
    void shouldRenewTheLeaseOnEveryFencedCommit() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);

        elapse(LEASE.minus(TEN_SECONDS));
        List<Write> empty = List.of();
        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE, empty)).isTrue();

        elapse(LEASE.minus(TEN_SECONDS));
        assertThat(executionRightHeld(session.sessionId())).as("提交续过租，租约从提交时刻重新起算").isTrue();
        elapse(TEN_SECONDS);
        assertThat(executionRightHeld(session.sessionId())).isFalse();
    }

    @Test
    void shouldExtendTheLeaseThroughAFencedRenewal() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);

        elapse(LEASE.minus(TEN_SECONDS));
        assertThat(store().renew(session.sessionId(), run.runId(), mine, LEASE)).isTrue();

        elapse(LEASE.minus(TEN_SECONDS));
        assertThat(executionRightHeld(session.sessionId())).as("续租从续租时刻重新起算").isTrue();
        elapse(TEN_SECONDS.plusSeconds(1L));
        assertThat(executionRightHeld(session.sessionId())).isFalse();
    }

    @Test
    void shouldRejectARenewalFromAForeignToken() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);

        assertThat(store().renew(session.sessionId(), run.runId(), HolderToken.issue(), LEASE)).isFalse();
        assertThat(executionRightHeld(session.sessionId())).as("别人的续租不改变现有租约").isTrue();
        assertThat(store().renew(session.sessionId(), run.runId(), mine, LEASE)).isTrue();
    }

    @Test
    void shouldRejectARenewalAfterTakeover() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        HolderToken theirs = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);

        elapse(JUST_PAST_LEASE);
        assertThat(store().acquire(session.sessionId(), run.runId(), theirs, LEASE)).isTrue();

        assertThat(store().renew(session.sessionId(), run.runId(), mine, LEASE))
                .as("旧持有者的续租被令牌条件挡下").isFalse();
        assertThat(store().renew(session.sessionId(), run.runId(), theirs, LEASE)).isTrue();
    }

    @Test
    void shouldListOnlyLeasesThatHaveExpired() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);

        assertThat(store().expiredLeases(QUEUE_LIMIT)).as("租约还在有效期内").isEmpty();
        elapse(LEASE.minus(TEN_SECONDS));
        assertThat(store().expiredLeases(QUEUE_LIMIT)).isEmpty();

        elapse(TEN_SECONDS.plusSeconds(1L));
        assertThat(store().expiredLeases(QUEUE_LIMIT)).singleElement().satisfies(expired -> {
            assertThat(expired.sessionId()).isEqualTo(session.sessionId());
            assertThat(expired.runId()).isEqualTo(run.runId());
        });

        assertThat(store().acquire(session.sessionId(), run.runId(), HolderToken.issue(), LEASE)).isTrue();
        assertThat(store().expiredLeases(QUEUE_LIMIT)).as("被接管之后不再出现在过期列表里").isEmpty();
        assertThatThrownBy(() -> store().expiredLeases(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldReportWrittenEntriesAsMigratable() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new AppendEntry(entry(session.sessionId(), run.runId(), FIRST_SEQ))));

        assertThat(store().entriesCompatible(session.sessionId())).isTrue();
    }

    @Test
    void shouldRejectAForeignTokenAndWriteNothing() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        store().acquire(session.sessionId(), run.runId(), HolderToken.issue(), LEASE);

        List<Write> forged = List.of(new AppendEntry(entry(session.sessionId(), run.runId(), FIRST_SEQ)));
        assertThat(store().commit(session.sessionId(), run.runId(), HolderToken.issue(), LEASE, forged)).isFalse();
        assertThat(store().entries(session.sessionId(), 0)).isEmpty();
    }

    @Test
    void shouldRollBackTheWholeBatchWhenOneWriteIsInvalid() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        List<Write> first = List.of(new AppendEntry(entry(session.sessionId(), run.runId(), FIRST_SEQ)));
        store().commit(session.sessionId(), run.runId(), mine, LEASE, first);

        Entry second = entry(session.sessionId(), run.runId(), SECOND_SEQ);
        List<Write> duplicated = List.of(new AppendEntry(second), new AppendEntry(second));
        assertThatThrownBy(() -> store().commit(session.sessionId(), run.runId(), mine, LEASE, duplicated))
                .isInstanceOf(RuntimeException.class);
        assertThat(store().entries(session.sessionId(), 0)).extracting(Entry::seq).containsExactly(FIRST_SEQ);
    }

    @Test
    void shouldRejectADuplicateSequenceAcrossCommits() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        Entry first = entry(session.sessionId(), run.runId(), FIRST_SEQ);
        store().commit(session.sessionId(), run.runId(), mine, LEASE, List.of(new AppendEntry(first)));

        assertThatThrownBy(() -> store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new AppendEntry(first)))).isInstanceOf(RuntimeException.class);
        assertThat(store().entries(session.sessionId(), 0)).extracting(Entry::seq).containsExactly(FIRST_SEQ);
    }

    @Test
    void shouldPersistProgressThroughAFencedCommit() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);

        assertThat(store().progress(run.runId())).isEmpty();
        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new UpdateProgress("第一段")))).isTrue();

        assertThat(store().progress(run.runId())).contains("第一段");
        assertThat(store().run(run.runId())).as("进度不改运行行").contains(run);
        assertThat(store().entries(session.sessionId(), 0)).as("进度不是条目").isEmpty();

        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new UpdateProgress("")))).isTrue();

        assertThat(store().progress(run.runId())).isEmpty();
    }

    @Test
    void shouldRejectAProgressUpdateFromAForeignHolder() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        store().acquire(session.sessionId(), run.runId(), HolderToken.issue(), LEASE);

        assertThat(store().commit(session.sessionId(), run.runId(), HolderToken.issue(), LEASE,
                List.of(new UpdateProgress("伪造")))).isFalse();

        assertThat(store().progress(run.runId())).isEmpty();
    }

    @Test
    void shouldReadEntriesAfterAGivenSequenceNumber() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        List<Write> writes = List.of(
                new AppendEntry(entry(session.sessionId(), run.runId(), FIRST_SEQ)),
                new AppendEntry(entry(session.sessionId(), run.runId(), SECOND_SEQ)),
                new AppendEntry(entry(session.sessionId(), run.runId(), THIRD_SEQ)));
        store().commit(session.sessionId(), run.runId(), mine, LEASE, writes);

        assertThat(store().entries(session.sessionId(), 0)).hasSize(3);
        assertThat(store().entries(session.sessionId(), SECOND_SEQ)).extracting(Entry::seq).containsExactly(THIRD_SEQ);
    }

    @Test
    void shouldRoundTripASummaryCompactionEntry() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        Entry question = new Entry(session.sessionId(), run.runId(), FIRST_SEQ, TURN_ZERO,
                new EntryPayload.UserMessage(INPUT));
        Entry summary = new Entry(session.sessionId(), run.runId(), SECOND_SEQ, TURN_ZERO,
                new EntryPayload.SummaryCompaction("摘要", THIRD_SEQ, 1200, new Usage(30, 10)));
        store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new AppendEntry(question), new AppendEntry(summary)));

        assertThat(store().entries(session.sessionId(), 0)).containsExactly(question, summary);
    }

    @Test
    void shouldSaveAConfigSnapshotOnlyOnce() {
        ConfigSnapshot snapshot = configSnapshot("cfg-1");

        assertThat(store().saveConfigSnapshot(snapshot)).isTrue();
        assertThat(store().configSnapshot(snapshot.hash())).contains(snapshot);
        assertThat(store().saveConfigSnapshot(snapshot)).as("已见的哈希复用已有快照").isFalse();
        assertThat(store().configSnapshot(snapshot.hash())).contains(snapshot);
    }

    @Test
    void shouldReturnNoConfigSnapshotForAnUnknownHash() {
        assertThat(store().configSnapshot(new ConfigSnapshotHash("cfg-unknown"))).isEmpty();
    }

    @Test
    void shouldAppendALedgerRowWithTheToolCallAndReadItByRun() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        ToolLedgerRecord record = ledger(run, CALL_ONE, RiskLevel.WRITE, false);

        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new AppendEntry(entry(session.sessionId(), run.runId(), FIRST_SEQ)),
                        new AppendToolLedger(record)))).isTrue();

        assertThat(store().toolCalls(run.runId())).containsExactly(record);
    }

    @Test
    void shouldEnforceTheToolIdempotencyKeyUniqueness() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        ToolLedgerRecord record = ledger(run, CALL_ONE, RiskLevel.READ_ONLY, true);
        store().commit(session.sessionId(), run.runId(), mine, LEASE, List.of(new AppendToolLedger(record)));

        assertThatThrownBy(() -> store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new AppendToolLedger(record)))).isInstanceOf(RuntimeException.class);
        assertThat(store().toolCalls(run.runId())).containsExactly(record);
    }

    @Test
    void shouldPermitOnlyAPendingLedgerRow() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        ToolLedgerRecord record = ledger(run, CALL_ONE, RiskLevel.WRITE, false);
        store().commit(session.sessionId(), run.runId(), mine, LEASE, List.of(new AppendToolLedger(record)));

        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new PermitToolLedger(record.idempotencyKey())))).isTrue();
        assertThat(store().toolCalls(run.runId())).extracting(ToolLedgerRecord::status)
                .containsExactly(ToolLedgerStatus.DISPATCHING);

        assertThatThrownBy(() -> store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new PermitToolLedger(record.idempotencyKey())))).isInstanceOf(IllegalStateException.class);
        assertThat(store().toolCalls(run.runId())).extracting(ToolLedgerRecord::status)
                .containsExactly(ToolLedgerStatus.DISPATCHING);
    }

    @Test
    void shouldFinishAPermittedLedgerRowWithItsDuration() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        ToolLedgerRecord record = ledger(run, CALL_ONE, RiskLevel.WRITE, true);
        store().commit(session.sessionId(), run.runId(), mine, LEASE, List.of(new AppendToolLedger(record)));
        store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new PermitToolLedger(record.idempotencyKey())));

        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new FinishToolLedger(record.idempotencyKey(), DURATION_MILLIS)))).isTrue();
        assertThat(store().toolCalls(run.runId())).singleElement().satisfies(finished -> {
            assertThat(finished.status()).isEqualTo(ToolLedgerStatus.FINISHED);
            assertThat(finished.durationMillis()).isEqualTo(DURATION_MILLIS);
            assertThat(finished.replaySafe()).isTrue();
        });

        assertThatThrownBy(() -> store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new FinishToolLedger(record.idempotencyKey(), 1L))))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldFinishAPendingLedgerRowWithoutPermit() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        ToolLedgerRecord record = ledger(run, CALL_ONE, RiskLevel.READ_ONLY, true);
        store().commit(session.sessionId(), run.runId(), mine, LEASE, List.of(new AppendToolLedger(record)));

        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new FinishToolLedger(record.idempotencyKey(), 0L)))).isTrue();
        assertThat(store().toolCalls(run.runId())).extracting(ToolLedgerRecord::status)
                .containsExactly(ToolLedgerStatus.FINISHED);
    }

    @Test
    void shouldRejectALedgerPermitFromAStaleHolder() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        HolderToken theirs = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        ToolLedgerRecord record = ledger(run, CALL_ONE, RiskLevel.WRITE, false);
        store().commit(session.sessionId(), run.runId(), mine, LEASE, List.of(new AppendToolLedger(record)));

        elapse(JUST_PAST_LEASE);
        assertThat(store().acquire(session.sessionId(), run.runId(), theirs, LEASE)).isTrue();
        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new PermitToolLedger(record.idempotencyKey())))).isFalse();
        assertThat(store().toolCalls(run.runId())).extracting(ToolLedgerRecord::status)
                .containsExactly(ToolLedgerStatus.PENDING);
    }

    @Test
    void shouldRegisterACancelRequestOnlyOnce() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        Instant acceptedAt = Instant.EPOCH.plusSeconds(10);

        assertThat(store().requestCancel(run.runId(), acceptedAt)).isTrue();
        assertThat(store().requestCancel(run.runId(), acceptedAt.plusSeconds(1))).isFalse();

        assertThat(store().cancelRequested(run.runId())).isTrue();
        assertThat(store().run(run.runId())).as("登记取消不改运行状态").contains(run);
    }

    @Test
    void shouldCancelAQueuedRunOnlyAfterTheRequest() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        Instant acceptedAt = Instant.EPOCH.plusSeconds(10);

        assertThat(store().cancelQueued(run.runId(), acceptedAt)).isFalse();
        assertThat(store().run(run.runId()).orElseThrow().status()).isEqualTo(RunStatus.QUEUED);

        store().requestCancel(run.runId(), acceptedAt);
        assertThat(store().cancelQueued(run.runId(), acceptedAt)).isTrue();

        RunRecord cancelled = store().run(run.runId()).orElseThrow();
        assertThat(cancelled.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(cancelled.finishCause()).isEqualTo(FinishCause.CANCELLED);
        assertThat(cancelled.finishedAt()).isEqualTo(acceptedAt);
        assertThat(store().nextQueuedRun(session.sessionId())).isEmpty();
        assertThat(store().cancelQueued(run.runId(), acceptedAt)).as("重复取消是空操作").isFalse();
    }

    @Test
    void shouldRefuseToCancelAQueuedRunWhileItsHolderIsActive() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        Instant acceptedAt = Instant.EPOCH.plusSeconds(10);
        store().requestCancel(run.runId(), acceptedAt);

        assertThat(store().cancelQueued(run.runId(), acceptedAt)).isFalse();
        assertThat(store().run(run.runId()).orElseThrow().status()).isEqualTo(RunStatus.QUEUED);

        store().commit(session.sessionId(), run.runId(), mine, LEASE, List.of(new ReleaseExecutionRight()));
        assertThat(store().cancelQueued(run.runId(), acceptedAt)).isTrue();
        assertThat(store().run(run.runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
    }

    @Test
    void shouldIgnoreCancelRequestsForTerminalRuns() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        Instant acceptedAt = Instant.EPOCH.plusSeconds(10);
        store().requestCancel(run.runId(), acceptedAt);
        store().cancelQueued(run.runId(), acceptedAt);

        assertThat(store().requestCancel(run.runId(), acceptedAt.plusSeconds(1))).isFalse();
        assertThat(store().cancelRequested(run.runId())).isTrue();
        assertThat(store().run(run.runId()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
    }

    @Test
    void shouldNotOverwriteATerminalRunThroughACommit() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), mine, LEASE);
        Instant finishedAt = Instant.EPOCH.plusSeconds(10);
        RunRecord cancelled = new RunRecord(run.runId(), run.sessionId(), RunStatus.CANCELLED, run.callerRef(),
                run.requestId(), run.configHash(), run.input(), FinishCause.CANCELLED, run.turnCount(),
                run.interruptions(), run.usage(), run.createdAt(), finishedAt);
        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new UpdateRun(cancelled)))).isTrue();

        RunRecord running = new RunRecord(run.runId(), run.sessionId(), RunStatus.RUNNING, run.callerRef(),
                run.requestId(), run.configHash(), run.input(), null, run.turnCount(), run.interruptions(),
                run.usage(), run.createdAt(), null);
        assertThat(store().commit(session.sessionId(), run.runId(), mine, LEASE,
                List.of(new UpdateRun(running)))).as("终态不能被覆盖回运行中").isFalse();
        assertThat(store().run(run.runId())).contains(cancelled);
    }

    @Test
    void shouldPersistTheInterruptionCount() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken token = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), token, LEASE);
        RunRecord interrupted = new RunRecord(run.runId(), run.sessionId(), RunStatus.RUNNING, run.callerRef(),
                run.requestId(), run.configHash(), run.input(), null, run.turnCount(), 3, run.usage(),
                run.createdAt(), null);
        assertThat(store().commit(session.sessionId(), run.runId(), token, LEASE,
                List.of(new UpdateRun(interrupted)))).isTrue();

        assertThat(store().run(run.runId()).orElseThrow().interruptions()).isEqualTo(3);
    }

    @Test
    void shouldReturnEmptyForAnUnreadableRunIdWithoutFailingOtherReads() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());

        assertThat(store().run(new RunId("not-a-number"))).isEmpty();
        assertThat(store().run(run.runId())).as("一次非法的读不拖累其他读").contains(run);
    }

    @Test
    void shouldAppendAndReadUnconsumedRunInputs() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken token = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), token, LEASE);

        assertThat(store().appendRunInput(run.runId(), "补充一", Instant.EPOCH)).isTrue();
        assertThat(store().appendRunInput(run.runId(), "补充二", Instant.EPOCH)).isTrue();

        assertThat(store().unconsumedRunInputs(run.runId())).extracting(RunInputRecord::text)
                .containsExactly("补充一", "补充二");
    }

    @Test
    void shouldConsumeRunInputsInTheSameCommitAsEntries() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken token = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), token, LEASE);
        store().appendRunInput(run.runId(), "补充一", Instant.EPOCH);
        store().appendRunInput(run.runId(), "补充二", Instant.EPOCH);
        List<RunInputRecord> inputs = store().unconsumedRunInputs(run.runId());
        List<Long> ids = inputs.stream().map(RunInputRecord::id).toList();

        Entry first = entry(session.sessionId(), run.runId(), FIRST_SEQ);
        Entry second = entry(session.sessionId(), run.runId(), SECOND_SEQ);
        assertThat(store().commit(session.sessionId(), run.runId(), token, LEASE,
                List.of(new AppendEntry(first), new AppendEntry(second),
                        new ConsumeRunInputs(ids, SECOND_SEQ)))).isTrue();

        assertThat(store().unconsumedRunInputs(run.runId())).isEmpty();
        assertThatThrownBy(() -> store().commit(session.sessionId(), run.runId(), token, LEASE,
                List.of(new ConsumeRunInputs(ids, SECOND_SEQ))))
                .as("已经取走的行不能再取").isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldRefuseInputForAFinishedRun() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken token = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), token, LEASE);
        RunRecord cancelled = new RunRecord(run.runId(), run.sessionId(), RunStatus.CANCELLED, run.callerRef(),
                run.requestId(), run.configHash(), run.input(), FinishCause.CANCELLED, run.turnCount(),
                run.interruptions(), run.usage(), run.createdAt(), Instant.EPOCH);
        store().commit(session.sessionId(), run.runId(), token, LEASE, List.of(new UpdateRun(cancelled)));

        assertThat(store().appendRunInput(run.runId(), "补充", Instant.EPOCH)).isFalse();
        assertThat(store().unconsumedRunInputs(run.runId())).isEmpty();
    }

    @Test
    void shouldRefuseInputOnceTheRunIsFinishing() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        HolderToken token = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), token, LEASE);
        RunRecord finishing = new RunRecord(run.runId(), run.sessionId(), RunStatus.FINISHING, run.callerRef(),
                run.requestId(), run.configHash(), run.input(), null, run.turnCount(), run.interruptions(),
                run.usage(), run.createdAt(), null);
        store().commit(session.sessionId(), run.runId(), token, LEASE, List.of(new UpdateRun(finishing)));

        assertThat(store().activeRun(session.sessionId())).contains(finishing);
        assertThat(store().appendRunInput(run.runId(), "补充", Instant.EPOCH)).isFalse();
        assertThat(store().unconsumedRunInputs(run.runId())).isEmpty();
    }

    @Test
    void shouldReportTheActiveRunOnlyWhileTheExecutionRightIsHeld() {
        SessionRecord session = newSession();
        RunRecord run = admit(session.sessionId());
        assertThat(store().activeRun(session.sessionId())).isEmpty();

        HolderToken token = HolderToken.issue();
        store().acquire(session.sessionId(), run.runId(), token, LEASE);
        assertThat(store().activeRun(session.sessionId())).contains(run);

        store().commit(session.sessionId(), run.runId(), token, LEASE, List.of(new ReleaseExecutionRight()));
        assertThat(store().activeRun(session.sessionId())).isEmpty();
    }

    @Test
    void shouldKeepLedgerRowsScopedToTheirRun() {
        SessionRecord session = newSession();
        RunRecord first = admit(session.sessionId());
        RunRecord second = admit(session.sessionId());
        HolderToken mine = HolderToken.issue();
        store().acquire(session.sessionId(), first.runId(), mine, LEASE);
        ToolLedgerRecord firstLedger = ledger(first, CALL_ONE, RiskLevel.READ_ONLY, true);
        RunRecord running = new RunRecord(first.runId(), first.sessionId(), RunStatus.RUNNING, first.callerRef(),
                first.requestId(), first.configHash(), first.input(), null, first.turnCount(),
                first.interruptions(), first.usage(), first.createdAt(), null);
        store().commit(session.sessionId(), first.runId(), mine, LEASE,
                List.of(new AppendToolLedger(firstLedger), new UpdateRun(running)));
        store().commit(session.sessionId(), first.runId(), mine, LEASE, List.of(new ReleaseExecutionRight()));

        store().acquire(session.sessionId(), second.runId(), mine, LEASE);
        ToolLedgerRecord secondLedger = ledger(second, CALL_TWO, RiskLevel.WRITE, false);
        store().commit(session.sessionId(), second.runId(), mine, LEASE,
                List.of(new AppendToolLedger(secondLedger)));

        assertThat(store().toolCalls(first.runId())).containsExactly(firstLedger);
        assertThat(store().toolCalls(second.runId())).containsExactly(secondLedger);
    }

    @Test
    void shouldListPendingQuotaBindingsInOrderAndBoundThemForScheduling() {
        SessionRecord session = newSession();
        SessionRecord other = newSession();
        RunRecord first = admitWithQuota(session, "quota-res-1");
        RunRecord second = admitWithQuota(session, "quota-res-2");
        RunRecord plain = admit(other.sessionId());

        assertThat(first.quotaBinding()).isEqualTo(QuotaBindingState.PENDING);
        assertThat(first.quotaReservationId()).isEqualTo("quota-res-1");
        assertThat(store().runsPendingQuotaBinding(10)).extracting(RunRecord::runId)
                .containsExactly(first.runId(), second.runId());
        assertThat(store().runsPendingQuotaBinding(1)).extracting(RunRecord::runId).containsExactly(first.runId());
        assertThatThrownBy(() -> store().runsPendingQuotaBinding(0)).isInstanceOf(IllegalArgumentException.class);
        assertThat(store().runByQuotaReservation("quota-res-1")).contains(first);
        assertThat(store().queuedRuns(10)).extracting(RunRecord::runId).containsExactly(plain.runId());
        assertThat(store().nextQueuedRun(other.sessionId())).contains(plain);
        assertThat(store().nextQueuedRun(session.sessionId())).isEmpty();
        assertThat(store().acquire(session.sessionId(), first.runId(), HolderToken.issue(), LEASE)).isFalse();

        assertThat(store().markQuotaBound(first.runId())).isTrue();
        assertThat(store().runsPendingQuotaBinding(10)).extracting(RunRecord::runId).containsExactly(second.runId());
        assertThat(store().run(first.runId()).orElseThrow().quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(store().nextQueuedRun(session.sessionId())).contains(store().run(first.runId()).orElseThrow());
    }

    @Test
    void shouldCloseAnUnboundRunOnlyWhenItNeverStarted() {
        SessionRecord session = newSession();
        RunRecord pending = admitWithQuota(session, "quota-close-1");
        RunRecord bound = admitWithQuota(session, "quota-close-2");
        assertThat(store().markQuotaBound(bound.runId())).isTrue();
        Instant finishedAt = Instant.EPOCH.plusSeconds(20);

        assertThat(store().closeUnboundQuotaRun(bound.runId(), finishedAt))
                .as("已经绑定的运行不能按未执行收口").isFalse();
        assertThat(store().closeUnboundQuotaRun(pending.runId(), finishedAt)).isTrue();

        RunRecord closed = store().run(pending.runId()).orElseThrow();
        assertThat(closed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(closed.finishCause()).isEqualTo(FinishCause.QUOTA_BINDING_FAILED);
        assertThat(closed.finishedAt()).isEqualTo(finishedAt);
        assertThat(closed.quotaBinding()).isEqualTo(QuotaBindingState.NONE);
        assertThat(closed.quotaReservationId()).isNull();
        assertThat(store().runsPendingQuotaBinding(10)).extracting(RunRecord::runId).doesNotContain(pending.runId());
        assertThat(store().closeUnboundQuotaRun(pending.runId(), finishedAt)).as("重复收口是空操作").isFalse();
        assertThat(store().runByQuotaReservation("quota-close-1")).isEmpty();
        assertThat(store().closeUnboundQuotaRun(new RunId("999999999"), finishedAt)).isFalse();
    }

    @Test
    void shouldCloseAnUnboundRunAsCancelledWhenCancelWasRequested() {
        SessionRecord session = newSession();
        RunRecord pending = admitWithQuota(session, "quota-close-cancel");
        Instant acceptedAt = Instant.EPOCH.plusSeconds(10);
        store().requestCancel(pending.runId(), acceptedAt);

        assertThat(store().closeUnboundQuotaRun(pending.runId(), acceptedAt)).isTrue();

        RunRecord closed = store().run(pending.runId()).orElseThrow();
        assertThat(closed.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(closed.finishCause()).isEqualTo(FinishCause.CANCELLED);
        assertThat(closed.finishedAt()).isEqualTo(acceptedAt);
        assertThat(closed.quotaBinding()).isEqualTo(QuotaBindingState.NONE);
        assertThat(closed.quotaReservationId()).isNull();
    }

    /**
     * 受理一个带临时配额预占凭据的排队运行。
     *
     * @param session       所属会话
     * @param reservationId 临时预占凭据
     * @return 受理后的运行记录
     */
    private RunRecord admitWithQuota(SessionRecord session, String reservationId) {
        RunDraft draft = new RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH, null, null, 0L, reservationId);
        return store().admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
    }

    /**
     * 在并发用例里等一个起跑门闩。
     *
     * @param gate 门闩
     * @return 等到时为 true，等待被中断或超时时为 false
     */
    private static boolean await(CountDownLatch gate) {
        try {
            return gate.await(JOIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
