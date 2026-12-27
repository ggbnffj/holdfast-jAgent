package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.BlobRecord;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.QuotaBindingState;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ReconciliationRecord;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunInputRecord;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.RunWaitRecord;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.SignalDelivery;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.port.TaskRecord;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.Usage;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 执行存储的内存适配器，只用于测试。
 *
 * 职责说明：
 * 实现执行存储端口，语义与真实存储一致：执行权记在会话行上，获取是带条件的更新，提交的第一句是过闸并顺带续租。
 * 一次提交在状态的副本上应用全部写入，全部成功才替换现状，所以要么全部可见，要么全部不可见。
 *
 * 约束说明：
 * 时间取自构造时注入的时钟，扮演数据库时钟的角色。公开方法只有端口上的那些加一个只读探针，
 * 不提供任何绕过令牌的写入。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class InMemoryExecutionStore implements ExecutionStore {

    private static final int MAP_CAPACITY = 16;
    private static final int ENTRY_CAPACITY = 16;
    private static final long FIRST_ID = 1L;
    private static final int NO_TURNS = 0;
    private static final String SIGNALED_STATUS = "SIGNALED";
    private static final String PENDING_STATUS = "PENDING";
    private static final Comparator<ApprovalRecord> APPROVAL_ORDER = InMemoryExecutionStore::compareApprovals;
    private static final Comparator<RunRecord> RUN_ORDER = InMemoryExecutionStore::compareRuns;

    private final Clock clock;
    private final Object lock = new Object();
    private final Map<ConfigSnapshotHash, ConfigSnapshot> configSnapshots = new ConcurrentHashMap<>(MAP_CAPACITY);
    private final AtomicInteger configSaves = new AtomicInteger();
    private volatile boolean discardFails;
    private long nextSessionId = FIRST_ID;
    private long nextRunId = FIRST_ID;
    private long nextInputId = FIRST_ID;
    private long nextTaskId = FIRST_ID;
    private State state = new State();

    /**
     * 用给定的时钟构造一个空存储。
     *
     * @param clock 用来判断租约是否过期的时钟
     */
    public InMemoryExecutionStore(Clock clock) {
        this.clock = clock;
    }

    /**
     * 会话行：会话记录加上执行权的三样东西，即当前运行、持有者令牌与租约到期时间。
     *
     * @param record     会话记录
     * @param activeRun  当前握有执行权的运行，空闲时为 null
     * @param token      持有者令牌，空闲时为 null
     * @param leaseUntil 租约到期时间，空闲时为 null
     */
    private record SessionRow(SessionRecord record, RunId activeRun, HolderToken token, Instant leaseUntil) {

        boolean heldBy(RunId runId, HolderToken other) {
            return runId.equals(activeRun) && Objects.equals(token, other);
        }

        boolean freeAt(Instant now) {
            return token == null || !leaseUntil.isAfter(now);
        }

        boolean leaseActiveAt(Instant now) {
            return token != null && leaseUntil.isAfter(now);
        }

        SessionRow grant(RunId runId, HolderToken other, Instant until) {
            return new SessionRow(record, runId, other, until);
        }

        SessionRow renew(Instant until) {
            return new SessionRow(record, activeRun, token, until);
        }

        SessionRow release() {
            return new SessionRow(record, null, null, null);
        }
    }

    /**
     * 可整体替换的一份状态。提交在副本上应用写入，全部成功后才替换。
     */
    private static final class State {

        private final Map<SessionId, SessionRow> sessions = new LinkedHashMap<>(MAP_CAPACITY);
        private final Map<RunId, RunRecord> runs = new LinkedHashMap<>(MAP_CAPACITY);
        private final Map<RunId, String> progress = new HashMap<>(MAP_CAPACITY);
        private final Map<SessionId, List<Entry>> entries = new HashMap<>(MAP_CAPACITY);
        private final Map<IdempotencyKey, RunId> idempotency = new LinkedHashMap<>(MAP_CAPACITY);
        private final Map<ToolIdempotencyKey, ToolLedgerRecord> toolCalls = new LinkedHashMap<>(MAP_CAPACITY);
        private final Map<RunId, Instant> cancelRequests = new HashMap<>(MAP_CAPACITY);
        private final Map<RunId, List<InputRow>> inputs = new HashMap<>(MAP_CAPACITY);
        private final Map<String, TaskRecord> tasks = new LinkedHashMap<>(MAP_CAPACITY);
        private final Map<SessionId, String> tasksBySession = new HashMap<>(MAP_CAPACITY);
        private final Map<RunId, WaitRow> waits = new LinkedHashMap<>(MAP_CAPACITY);
        private final Map<RunId, Map<String, SignalRow>> signals = new LinkedHashMap<>(MAP_CAPACITY);
        private final Map<ApprovalKey, ApprovalRecord> approvals = new LinkedHashMap<>(MAP_CAPACITY);
        private final Map<ReconciliationKey, ReconciliationRecord> reconciliations =
                new LinkedHashMap<>(MAP_CAPACITY);
        private final Map<AttemptKey, RunAttemptRecord> attempts = new LinkedHashMap<>(MAP_CAPACITY);
        private final Map<QuotaKey, QuotaUsage> quotas = new LinkedHashMap<>(MAP_CAPACITY);
        private final Map<String, BlobRecord> blobs = new LinkedHashMap<>(MAP_CAPACITY);

        State copy() {
            State next = new State();
            next.sessions.putAll(sessions);
            next.runs.putAll(runs);
            next.progress.putAll(progress);
            next.idempotency.putAll(idempotency);
            next.toolCalls.putAll(toolCalls);
            next.cancelRequests.putAll(cancelRequests);
            next.tasks.putAll(tasks);
            next.tasksBySession.putAll(tasksBySession);
            next.waits.putAll(waits);
            for (Map.Entry<RunId, Map<String, SignalRow>> inbox : signals.entrySet()) {
                next.signals.put(inbox.getKey(), new LinkedHashMap<>(inbox.getValue()));
            }
            next.approvals.putAll(approvals);
            next.reconciliations.putAll(reconciliations);
            next.attempts.putAll(attempts);
            next.quotas.putAll(quotas);
            next.blobs.putAll(blobs);
            for (Map.Entry<SessionId, List<Entry>> stream : entries.entrySet()) {
                next.entries.put(stream.getKey(), new ArrayList<>(stream.getValue()));
            }
            for (Map.Entry<RunId, List<InputRow>> inbox : inputs.entrySet()) {
                next.inputs.put(inbox.getKey(), new ArrayList<>(inbox.getValue()));
            }
            return next;
        }
    }

    /**
     * 等待行：等待记录加上唤醒时间。
     *
     * @param record 等待记录
     * @param wakeAt 唤醒时间，等待关闭或没有截止时间时为空
     */
    private record WaitRow(RunWaitRecord record, Instant wakeAt) {
    }

    /**
     * 信号收件箱里的一行：投递时间与消费时间。
     *
     * @param key         信号键
     * @param deliveredAt 投递时间
     * @param consumedAt  被等待消费的时间，还没消费时为 null
     */
    private record SignalRow(String key, Instant deliveredAt, Instant consumedAt) {
    }

    /**
     * 审批的唯一键。
     *
     * @param runId  运行标识
     * @param callId 调用标识
     */
    private record ApprovalKey(RunId runId, String callId) {
    }

    /**
     * 按创建时间、运行标识与调用标识比较两条审批，与 JDBC 适配的排序一致。
     *
     * @param left  左侧审批
     * @param right 右侧审批
     * @return 比较结果
     */
    private static int compareApprovals(ApprovalRecord left, ApprovalRecord right) {
        return compareApproval(left, right.createdAt(), right.runId(), right.callId());
    }

    /**
     * 把一条审批与游标比较。
     *
     * @param approval  审批
     * @param createdAt 游标创建时间
     * @param runId     游标运行标识
     * @param callId    游标调用标识
     * @return 审批在游标之后为正，之前为负
     */
    private static int compareApproval(ApprovalRecord approval, Instant createdAt, RunId runId, String callId) {
        int byTime = approval.createdAt().compareTo(createdAt);
        if (byTime != 0) {
            return byTime;
        }
        int byRun = compareRunId(approval.runId(), runId);
        return byRun != 0 ? byRun : approval.callId().compareTo(callId);
    }

    /**
     * 按受理时间与运行标识比较两条运行，与 JDBC 适配的排序一致。
     *
     * @param left  左侧运行
     * @param right 右侧运行
     * @return 比较结果
     */
    private static int compareRuns(RunRecord left, RunRecord right) {
        return compareRun(left, right.createdAt(), right.runId());
    }

    /**
     * 把一条运行与游标比较。
     *
     * @param run       运行
     * @param createdAt 游标受理时间
     * @param runId     游标运行标识
     * @return 运行在游标之后为正，之前为负
     */
    private static int compareRun(RunRecord run, Instant createdAt, RunId runId) {
        int byTime = run.createdAt().compareTo(createdAt);
        return byTime != 0 ? byTime : compareRunId(run.runId(), runId);
    }

    /**
     * 比较运行标识：都是数字时按数值比较，与数据库的自增标识一致；否则按文本比较。
     *
     * @param left  左侧标识
     * @param right 右侧标识
     * @return 比较结果
     */
    private static int compareRunId(RunId left, RunId right) {
        Long leftId = numeric(left);
        Long rightId = numeric(right);
        if (leftId != null && rightId != null) {
            return Long.compare(leftId, rightId);
        }
        return left.value().compareTo(right.value());
    }

    /**
     * 把运行标识解析成数字，不是数字时为空。
     *
     * @param runId 运行标识
     * @return 数字，解析不了时为空
     */
    private static Long numeric(RunId runId) {
        try {
            return Long.parseLong(runId.value());
        } catch (NumberFormatException exception) {
            return null;
        }
    }

    /**
     * 校验审批游标的三部分要么都为空，要么都不为空。
     *
     * @param createdAt 游标创建时间
     * @param runId     游标运行标识
     * @param callId    游标调用标识
     */
    private static void requireCursorParts(Instant createdAt, RunId runId, String callId) {
        int present = (createdAt == null ? 0 : 1) + (runId == null ? 0 : 1) + (callId == null ? 0 : 1);
        if (present != 0 && present != 3) {
            throw new IllegalArgumentException("审批游标必须同时带创建时间、运行标识与调用标识");
        }
    }

    /**
     * 校验对账游标的两部分要么都为空，要么都不为空。
     *
     * @param createdAt 游标受理时间
     * @param runId     游标运行标识
     */
    private static void requireRunCursorParts(Instant createdAt, RunId runId) {
        if ((createdAt == null) != (runId == null)) {
            throw new IllegalArgumentException("对账游标必须同时带受理时间与运行标识");
        }
    }

    /**
     * 对账的唯一键。
     *
     * @param runId  原运行标识
     * @param callId 调用标识
     */
    private record ReconciliationKey(RunId runId, String callId) {
    }

    /**
     * 运行尝试的唯一键。
     *
     * @param runId     运行标识
     * @param attemptNo 尝试序号
     */
    private record AttemptKey(RunId runId, int attemptNo) {
    }

    /**
     * 配额用量的唯一键。
     *
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     */
    private record QuotaKey(String scopeRef, Instant periodStart) {
    }

    /**
     * 收件箱里的一行。
     *
     * @param id          行标识
     * @param text        输入原文
     * @param consumed    是否已经被取走
     * @param consumedSeq 落成的条目顺序号，未取走时为 0
     */
    private record InputRow(long id, String text, boolean consumed, long consumedSeq) {
    }

    /**
     * 创建一个会话：分配标识，写会话行，建一个空的条目流。接口说明见执行存储端口。
     */
    @Override
    public SessionRecord createSession(String agentKey, String ownerRef, Instant createdAt) {
        synchronized (lock) {
            SessionId sessionId = new SessionId(Long.toString(nextSessionId++));
            SessionRecord record = new SessionRecord(sessionId, agentKey, ownerRef, createdAt);
            state.sessions.put(sessionId, new SessionRow(record, null, null, null));
            state.entries.put(sessionId, new ArrayList<>(ENTRY_CAPACITY));
            return record;
        }
    }

    /**
     * 受理一个运行：先查幂等键，再看队列上限，最后写入排队中的运行记录。接口说明见执行存储端口。
     */
    @Override
    public AdmissionResult admitRun(SessionId sessionId, RunDraft draft, int queueLimit) {
        if (queueLimit < 0) {
            throw new IllegalArgumentException("队列上限不能为负数，实际是 " + queueLimit);
        }
        synchronized (lock) {
            SessionRow session = state.sessions.get(sessionId);
            if (session == null) {
                throw new IllegalArgumentException("会话不存在：" + sessionId);
            }
            IdempotencyKey key = draft.requestId() == null
                    ? null : IdempotencyKey.of(draft.callerRef(), draft.requestId());
            if (key != null) {
                RunId existingId = state.idempotency.get(key);
                if (existingId != null) {
                    RunRecord existing = state.runs.get(existingId);
                    if (!existing.input().equals(draft.input())) {
                        return AdmissionResult.conflict(existing);
                    }
                    return AdmissionResult.existing(existing, queuedPosition(existing));
                }
            }
            int queued = queuedCount(sessionId);
            boolean willQueue = !session.freeAt(clock.now()) || queued > 0;
            if (willQueue && queued >= queueLimit) {
                return AdmissionResult.queueFull();
            }
            String quotaReservationId = draft.quotaReservationId();
            if (quotaReservationId != null && hasQuotaReservation(quotaReservationId)) {
                throw new StorageException("临时配额预占凭据已经关联到其他运行：" + quotaReservationId);
            }
            RunId runId = new RunId(Long.toString(nextRunId++));
            RunRecord record = new RunRecord(runId, sessionId, RunStatus.QUEUED, draft.callerRef(), draft.requestId(),
                    draft.configHash(), draft.input(), null, NO_TURNS, NO_TURNS, Usage.NONE, draft.createdAt(), null,
                    draft.scopeRef(), draft.resumeFromRunId(), draft.resumeSeq(), quotaReservationId,
                    quotaReservationId == null ? QuotaBindingState.NONE : QuotaBindingState.PENDING);
            state.runs.put(runId, record);
            if (key != null) {
                state.idempotency.put(key, runId);
            }
            return AdmissionResult.created(record, queued);
        }
    }

    /**
     * 会话里排队中的运行数。
     *
     * @param sessionId 会话标识
     * @return 排队中的运行数
     */
    private int queuedCount(SessionId sessionId) {
        int count = 0;
        for (RunRecord run : state.runs.values()) {
            if (run.sessionId().equals(sessionId) && run.status() == RunStatus.QUEUED) {
                count++;
            }
        }
        return count;
    }

    /**
     * 这个临时配额预占凭据是否已经关联到某条运行。
     *
     * @param reservationId 临时预占凭据
     * @return 已经关联时为 true
     */
    private boolean hasQuotaReservation(String reservationId) {
        for (RunRecord run : state.runs.values()) {
            if (reservationId.equals(run.quotaReservationId())) {
                return true;
            }
        }
        return false;
    }

    /**
     * 一个排队中的运行前面还有几个排队中的运行。
     *
     * @param run 运行记录
     * @return 前面的排队数；不在排队中时为 0
     */
    private int queuedPosition(RunRecord run) {
        if (run.status() != RunStatus.QUEUED) {
            return 0;
        }
        int ahead = 0;
        for (RunRecord other : state.runs.values()) {
            if (other.runId().equals(run.runId())) {
                break;
            }
            if (other.sessionId().equals(run.sessionId()) && other.status() == RunStatus.QUEUED) {
                ahead++;
            }
        }
        return ahead;
    }

    /**
     * 按幂等键读已经受理的运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> findRun(IdempotencyKey key) {
        synchronized (lock) {
            RunId runId = state.idempotency.get(key);
            return runId == null ? Optional.empty() : Optional.ofNullable(state.runs.get(runId));
        }
    }

    /**
     * 一个运行前面还有几个排队中的运行。接口说明见执行存储端口。
     */
    @Override
    public int queuedPosition(RunId runId) {
        synchronized (lock) {
            RunRecord run = state.runs.get(runId);
            return run == null ? 0 : queuedPosition(run);
        }
    }

    /**
     * 会话当前握有执行权的运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> activeRun(SessionId sessionId) {
        synchronized (lock) {
            SessionRow row = state.sessions.get(sessionId);
            if (row == null || !row.leaseActiveAt(clock.now())) {
                return Optional.empty();
            }
            RunRecord run = state.runs.get(row.activeRun());
            return run == null || run.status().terminal() ? Optional.empty() : Optional.of(run);
        }
    }

    /**
     * 往运行的收件箱追加一条输入。接口说明见执行存储端口。
     */
    @Override
    public boolean appendRunInput(RunId runId, String text, Instant createdAt) {
        Objects.requireNonNull(text, "输入文本不能为空");
        Objects.requireNonNull(createdAt, "写入时间不能为空");
        synchronized (lock) {
            RunRecord run = state.runs.get(runId);
            if (run == null || run.status().terminal() || run.status() == RunStatus.FINISHING) {
                return false;
            }
            state.inputs.computeIfAbsent(runId, ignored -> new ArrayList<>())
                    .add(new InputRow(nextInputId++, text, false, 0L));
            return true;
        }
    }

    /**
     * 读运行收件箱里还没被取走的输入。接口说明见执行存储端口。
     */
    @Override
    public List<RunInputRecord> unconsumedRunInputs(RunId runId) {
        synchronized (lock) {
            return state.inputs.getOrDefault(runId, List.of()).stream()
                    .filter(row -> !row.consumed())
                    .map(row -> new RunInputRecord(row.id(), row.text()))
                    .toList();
        }
    }

    /**
     * 取走收件箱里的若干行，标记为已消费。调用方必须处于提交的副本上。
     *
     * @param next    提交的副本
     * @param runId   提交者的运行
     * @param consume 取走写入
     */
    private void consumeInputs(State next, RunId runId, ConsumeRunInputs consume) {
        List<InputRow> rows = next.inputs.get(runId);
        if (rows == null) {
            throw new IllegalArgumentException("收件箱不存在，或不属于本次提交的运行");
        }
        for (Long id : consume.inputIds()) {
            int index = indexOf(rows, id);
            if (index < 0) {
                throw new IllegalArgumentException("收件箱行不存在：" + id);
            }
            InputRow row = rows.get(index);
            if (row.consumed()) {
                throw new IllegalArgumentException("收件箱行已经被取走：" + id);
            }
            rows.set(index, new InputRow(row.id(), row.text(), true, consume.consumedSeq()));
        }
    }

    /**
     * 在收件箱里找一行的位置。
     *
     * @param rows 收件箱
     * @param id   行标识
     * @return 位置，不存在时为 -1
     */
    private static int indexOf(List<InputRow> rows, long id) {
        for (int index = 0; index < rows.size(); index++) {
            if (rows.get(index).id() == id) {
                return index;
            }
        }
        return -1;
    }

    /**
     * 取排队中的运行，按受理顺序，跨会话。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> queuedRuns(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        synchronized (lock) {
            List<RunRecord> queued = new ArrayList<>(limit);
            for (RunRecord run : state.runs.values()) {
                if (run.status() == RunStatus.QUEUED && run.quotaBinding() != QuotaBindingState.PENDING
                        && queued.size() < limit) {
                    queued.add(run);
                }
            }
            return queued;
        }
    }

    /**
     * 内存适配器具备配额绑定确认能力。接口说明见执行存储端口。
     *
     * @return 总是为 true
     */
    @Override
    public boolean supportsQuotaBinding() {
        return true;
    }

    /**
     * 按临时配额预占凭据查运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> runByQuotaReservation(String reservationId) {
        Objects.requireNonNull(reservationId, "预占凭据不能为空");
        synchronized (lock) {
            for (RunRecord run : state.runs.values()) {
                if (reservationId.equals(run.quotaReservationId())) {
                    return Optional.of(run);
                }
            }
            return Optional.empty();
        }
    }

    /**
     * 把等待绑定的运行确认为已绑定。接口说明见执行存储端口。
     */
    @Override
    public boolean markQuotaBound(RunId runId) {
        synchronized (lock) {
            RunRecord current = state.runs.get(runId);
            if (current == null) {
                return false;
            }
            if (current.quotaBinding() == QuotaBindingState.BOUND) {
                return true;
            }
            if (current.quotaBinding() != QuotaBindingState.PENDING) {
                return false;
            }
            state.runs.put(runId, new RunRecord(current.runId(), current.sessionId(), current.status(),
                    current.callerRef(), current.requestId(), current.configHash(), current.input(),
                    current.finishCause(), current.turnCount(), current.interruptions(), current.usage(),
                    current.createdAt(), current.finishedAt(), current.scopeRef(), current.resumeFromRunId(),
                    current.resumeSeq(), current.quotaReservationId(), QuotaBindingState.BOUND));
            return true;
        }
    }

    /**
     * 显式放行没有配额预占的运行：清掉等待绑定态与临时凭据。接口说明见执行存储端口。
     */
    @Override
    public boolean clearQuotaBinding(RunId runId) {
        synchronized (lock) {
            RunRecord current = state.runs.get(runId);
            if (current == null) {
                return false;
            }
            if (current.quotaBinding() == QuotaBindingState.NONE) {
                return true;
            }
            if (current.quotaBinding() != QuotaBindingState.PENDING) {
                return false;
            }
            state.runs.put(runId, new RunRecord(current.runId(), current.sessionId(), current.status(),
                    current.callerRef(), current.requestId(), current.configHash(), current.input(),
                    current.finishCause(), current.turnCount(), current.interruptions(), current.usage(),
                    current.createdAt(), current.finishedAt(), current.scopeRef(), current.resumeFromRunId(),
                    current.resumeSeq(), null, QuotaBindingState.NONE));
            return true;
        }
    }

    /**
     * 列出等待配额绑定的运行，按受理时间与运行标识升序，最多 limit 条。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> runsPendingQuotaBinding(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        synchronized (lock) {
            List<RunRecord> pending = new ArrayList<>();
            for (RunRecord run : state.runs.values()) {
                if (run.quotaBinding() == QuotaBindingState.PENDING) {
                    pending.add(run);
                }
            }
            pending.sort(RUN_ORDER);
            return pending.size() <= limit ? List.copyOf(pending) : List.copyOf(pending.subList(0, limit));
        }
    }

    /**
     * 收口一个无法建立配额绑定的等待绑定运行：只对仍在排队、仍为等待绑定、没有条目、也没有持有者的运行生效。
     * 接口说明见执行存储端口。
     */
    @Override
    public boolean closeUnboundQuotaRun(RunId runId, Instant finishedAt) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(finishedAt, "结束时间不能为空");
        synchronized (lock) {
            RunRecord current = state.runs.get(runId);
            if (current == null || current.status() != RunStatus.QUEUED
                    || current.quotaBinding() != QuotaBindingState.PENDING) {
                return false;
            }
            SessionRow row = state.sessions.get(current.sessionId());
            if (row != null && runId.equals(row.activeRun()) && row.leaseActiveAt(clock.now())) {
                return false;
            }
            List<Entry> stream = state.entries.get(current.sessionId());
            if (stream != null && stream.stream().anyMatch(entry -> entry.runId().equals(runId))) {
                return false;
            }
            boolean cancelled = state.cancelRequests.containsKey(runId);
            RunStatus terminal = cancelled ? RunStatus.CANCELLED : RunStatus.FAILED;
            FinishCause cause = cancelled ? FinishCause.CANCELLED : FinishCause.QUOTA_BINDING_FAILED;
            RunRecord closed = new RunRecord(current.runId(), current.sessionId(), terminal, current.callerRef(),
                    current.requestId(), current.configHash(), current.input(), cause, current.turnCount(),
                    current.interruptions(), current.usage(), current.createdAt(), finishedAt, current.scopeRef(),
                    current.resumeFromRunId(), current.resumeSeq(), null, QuotaBindingState.NONE);
            state.runs.put(runId, closed);
            state.progress.remove(runId);
            return true;
        }
    }

    /**
     * 取租约已经过期的会话，按到期时间升序。接口说明见执行存储端口。
     */
    @Override
    public List<ExecutionStore.ExpiredLease> expiredLeases(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        synchronized (lock) {
            Instant now = clock.now();
            List<ExecutionStore.ExpiredLease> expired = new ArrayList<>();
            for (Map.Entry<SessionId, SessionRow> entry : state.sessions.entrySet()) {
                SessionRow row = entry.getValue();
                if (row.activeRun() != null && row.token() != null && row.leaseUntil() != null
                        && !row.leaseUntil().isAfter(now)) {
                    expired.add(new ExecutionStore.ExpiredLease(entry.getKey(), row.activeRun(),
                            row.leaseUntil()));
                }
            }
            expired.sort(Comparator.comparing(ExecutionStore.ExpiredLease::leaseUntil));
            return expired.size() <= limit ? List.copyOf(expired) : List.copyOf(expired.subList(0, limit));
        }
    }

    /**
     * 内存适配器写入的条目都是当前结构版本，所以总是可迁移。接口说明见执行存储端口。
     */
    @Override
    public boolean entriesCompatible(SessionId sessionId) {
        return true;
    }

    /**
     * 获取执行权：会话行上没有未过期的租约才成功。接口说明见执行存储端口。
     */
    @Override
    public boolean acquire(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        synchronized (lock) {
            SessionRow row = state.sessions.get(sessionId);
            RunRecord target = state.runs.get(runId);
            if (row == null || target == null || target.quotaBinding() == QuotaBindingState.PENDING
                    || !row.freeAt(clock.now()) || !oldestQueued(sessionId, runId)) {
                return false;
            }
            state.sessions.put(sessionId, row.grant(runId, token, clock.now().plus(lease)));
            return true;
        }
    }

    /**
     * 续租：只有当前运行与令牌都匹配时才把租约从此刻重新起算。接口说明见执行存储端口。
     */
    @Override
    public boolean renew(SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        synchronized (lock) {
            SessionRow row = state.sessions.get(sessionId);
            if (row == null || !row.heldBy(runId, token)) {
                return false;
            }
            state.sessions.put(sessionId, row.renew(clock.now().plus(lease)));
            return true;
        }
    }

    /**
     * 这个运行是不是会话里最早排队的运行。后来的运行不能越过前面的排队者取得执行权。
     *
     * @param sessionId 会话标识
     * @param runId     要取得执行权的运行
     * @return 是最早的排队运行时为 true
     */
    private boolean oldestQueued(SessionId sessionId, RunId runId) {
        for (RunRecord run : state.runs.values()) {
            if (run.runId().equals(runId)) {
                return true;
            }
            if (run.sessionId().equals(sessionId) && run.status() == RunStatus.QUEUED) {
                return false;
            }
        }
        return false;
    }

    /**
     * 过闸提交：先校验令牌并续租，再在状态的副本上应用写入，全部成功才替换。接口说明见执行存储端口。
     */
    @Override
    public boolean commit(SessionId sessionId, RunId runId, HolderToken token, Duration lease, List<Write> writes) {
        synchronized (lock) {
            SessionRow row = state.sessions.get(sessionId);
            if (row == null || !row.heldBy(runId, token)) {
                return false;
            }
            State next = state.copy();
            next.sessions.put(sessionId, row.renew(clock.now().plus(lease)));
            try {
                if (!apply(next, sessionId, runId, writes)) {
                    return false;
                }
            } catch (RuntimeException exception) {
                throw new IllegalStateException("提交里有不合法的写入，整批作废：" + exception.getMessage(), exception);
            }
            state = next;
            return true;
        }
    }

    private boolean apply(State next, SessionId sessionId, RunId runId, List<Write> writes) {
        for (Write write : writes) {
            if (write instanceof AppendEntry append) {
                appendEntry(next, sessionId, runId, append.entry());
            } else if (write instanceof AppendToolLedger append) {
                appendToolLedger(next, runId, append.record());
            } else if (write instanceof PermitToolLedger permit) {
                permitToolLedger(next, runId, permit.idempotencyKey());
            } else if (write instanceof FinishToolLedger finish) {
                finishToolLedger(next, runId, finish.idempotencyKey(), finish.durationMillis());
            } else if (write instanceof UpdateRun update) {
                if (!updateRun(next, runId, update.run())) {
                    return false;
                }
            } else if (write instanceof ReleaseExecutionRight) {
                next.sessions.put(sessionId, next.sessions.get(sessionId).release());
            } else if (write instanceof UpdateProgress update) {
                updateProgress(next, sessionId, runId, update.text());
            } else if (write instanceof ConsumeRunInputs consume) {
                consumeInputs(next, runId, consume);
            } else if (write instanceof OpenRunWait open) {
                openRunWait(next, runId, open.waitRecord());
            } else if (write instanceof CloseRunWait close) {
                closeRunWait(next, runId, close.status(), close.closedAt());
            } else if (write instanceof AppendApproval append) {
                appendApproval(next, runId, append.approval());
            } else if (write instanceof DecideApproval decide) {
                decideApproval(next, runId, decide);
            } else if (write instanceof AppendRunAttempt append) {
                appendRunAttempt(next, runId, append.attempt());
            }
        }
        return true;
    }

    private void appendToolLedger(State next, RunId runId, ToolLedgerRecord record) {
        if (!record.runId().equals(runId)) {
            throw new IllegalArgumentException("台账行不属于本次提交的运行");
        }
        if (next.toolCalls.putIfAbsent(record.idempotencyKey(), record) != null) {
            throw new IllegalArgumentException("工具幂等键已经存在：" + record.idempotencyKey());
        }
    }

    private void permitToolLedger(State next, RunId runId, ToolIdempotencyKey key) {
        ToolLedgerRecord current = next.toolCalls.get(key);
        if (current == null || !current.runId().equals(runId)) {
            throw new IllegalArgumentException("台账行不存在，或不属于本次提交的运行");
        }
        if (current.status() != ToolLedgerStatus.PENDING) {
            throw new IllegalArgumentException("只有待派发的台账行可以放行：" + key);
        }
        next.toolCalls.put(key, new ToolLedgerRecord(current.runId(), current.callId(), current.toolName(),
                current.riskLevel(), current.replaySafe(), ToolLedgerStatus.DISPATCHING, key,
                current.durationMillis()));
    }

    private void finishToolLedger(State next, RunId runId, ToolIdempotencyKey key, long durationMillis) {
        ToolLedgerRecord current = next.toolCalls.get(key);
        if (current == null || !current.runId().equals(runId)) {
            throw new IllegalArgumentException("台账行不存在，或不属于本次提交的运行");
        }
        if (current.status() == ToolLedgerStatus.FINISHED) {
            throw new IllegalArgumentException("台账行已经结束：" + key);
        }
        next.toolCalls.put(key, new ToolLedgerRecord(current.runId(), current.callId(), current.toolName(),
                current.riskLevel(), current.replaySafe(), ToolLedgerStatus.FINISHED, key, durationMillis));
    }

    private void appendEntry(State next, SessionId sessionId, RunId runId, Entry entry) {
        boolean foreign = !entry.sessionId().equals(sessionId) || !entry.runId().equals(runId);
        if (foreign) {
            throw new IllegalArgumentException("条目不属于本次提交的会话或运行");
        }
        List<Entry> stream = next.entries.get(sessionId);
        boolean taken = stream.stream().anyMatch(existing -> existing.seq() == entry.seq());
        if (taken) {
            throw new IllegalArgumentException("顺序号 " + entry.seq() + " 已被占用");
        }
        stream.add(entry);
    }

    private boolean updateRun(State next, RunId runId, RunRecord run) {
        RunRecord current = next.runs.get(runId);
        boolean foreign = current == null || !run.runId().equals(runId) || !run.sessionId().equals(current.sessionId());
        if (foreign) {
            throw new IllegalArgumentException("运行记录不存在，或不属于本次提交的运行");
        }
        if (current.status().terminal()) {
            return false;
        }
        RunRecord merged = run;
        if (!Objects.equals(run.quotaReservationId(), current.quotaReservationId())
                || run.quotaBinding() != current.quotaBinding()) {
            merged = new RunRecord(run.runId(), run.sessionId(), run.status(), run.callerRef(), run.requestId(),
                    run.configHash(), run.input(), run.finishCause(), run.turnCount(), run.interruptions(),
                    run.usage(), run.createdAt(), run.finishedAt(), run.scopeRef(), run.resumeFromRunId(),
                    run.resumeSeq(), current.quotaReservationId(), current.quotaBinding());
        }
        next.runs.put(runId, merged);
        return true;
    }

    private void updateProgress(State next, SessionId sessionId, RunId runId, String text) {
        RunRecord current = next.runs.get(runId);
        boolean foreign = current == null || !current.sessionId().equals(sessionId);
        if (foreign) {
            throw new IllegalArgumentException("运行记录不存在，或不属于本次提交的会话");
        }
        if (text.isEmpty()) {
            next.progress.remove(runId);
        } else {
            next.progress.put(runId, text);
        }
    }

    private void openRunWait(State next, RunId runId, RunWaitRecord wait) {
        if (!wait.runId().equals(runId)) {
            throw new IllegalArgumentException("等待记录不属于本次提交的运行");
        }
        WaitRow existing = next.waits.get(runId);
        if (existing != null && existing.record().closedAt() == null) {
            throw new IllegalArgumentException("运行已经有未关闭的等待：" + runId);
        }
        Map<String, SignalRow> inbox = next.signals.computeIfAbsent(runId,
                ignored -> new LinkedHashMap<>(MAP_CAPACITY));
        Instant earliest = null;
        for (String key : wait.signalKeys()) {
            SignalRow signal = inbox.get(key);
            if (signal != null && signal.consumedAt() == null) {
                inbox.put(key, new SignalRow(key, signal.deliveredAt(), wait.createdAt()));
                if (earliest == null || signal.deliveredAt().isBefore(earliest)) {
                    earliest = signal.deliveredAt();
                }
            }
        }
        String status = earliest == null ? wait.status() : SIGNALED_STATUS;
        Instant wakeAt = earliest == null ? wait.deadline() : earlier(wait.deadline(), earliest);
        RunWaitRecord stored = new RunWaitRecord(wait.runId(), wait.signalKeys(), wait.deadline(),
                wait.checkpoint(), wait.reason(), status, wait.createdAt(), null);
        next.waits.put(runId, new WaitRow(stored, wakeAt));
    }

    private void closeRunWait(State next, RunId runId, String status, Instant closedAt) {
        WaitRow current = next.waits.get(runId);
        if (current == null) {
            throw new IllegalArgumentException("运行没有等待记录：" + runId);
        }
        consumePendingSignals(next, runId, closedAt);
        if (current.record().closedAt() != null) {
            return;
        }
        RunWaitRecord record = current.record();
        RunWaitRecord closed = new RunWaitRecord(record.runId(), record.signalKeys(), record.deadline(),
                record.checkpoint(), record.reason(), status, record.createdAt(), closedAt);
        next.waits.put(runId, new WaitRow(closed, null));
    }

    /**
     * 把还没消费的提前信号标记为已消费，避免它们唤醒下一次等待。
     *
     * @param next  提交的副本
     * @param runId 运行标识
     * @param at    消费时间
     */
    private static void consumePendingSignals(State next, RunId runId, Instant at) {
        Map<String, SignalRow> inbox = next.signals.get(runId);
        if (inbox == null) {
            return;
        }
        for (Map.Entry<String, SignalRow> entry : inbox.entrySet()) {
            SignalRow row = entry.getValue();
            if (row.consumedAt() == null) {
                entry.setValue(new SignalRow(row.key(), row.deliveredAt(), at));
            }
        }
    }

    /**
     * 取两个时间里较早的一个，其中一个为空时取另一个。
     *
     * @param first  第一个时间，可空
     * @param second 第二个时间，可空
     * @return 较早的时间，两个都为空时为空
     */
    private static Instant earlier(Instant first, Instant second) {
        if (first == null) {
            return second;
        }
        if (second == null) {
            return first;
        }
        return first.isBefore(second) ? first : second;
    }

    private void appendApproval(State next, RunId runId, ApprovalRecord approval) {
        if (!approval.runId().equals(runId)) {
            throw new IllegalArgumentException("审批记录不属于本次提交的运行");
        }
        ApprovalKey key = new ApprovalKey(runId, approval.callId());
        if (next.approvals.putIfAbsent(key, approval) != null) {
            throw new IllegalArgumentException("审批已经存在：" + approval.callId());
        }
    }

    private void decideApproval(State next, RunId runId, DecideApproval decide) {
        ApprovalKey key = new ApprovalKey(runId, decide.callId());
        ApprovalRecord current = next.approvals.get(key);
        if (current == null) {
            throw new IllegalArgumentException("审批记录不存在：" + decide.callId());
        }
        if (!PENDING_STATUS.equals(current.status())) {
            throw new IllegalArgumentException("审批已经决定：" + decide.callId());
        }
        ApprovalRecord decided = new ApprovalRecord(current.runId(), current.callId(), current.toolName(),
                current.parameters(), current.suggestion(), current.riskLevel(), decide.status(), decide.approverRef(),
                decide.decidedAt(), decide.reason(), current.deadline(), current.scopeRef(), current.createdAt());
        next.approvals.put(key, decided);
    }

    private void appendRunAttempt(State next, RunId runId, RunAttemptRecord attempt) {
        if (!attempt.runId().equals(runId)) {
            throw new IllegalArgumentException("尝试记录不属于本次提交的运行");
        }
        AttemptKey key = new AttemptKey(runId, attempt.attemptNo());
        if (next.attempts.putIfAbsent(key, attempt) != null) {
            throw new IllegalArgumentException("尝试序号已经存在：" + attempt.attemptNo());
        }
    }

    /**
     * 创建一个任务并绑定会话。接口说明见执行存储端口。
     */
    @Override
    public TaskRecord createTask(SessionId sessionId, String agentKey, String callerRef, String scopeRef,
            String goal, String acceptance, Instant createdAt) {
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        synchronized (lock) {
            if (!state.sessions.containsKey(sessionId)) {
                throw new IllegalArgumentException("会话不存在：" + sessionId);
            }
            if (state.tasksBySession.containsKey(sessionId)) {
                throw new IllegalArgumentException("会话已经绑定任务：" + sessionId);
            }
            String taskId = Long.toString(nextTaskId++);
            TaskRecord record = new TaskRecord(taskId, sessionId, agentKey, callerRef, scopeRef, goal, acceptance,
                    createdAt, null);
            state.tasks.put(taskId, record);
            state.tasksBySession.put(sessionId, taskId);
            return record;
        }
    }

    /**
     * 按标识读任务。接口说明见执行存储端口。
     */
    @Override
    public Optional<TaskRecord> task(String taskId) {
        synchronized (lock) {
            return Optional.ofNullable(state.tasks.get(taskId));
        }
    }

    /**
     * 按会话读任务。接口说明见执行存储端口。
     */
    @Override
    public Optional<TaskRecord> taskBySession(SessionId sessionId) {
        synchronized (lock) {
            String taskId = state.tasksBySession.get(sessionId);
            return taskId == null ? Optional.empty() : Optional.ofNullable(state.tasks.get(taskId));
        }
    }

    /**
     * 按作用域列出任务。接口说明见执行存储端口。
     */
    @Override
    public List<TaskRecord> tasks(String scopeRef, int limit) {
        if (scopeRef == null || scopeRef.isBlank()) {
            throw new IllegalArgumentException("任务查询必须带作用域引用");
        }
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        synchronized (lock) {
            List<TaskRecord> matched = new ArrayList<>();
            for (TaskRecord task : state.tasks.values()) {
                if (scopeRef.equals(task.scopeRef())) {
                    matched.add(task);
                }
            }
            matched.sort(Comparator.comparing(TaskRecord::createdAt).thenComparing(TaskRecord::taskId));
            return matched.size() <= limit ? List.copyOf(matched) : List.copyOf(matched.subList(0, limit));
        }
    }

    /**
     * 关闭任务。接口说明见执行存储端口。
     */
    @Override
    public boolean closeTask(String taskId, Instant closedAt) {
        Objects.requireNonNull(closedAt, "关闭时间不能为空");
        synchronized (lock) {
            TaskRecord current = state.tasks.get(taskId);
            if (current == null || current.closedAt() != null) {
                return false;
            }
            TaskRecord closed = new TaskRecord(current.taskId(), current.sessionId(), current.agentKey(),
                    current.callerRef(), current.scopeRef(), current.goal(), current.acceptance(),
                    current.createdAt(), closedAt);
            state.tasks.put(taskId, closed);
            return true;
        }
    }

    /**
     * 按运行读等待记录。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunWaitRecord> runWait(RunId runId) {
        synchronized (lock) {
            WaitRow row = state.waits.get(runId);
            return row == null ? Optional.empty() : Optional.of(row.record());
        }
    }

    /**
     * 取已经到期的等待记录。接口说明见执行存储端口。
     */
    @Override
    public List<RunWaitRecord> dueRunWaits(Instant now, int limit) {
        Objects.requireNonNull(now, "当前时间不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        synchronized (lock) {
            List<WaitRow> due = new ArrayList<>();
            for (WaitRow row : state.waits.values()) {
                boolean reached = row.record().closedAt() == null && row.wakeAt() != null
                        && !row.wakeAt().isAfter(now);
                if (reached) {
                    due.add(row);
                }
            }
            due.sort(Comparator.comparing(row -> row.record().deadline(),
                    Comparator.nullsLast(Comparator.naturalOrder())));
            List<RunWaitRecord> records = new ArrayList<>(Math.min(due.size(), limit));
            for (WaitRow row : due) {
                if (records.size() >= limit) {
                    break;
                }
                records.add(row.record());
            }
            return records;
        }
    }

    /**
     * 投递一个信号。接口说明见执行存储端口。
     */
    @Override
    public SignalDelivery deliverSignal(RunId runId, String signalKey, Instant at) {
        Objects.requireNonNull(signalKey, "信号键不能为空");
        Objects.requireNonNull(at, "投递时间不能为空");
        if (signalKey.isBlank()) {
            throw new IllegalArgumentException("信号键不能为空白");
        }
        synchronized (lock) {
            RunRecord run = state.runs.get(runId);
            if (run == null) {
                return SignalDelivery.NOT_FOUND;
            }
            WaitRow row = state.waits.get(runId);
            Map<String, SignalRow> inbox = state.signals.get(runId);
            if (row == null) {
                if (run.status().terminal()) {
                    return SignalDelivery.CLOSED;
                }
                return storeEarlySignal(runId, signalKey, at);
            }
            RunWaitRecord record = row.record();
            if (record.closedAt() != null) {
                return SignalDelivery.CLOSED;
            }
            if (inbox != null && inbox.containsKey(signalKey)) {
                return SignalDelivery.DUPLICATE;
            }
            if (!record.signalKeys().contains(signalKey)) {
                return SignalDelivery.INVALID;
            }
            if (SIGNALED_STATUS.equals(record.status())) {
                return SignalDelivery.DUPLICATE;
            }
            state.signals.computeIfAbsent(runId, ignored -> new LinkedHashMap<>(MAP_CAPACITY))
                    .put(signalKey, new SignalRow(signalKey, at, at));
            RunWaitRecord signaled = new RunWaitRecord(record.runId(), record.signalKeys(), record.deadline(),
                    record.checkpoint(), record.reason(), SIGNALED_STATUS, record.createdAt(), null);
            state.waits.put(runId, new WaitRow(signaled, earlier(row.wakeAt(), at)));
            return SignalDelivery.DELIVERED;
        }
    }

    /**
     * 保存一个提前到达的信号；同一个键已经存在时报告重复。
     *
     * @param runId     运行标识
     * @param signalKey 信号键
     * @param at        投递时间
     * @return 投递结论
     */
    private SignalDelivery storeEarlySignal(RunId runId, String signalKey, Instant at) {
        Map<String, SignalRow> inbox = state.signals.computeIfAbsent(runId,
                ignored -> new LinkedHashMap<>(MAP_CAPACITY));
        if (inbox.containsKey(signalKey)) {
            return SignalDelivery.DUPLICATE;
        }
        inbox.put(signalKey, new SignalRow(signalKey, at, null));
        return SignalDelivery.DELIVERED;
    }

    /**
     * 关闭等待。接口说明见执行存储端口。
     */
    @Override
    public boolean closeRunWait(RunId runId, String status, Instant closedAt) {
        Objects.requireNonNull(status, "等待状态不能为空");
        Objects.requireNonNull(closedAt, "关闭时间不能为空");
        synchronized (lock) {
            WaitRow row = state.waits.get(runId);
            if (row == null || row.record().closedAt() != null) {
                return false;
            }
            State next = state.copy();
            closeRunWait(next, runId, status, closedAt);
            state = next;
            return true;
        }
    }

    /**
     * 取消一个挂起中的运行。接口说明见执行存储端口。
     */
    @Override
    public boolean cancelWaiting(RunId runId, Instant finishedAt) {
        Objects.requireNonNull(finishedAt, "结束时间不能为空");
        synchronized (lock) {
            RunRecord current = state.runs.get(runId);
            if (current == null || current.status() != RunStatus.WAITING
                    || !state.cancelRequests.containsKey(runId)) {
                return false;
            }
            SessionRow session = state.sessions.get(current.sessionId());
            boolean held = session != null && runId.equals(session.activeRun())
                    && session.leaseActiveAt(clock.now());
            if (held) {
                return false;
            }
            State next = state.copy();
            RunRecord cancelled = new RunRecord(current.runId(), current.sessionId(), RunStatus.CANCELLED,
                    current.callerRef(), current.requestId(), current.configHash(), current.input(),
                    FinishCause.CANCELLED, current.turnCount(), current.interruptions(), current.usage(),
                    current.createdAt(), finishedAt, current.scopeRef(), current.resumeFromRunId(),
                    current.resumeSeq(), current.quotaReservationId(), current.quotaBinding());
            next.runs.put(runId, cancelled);
            if (next.waits.get(runId) != null) {
                closeRunWait(next, runId, "CANCELLED", finishedAt);
            }
            state = next;
            return true;
        }
    }

    /**
     * 读一个运行的全部审批记录。接口说明见执行存储端口。
     */
    @Override
    public List<ApprovalRecord> approvals(RunId runId) {
        synchronized (lock) {
            return state.approvals.values().stream()
                    .filter(approval -> approval.runId().equals(runId))
                    .toList();
        }
    }

    /**
     * 按作用域列出待确认的审批。接口说明见执行存储端口。
     */
    @Override
    public List<ApprovalRecord> pendingApprovals(String scopeRef, int limit) {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        synchronized (lock) {
            List<ApprovalRecord> pending = new ArrayList<>();
            for (ApprovalRecord approval : state.approvals.values()) {
                if (PENDING_STATUS.equals(approval.status()) && scopeRef.equals(approval.scopeRef())) {
                    pending.add(approval);
                }
            }
            pending.sort(APPROVAL_ORDER);
            return pending.size() <= limit ? pending : new ArrayList<>(pending.subList(0, limit));
        }
    }

    /**
     * 按作用域、状态与创建时间列出审批。接口说明见执行存储端口。
     */
    @Override
    public List<ApprovalRecord> queryApprovals(String scopeRef, ApprovalStatus status, Instant from, Instant to,
            int limit) {
        return queryApprovals(scopeRef, status, from, to, null, null, null, limit);
    }

    /**
     * 按作用域、状态与创建时间列出审批，并从游标之后继续。接口说明见执行存储端口。
     */
    @Override
    public List<ApprovalRecord> queryApprovals(String scopeRef, ApprovalStatus status, Instant from, Instant to,
            Instant afterCreatedAt, RunId afterRunId, String afterCallId, int limit) {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        requireCursorParts(afterCreatedAt, afterRunId, afterCallId);
        synchronized (lock) {
            List<ApprovalRecord> matches = new ArrayList<>();
            for (ApprovalRecord approval : state.approvals.values()) {
                boolean sameScope = scopeRef.equals(approval.scopeRef());
                boolean sameStatus = status == null || status.code().equals(approval.status());
                boolean afterFrom = from == null || !approval.createdAt().isBefore(from);
                boolean beforeTo = to == null || !approval.createdAt().isAfter(to);
                boolean afterCursor = afterCreatedAt == null
                        || compareApproval(approval, afterCreatedAt, afterRunId, afterCallId) > 0;
                if (sameScope && sameStatus && afterFrom && beforeTo && afterCursor) {
                    matches.add(approval);
                }
            }
            matches.sort(APPROVAL_ORDER);
            return matches.size() <= limit ? matches : new ArrayList<>(matches.subList(0, limit));
        }
    }

    /**
     * 记录一次审批决定，只更新审批行。接口说明见执行存储端口。
     */
    @Override
    public boolean recordApprovalDecision(RunId runId, String callId, ApprovalStatus status, String approverRef,
            String reason, Instant decidedAt) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(callId, "调用标识不能为空");
        Objects.requireNonNull(status, "审批状态不能为空");
        Objects.requireNonNull(approverRef, "审批人标识不能为空");
        Objects.requireNonNull(decidedAt, "决定时间不能为空");
        if (!status.decided()) {
            throw new IllegalArgumentException("决定后的审批状态不能是待确认");
        }
        synchronized (lock) {
            ApprovalKey key = new ApprovalKey(runId, callId);
            ApprovalRecord current = state.approvals.get(key);
            if (current == null || !PENDING_STATUS.equals(current.status())) {
                return false;
            }
            String decisionReason = reason == null ? "" : reason;
            ApprovalRecord decided = new ApprovalRecord(current.runId(), current.callId(), current.toolName(),
                    current.parameters(), current.suggestion(), current.riskLevel(), status.code(), approverRef,
                    decidedAt, decisionReason, current.deadline(), current.scopeRef(), current.createdAt());
            state.approvals.put(key, decided);
            return true;
        }
    }

    /**
     * 按原运行取它的后继运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> successorOf(RunId runId) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        synchronized (lock) {
            return state.runs.values().stream()
                    .filter(run -> runId.equals(run.resumeFromRunId()))
                    .findFirst();
        }
    }

    /**
     * 读一个原运行的全部对账记录。接口说明见执行存储端口。
     */
    @Override
    public List<ReconciliationRecord> reconciliations(RunId runId) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        synchronized (lock) {
            return state.reconciliations.values().stream()
                    .filter(record -> record.runId().equals(runId))
                    .sorted(Comparator.comparing(ReconciliationRecord::decidedAt))
                    .toList();
        }
    }

    /**
     * 按运行与调用读一条对账记录。接口说明见执行存储端口。
     */
    @Override
    public Optional<ReconciliationRecord> reconciliation(RunId runId, String callId) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(callId, "调用标识不能为空");
        synchronized (lock) {
            return Optional.ofNullable(state.reconciliations.get(new ReconciliationKey(runId, callId)));
        }
    }

    /**
     * 按作用域与受理时间列出待对账运行。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> pendingReconciliations(String scopeRef, Instant from, Instant to, int limit) {
        return pendingReconciliations(scopeRef, from, to, null, null, limit);
    }

    /**
     * 按作用域与受理时间列出待对账运行，并从游标之后继续。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> pendingReconciliations(String scopeRef, Instant from, Instant to, Instant afterCreatedAt,
            RunId afterRunId, int limit) {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        requireRunCursorParts(afterCreatedAt, afterRunId);
        synchronized (lock) {
            List<RunRecord> pending = new ArrayList<>();
            for (RunRecord run : state.runs.values()) {
                boolean required = run.status() == RunStatus.FAILED
                        && run.finishCause() == FinishCause.RECONCILIATION_REQUIRED;
                boolean sameScope = scopeRef.equals(run.scopeRef());
                boolean afterFrom = from == null || !run.createdAt().isBefore(from);
                boolean beforeTo = to == null || !run.createdAt().isAfter(to);
                boolean afterCursor = afterCreatedAt == null
                        || compareRun(run, afterCreatedAt, afterRunId) > 0;
                if (required && sameScope && afterFrom && beforeTo && afterCursor
                        && reconciliationsOf(run.runId()).isEmpty()) {
                    pending.add(run);
                }
            }
            pending.sort(RUN_ORDER);
            return pending.size() <= limit ? pending : new ArrayList<>(pending.subList(0, limit));
        }
    }

    /**
     * 按作用域、裁决与决定时间列出已裁决的对账记录。接口说明见执行存储端口。
     */
    @Override
    public List<ReconciliationRecord> queryReconciliations(String scopeRef, ReconciliationDecision decision,
            Instant from, Instant to, int limit) {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        synchronized (lock) {
            List<ReconciliationRecord> matches = new ArrayList<>();
            for (ReconciliationRecord record : state.reconciliations.values()) {
                boolean sameScope = scopeRef.equals(record.scopeRef());
                boolean sameDecision = decision == null || decision == record.decision();
                boolean afterFrom = from == null || !record.decidedAt().isBefore(from);
                boolean beforeTo = to == null || !record.decidedAt().isAfter(to);
                if (sameScope && sameDecision && afterFrom && beforeTo) {
                    matches.add(record);
                }
            }
            matches.sort(Comparator.comparing(ReconciliationRecord::decidedAt));
            return matches.size() <= limit ? matches : new ArrayList<>(matches.subList(0, limit));
        }
    }

    /**
     * 记录一次对账裁决。接口说明见执行存储端口。
     */
    @Override
    public boolean recordReconciliationDecision(ReconciliationRecord record) {
        Objects.requireNonNull(record, "对账记录不能为空");
        synchronized (lock) {
            ReconciliationKey key = new ReconciliationKey(record.runId(), record.callId());
            if (state.reconciliations.containsKey(key)) {
                return false;
            }
            state.reconciliations.put(key, record);
            return true;
        }
    }

    /**
     * 一个原运行现有的对账记录，不要求调用方已经持锁。
     *
     * @param runId 原运行标识
     * @return 对账记录，没有时为空列表
     */
    private List<ReconciliationRecord> reconciliationsOf(RunId runId) {
        return state.reconciliations.values().stream()
                .filter(record -> record.runId().equals(runId))
                .toList();
    }

    /**
     * 追加一条运行尝试记录。接口说明见执行存储端口。
     */
    @Override
    public void appendRunAttempt(RunAttemptRecord attempt) {
        Objects.requireNonNull(attempt, "运行尝试记录不能为空");
        synchronized (lock) {
            appendRunAttempt(state, attempt.runId(), attempt);
        }
    }

    /**
     * 读一个运行的全部模型尝试。接口说明见执行存储端口。
     */
    @Override
    public List<RunAttemptRecord> runAttempts(RunId runId) {
        synchronized (lock) {
            return state.attempts.values().stream()
                    .filter(attempt -> attempt.runId().equals(runId))
                    .sorted(Comparator.comparingInt(RunAttemptRecord::attemptNo))
                    .toList();
        }
    }

    /**
     * 删除开始时间早于截止时刻的尝试记录。接口说明见执行存储端口。
     */
    @Override
    public int deleteRunAttemptsBefore(Instant cutoff, int limit) {
        Objects.requireNonNull(cutoff, "截止时刻不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("单次清理上限必须是正数");
        }
        synchronized (lock) {
            List<AttemptKey> expired = state.attempts.entrySet().stream()
                    .filter(entry -> entry.getValue().startedAt().isBefore(cutoff))
                    .map(Map.Entry::getKey)
                    .limit(limit)
                    .toList();
            expired.forEach(state.attempts::remove);
            return expired.size();
        }
    }

    /**
     * 读一个作用域在某个周期的配额用量。接口说明见执行存储端口。
     */
    @Override
    public Optional<QuotaUsage> quotaUsage(String scopeRef, Instant periodStart) {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        Objects.requireNonNull(periodStart, "周期起点不能为空");
        synchronized (lock) {
            return Optional.ofNullable(state.quotas.get(new QuotaKey(scopeRef, periodStart)));
        }
    }

    /**
     * 原子累加配额用量。接口说明见执行存储端口。
     */
    @Override
    public QuotaUsage addQuotaUsage(String scopeRef, String callerRef, Instant periodStart, int runs, long tokens,
            Instant updatedAt) {
        Objects.requireNonNull(scopeRef, "作用域引用不能为空");
        Objects.requireNonNull(callerRef, "调用者标识不能为空");
        Objects.requireNonNull(periodStart, "周期起点不能为空");
        Objects.requireNonNull(updatedAt, "更新时间不能为空");
        synchronized (lock) {
            QuotaKey key = new QuotaKey(scopeRef, periodStart);
            QuotaUsage current = state.quotas.get(key);
            int usedRuns = current == null ? runs : current.runs() + runs;
            long usedTokens = current == null ? tokens : current.tokens() + tokens;
            QuotaUsage updated = new QuotaUsage(scopeRef, callerRef, periodStart, usedRuns, usedTokens, updatedAt);
            state.quotas.put(key, updated);
            return updated;
        }
    }

    /**
     * 保存一个大对象。接口说明见执行存储端口。
     */
    @Override
    public boolean saveBlob(BlobRecord blob) {
        Objects.requireNonNull(blob, "大对象记录不能为空");
        synchronized (lock) {
            return state.blobs.putIfAbsent(blob.sha256(), blob) == null;
        }
    }

    /**
     * 按内容哈希读大对象。接口说明见执行存储端口。
     */
    @Override
    public Optional<BlobRecord> blob(String sha256) {
        synchronized (lock) {
            return Optional.ofNullable(state.blobs.get(sha256));
        }
    }

    /**
     * 按内容哈希删除大对象。接口说明见执行存储端口。
     */
    @Override
    public boolean deleteBlob(String sha256) {
        synchronized (lock) {
            return state.blobs.remove(sha256) != null;
        }
    }

    /**
     * 读一个运行里属于某个编排节点或阶段的条目。接口说明见执行存储端口。
     */
    @Override
    public List<Entry> entriesByNode(RunId runId, String nodeId) {
        Objects.requireNonNull(nodeId, "节点标识不能为空");
        synchronized (lock) {
            return state.entries.values().stream()
                    .flatMap(List::stream)
                    .filter(entry -> entry.runId().equals(runId) && nodeId.equals(entry.nodeId()))
                    .sorted(Comparator.comparingLong(Entry::seq))
                    .toList();
        }
    }

    /**
     * 按标识读会话。接口说明见执行存储端口。
     */
    @Override
    public Optional<SessionRecord> session(SessionId sessionId) {
        synchronized (lock) {
            SessionRow row = state.sessions.get(sessionId);
            return row == null ? Optional.empty() : Optional.of(row.record());
        }
    }

    /**
     * 按标识读运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> run(RunId runId) {
        synchronized (lock) {
            return Optional.ofNullable(state.runs.get(runId));
        }
    }

    /**
     * 按会话列出运行。接口说明见执行存储端口。
     */
    @Override
    public List<RunRecord> runsBySession(SessionId sessionId, int limit) {
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        if (limit < 1) {
            throw new IllegalArgumentException("最多取几条必须是正数，实际是 " + limit);
        }
        synchronized (lock) {
            List<RunRecord> matched = new ArrayList<>();
            for (RunRecord run : state.runs.values()) {
                if (run.sessionId().equals(sessionId)) {
                    matched.add(run);
                }
            }
            matched.sort(Comparator.comparing(RunRecord::createdAt).reversed()
                    .thenComparing(run -> run.runId().value(), Comparator.reverseOrder()));
            return matched.size() <= limit ? List.copyOf(matched) : List.copyOf(matched.subList(0, limit));
        }
    }

    /**
     * 读运行上暂存的生成中文本。接口说明见执行存储端口。
     */
    @Override
    public Optional<String> progress(RunId runId) {
        synchronized (lock) {
            return Optional.ofNullable(state.progress.get(runId));
        }
    }

    /**
     * 取会话里最早受理的、仍在排队中的运行。接口说明见执行存储端口。
     */
    @Override
    public Optional<RunRecord> nextQueuedRun(SessionId sessionId) {
        synchronized (lock) {
            return state.runs.values().stream()
                    .filter(run -> run.sessionId().equals(sessionId) && run.status() == RunStatus.QUEUED
                            && run.quotaBinding() != QuotaBindingState.PENDING)
                    .findFirst();
        }
    }

    /**
     * 登记取消请求：未结束且还没有登记过时才写入。接口说明见执行存储端口。
     */
    @Override
    public boolean requestCancel(RunId runId, Instant at) {
        synchronized (lock) {
            RunRecord current = state.runs.get(runId);
            if (current == null || current.status().terminal()) {
                return false;
            }
            return state.cancelRequests.putIfAbsent(runId, at) == null;
        }
    }

    /**
     * 运行上是否已经登记取消请求。接口说明见执行存储端口。
     */
    @Override
    public boolean cancelRequested(RunId runId) {
        synchronized (lock) {
            return state.cancelRequests.containsKey(runId);
        }
    }

    /**
     * 取消一个排队中的运行：没有持有者握着这次运行的执行权时才生效。接口说明见执行存储端口。
     */
    @Override
    public boolean cancelQueued(RunId runId, Instant finishedAt) {
        synchronized (lock) {
            RunRecord current = state.runs.get(runId);
            if (current == null || current.status() != RunStatus.QUEUED) {
                return false;
            }
            if (!state.cancelRequests.containsKey(runId)) {
                return false;
            }
            SessionRow row = state.sessions.get(current.sessionId());
            boolean held = row != null && runId.equals(row.activeRun()) && row.leaseActiveAt(clock.now());
            if (held) {
                return false;
            }
            state.runs.put(runId, new RunRecord(current.runId(), current.sessionId(), RunStatus.CANCELLED,
                    current.callerRef(), current.requestId(), current.configHash(), current.input(),
                    FinishCause.CANCELLED, current.turnCount(), current.interruptions(), current.usage(),
                    current.createdAt(), finishedAt, current.scopeRef(), current.resumeFromRunId(),
                    current.resumeSeq(), current.quotaReservationId(), current.quotaBinding()));
            return true;
        }
    }

    /**
     * 丢弃一次刚受理、还没有条目也没有持有者的排队运行，并删除它的幂等映射。接口说明见执行存储端口。
     */
    @Override
    public boolean discardQueued(RunId runId) {
        synchronized (lock) {
            if (discardFails) {
                return false;
            }
            RunRecord current = state.runs.get(runId);
            if (current == null || current.status() != RunStatus.QUEUED) {
                return false;
            }
            SessionRow row = state.sessions.get(current.sessionId());
            if (row != null && runId.equals(row.activeRun()) && row.leaseActiveAt(clock.now())) {
                return false;
            }
            List<Entry> stream = state.entries.get(current.sessionId());
            if (stream != null && stream.stream().anyMatch(entry -> entry.runId().equals(runId))) {
                return false;
            }
            state.runs.remove(runId);
            state.idempotency.entrySet().removeIf(entry -> entry.getValue().equals(runId));
            state.progress.remove(runId);
            state.cancelRequests.remove(runId);
            return true;
        }
    }

    /**
     * 让后续的丢弃请求返回失败，用来验证受理方改用取消兜底。只用于测试。
     *
     * @param fail 为 true 时丢弃总是返回 false
     */
    public void failDiscard(boolean fail) {
        this.discardFails = fail;
    }

    /**
     * 增量读取条目。接口说明见执行存储端口。
     */
    @Override
    public List<Entry> entries(SessionId sessionId, long afterSeq) {
        synchronized (lock) {
            return state.entries.getOrDefault(sessionId, List.of()).stream()
                    .filter(entry -> entry.seq() > afterSeq)
                    .toList();
        }
    }

    /**
     * 读一个运行的全部工具台账行。接口说明见执行存储端口。
     */
    @Override
    public List<ToolLedgerRecord> toolCalls(RunId runId) {
        synchronized (lock) {
            return state.toolCalls.values().stream()
                    .filter(record -> record.runId().equals(runId))
                    .toList();
        }
    }

    /**
     * 保存一份配置快照，已经存在的哈希复用原快照。接口说明见执行存储端口。
     */
    @Override
    public boolean saveConfigSnapshot(ConfigSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "配置快照不能为空");
        configSaves.incrementAndGet();
        return configSnapshots.putIfAbsent(snapshot.hash(), snapshot) == null;
    }

    /**
     * 按内容哈希读配置快照。接口说明见执行存储端口。
     */
    @Override
    public Optional<ConfigSnapshot> configSnapshot(ConfigSnapshotHash hash) {
        Objects.requireNonNull(hash, "配置快照哈希不能为空");
        return Optional.ofNullable(configSnapshots.get(hash));
    }

    /**
     * 只读探针：保存配置快照被调用了几次，用来守住在配置不变时不写库。
     *
     * @return 调用次数
     */
    public int configSaves() {
        return configSaves.get();
    }

    /**
     * 只读探针：这个会话上当前是否有人握着未过期的执行权。
     *
     * @param sessionId 会话标识
     * @return 有未过期的租约时为 true
     */
    public boolean executionRightHeld(SessionId sessionId) {
        synchronized (lock) {
            SessionRow row = state.sessions.get(sessionId);
            return row != null && row.leaseActiveAt(clock.now());
        }
    }
}
