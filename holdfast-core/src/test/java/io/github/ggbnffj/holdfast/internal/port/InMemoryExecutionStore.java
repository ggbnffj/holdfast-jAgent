package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunInputRecord;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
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

    private final Clock clock;
    private final Object lock = new Object();
    private final Map<ConfigSnapshotHash, ConfigSnapshot> configSnapshots = new ConcurrentHashMap<>(MAP_CAPACITY);
    private final AtomicInteger configSaves = new AtomicInteger();
    private long nextSessionId = FIRST_ID;
    private long nextRunId = FIRST_ID;
    private long nextInputId = FIRST_ID;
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

        State copy() {
            State next = new State();
            next.sessions.putAll(sessions);
            next.runs.putAll(runs);
            next.progress.putAll(progress);
            next.idempotency.putAll(idempotency);
            next.toolCalls.putAll(toolCalls);
            next.cancelRequests.putAll(cancelRequests);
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
            RunId runId = new RunId(Long.toString(nextRunId++));
            RunRecord record = new RunRecord(runId, sessionId, RunStatus.QUEUED, draft.callerRef(), draft.requestId(),
                    draft.configHash(), draft.input(), null, NO_TURNS, NO_TURNS, Usage.NONE, draft.createdAt(), null);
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
                if (run.status() == RunStatus.QUEUED && queued.size() < limit) {
                    queued.add(run);
                }
            }
            return queued;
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
            if (row == null || !row.freeAt(clock.now()) || !oldestQueued(sessionId, runId)) {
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
        next.runs.put(runId, run);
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
                    .filter(run -> run.sessionId().equals(sessionId) && run.status() == RunStatus.QUEUED)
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
                    current.createdAt(), finishedAt));
            return true;
        }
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
