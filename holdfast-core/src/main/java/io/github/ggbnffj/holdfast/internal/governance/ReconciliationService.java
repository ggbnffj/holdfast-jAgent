package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalRequest;
import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ReconciliationRecord;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * 对账域服务：查询待对账运行、读取未知写调用、提交人工裁决并创建后继运行。
 *
 * 职责说明：
 * 结果未知的写调用由接管路径以 RECONCILIATION_REQUIRED 结束原运行。裁决发生在原运行已经失败、没有持有者的时候，
 * 所以本服务只写对账专用行，不写会话条目；后继运行的持有者在启动提交里以 reconciliation.decided 条目把裁决落成事实。
 * 原运行保持 FAILED 终态，台账行与条目都不改写。
 *
 * 裁决先持久化，再创建后继运行。崩溃在两步之间时，重复调用按同一结论幂等处理，并补建缺失的后继运行，
 * 所以已裁决的调用不会被重复执行。后继运行在同一会话里记录原运行与恢复游标，从原边界继续。
 *
 * 约束说明：
 * 重复裁决同一结论是幂等的，不同结论按冲突拒绝；不在授权名单里的裁决人一律拒绝。管理类查询必须带作用域，
 * 分页只做条数上限，游标分页留给 HTTP 层。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public final class ReconciliationService {

    /** 参数摘要的字符上限。 */
    private static final int PARAMETER_SUMMARY_CHARS = 200;

    /** 参数摘要被截断时的标记。 */
    private static final String SUMMARY_ELLIPSIS = "…";

    /** 后继运行请求标识的前缀：一个原运行一次对账一个。 */
    private static final String SUCCESSOR_REQUEST_PREFIX = "reconcile:";

    /** 请求标识里连接各段的分隔符。 */
    private static final String REQUEST_SEPARATOR = ":";

    /** 后继运行不受会话排队上限约束，使用一个足够大的上限。 */
    private static final int NO_QUEUE_LIMIT = Integer.MAX_VALUE;

    /** 管理类查询缺少作用域时报告的原因。 */
    private static final String SCOPE_REQUIRED = "对账查询必须带作用域引用";

    /** 执行存储。 */
    private final ExecutionStore store;

    /** 授权策略，复用审批策略的裁决人校验。 */
    private final ApprovalPolicy policy;

    /** 时钟。 */
    private final Clock clock;

    /** 后继运行创建之后的调度回调，默认什么也不做。 */
    private final Consumer<RunId> scheduler;

    /**
     * 用存储、策略、时钟与调度回调构造。
     *
     * @param store     执行存储
     * @param policy    授权策略
     * @param clock     时钟
     * @param scheduler 后继运行创建之后的调度回调
     */
    public ReconciliationService(ExecutionStore store, ApprovalPolicy policy, Clock clock, Consumer<RunId> scheduler) {
        this.store = Objects.requireNonNull(store, "执行存储不能为空");
        this.policy = Objects.requireNonNull(policy, "授权策略不能为空");
        this.clock = Objects.requireNonNull(clock, "时钟不能为空");
        this.scheduler = Objects.requireNonNull(scheduler, "调度回调不能为空");
    }

    /**
     * 不调度后继运行的构造，供管理类调用与测试使用。
     *
     * @param store  执行存储
     * @param policy 授权策略
     * @param clock  时钟
     */
    public ReconciliationService(ExecutionStore store, ApprovalPolicy policy, Clock clock) {
        this(store, policy, clock, ignored -> {
        });
    }

    /**
     * 按作用域与受理时间列出待对账运行及其详情。管理类查询必须带作用域。
     *
     * @param scopeRef 作用域引用
     * @param from     受理时间下界，可空
     * @param to       受理时间上界，可空
     * @param limit    最多取几条
     * @return 待对账运行详情
     */
    public List<Detail> pending(String scopeRef, Instant from, Instant to, int limit) {
        List<RunRecord> runs = store.pendingReconciliations(requireScope(scopeRef), from, to, limit);
        return details(runs);
    }

    /**
     * 按作用域与受理时间列出待对账运行及其详情，并从游标之后继续。
     *
     * 游标为上一页最后一条的受理时间与运行标识，二者一起保证同一受理时间下不漏不重。
     *
     * @param scopeRef       作用域引用
     * @param from           受理时间下界，可空
     * @param to             受理时间上界，可空
     * @param afterCreatedAt 游标受理时间，第一页为空
     * @param afterRunId     游标运行标识，第一页为空
     * @param limit          最多取几条
     * @return 待对账运行详情
     */
    public List<Detail> pending(String scopeRef, Instant from, Instant to, Instant afterCreatedAt, RunId afterRunId,
            int limit) {
        List<RunRecord> runs = store.pendingReconciliations(requireScope(scopeRef), from, to, afterCreatedAt,
                afterRunId, limit);
        return details(runs);
    }

    /**
     * 把待对账运行翻译成详情：补齐每个运行的结果未知写调用。
     *
     * @param runs 待对账运行
     * @return 详情
     */
    private List<Detail> details(List<RunRecord> runs) {
        List<Detail> details = new ArrayList<>(runs.size());
        for (RunRecord run : runs) {
            details.add(detailOf(run, store.entries(run.sessionId(), 0L), null));
        }
        return details;
    }

    /**
     * 按作用域、裁决与决定时间列出已裁决的对账记录。裁决为空表示不限结论。
     *
     * @param scopeRef 作用域引用
     * @param decision 裁决，可空
     * @param from     决定时间下界，可空
     * @param to       决定时间上界，可空
     * @param limit    最多取几条
     * @return 对账记录
     */
    public List<ReconciliationRecord> query(String scopeRef, ReconciliationDecision decision, Instant from, Instant to,
            int limit) {
        return store.queryReconciliations(requireScope(scopeRef), decision, from, to, limit);
    }

    /**
     * 管理类查询的作用域校验：缺失或空白一律拒绝，不提供全库列表。
     *
     * @param scopeRef 作用域引用
     * @return 原样的作用域引用
     * @throws IllegalArgumentException 作用域缺失或为空白
     */
    private static String requireScope(String scopeRef) {
        if (scopeRef == null || scopeRef.isBlank()) {
            throw new IllegalArgumentException(SCOPE_REQUIRED);
        }
        return scopeRef;
    }

    /**
     * 读一个运行的待对账详情。已经结束但不是待对账的运行返回空。
     *
     * @param runId 运行标识
     * @return 详情，不是待对账运行时为空
     */
    public Optional<Detail> detail(RunId runId) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        RunRecord run = store.run(runId).orElse(null);
        if (run == null) {
            return Optional.empty();
        }
        List<ReconciliationRecord> decisions = store.reconciliations(runId);
        if (decisions.isEmpty() && !reconcilable(run)) {
            return Optional.empty();
        }
        ReconciliationRecord decision = decisions.isEmpty() ? null : decisions.get(0);
        return Optional.of(detailOf(run, store.entries(run.sessionId(), 0L), decision));
    }

    /**
     * 提交一次人工裁决。成功与失败注入后继运行，重试由后继运行沿用原幂等键重新执行。
     *
     * 先持久化裁决，再创建后继运行；重复同一结论幂等并补建缺失的后继运行，不同结论按冲突拒绝。
     *
     * @param runId     原运行标识
     * @param callId    调用标识
     * @param decidedBy 裁决人标识
     * @param decision  人工裁决
     * @param reason    裁决理由或人工结论，可空
     * @return 裁决结果与后继运行
     */
    public DecisionResult decide(RunId runId, String callId, String decidedBy, ReconciliationDecision decision,
            String reason) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(callId, "调用标识不能为空");
        Objects.requireNonNull(decidedBy, "裁决人标识不能为空");
        Objects.requireNonNull(decision, "对账裁决不能为空");
        RunRecord run = store.run(runId).orElse(null);
        if (run == null) {
            return DecisionResult.notFound();
        }
        ReconciliationRecord existing = store.reconciliation(runId, callId).orElse(null);
        if (existing != null) {
            ApprovalRequest request = new ApprovalRequest(run.runId(), existing.callId(), existing.toolName(),
                    existing.parameters(), riskOf(run.runId(), existing.callId()), null, run.scopeRef(),
                    run.createdAt(), null);
            if (!policy.canDecide(request, decidedBy)) {
                return DecisionResult.unauthorized();
            }
            return classify(run, existing, decision);
        }
        if (!reconcilable(run)) {
            return DecisionResult.notReconcilable();
        }
        List<Entry> entries = store.entries(run.sessionId(), 0L);
        UnknownCall call = unknownCalls(run, entries, store).stream()
                .filter(candidate -> candidate.callId().equals(callId))
                .findFirst().orElse(null);
        if (call == null) {
            return DecisionResult.notReconcilable();
        }
        if (!policy.canDecide(approvalRequest(run, call), decidedBy)) {
            return DecisionResult.unauthorized();
        }
        ReconciliationRecord record = new ReconciliationRecord(runId, call.callId(), call.toolName(),
                call.parameters(), call.idempotencyKey(), decision, decidedBy, reason, run.scopeRef(), clock.now());
        if (!store.recordReconciliationDecision(record)) {
            ReconciliationRecord latest = store.reconciliation(runId, callId).orElse(null);
            if (latest == null) {
                return DecisionResult.conflict(null);
            }
            ApprovalRequest request = new ApprovalRequest(run.runId(), latest.callId(), latest.toolName(),
                    latest.parameters(), riskOf(run.runId(), latest.callId()), null, run.scopeRef(),
                    run.createdAt(), null);
            if (!policy.canDecide(request, decidedBy)) {
                return DecisionResult.unauthorized();
            }
            return classify(run, latest, decision);
        }
        RunRecord successor = ensureSuccessor(run, entries, callId);
        scheduler.accept(successor.runId());
        return DecisionResult.decided(record, successor.runId());
    }

    /**
     * 已裁决记录对应的条目内容，供后继运行的持有者在启动提交里补写。
     *
     * @param record 对账记录
     * @return 对账裁决条目内容
     */
    public static EntryPayload.ReconciliationDecided decidedPayload(ReconciliationRecord record) {
        Objects.requireNonNull(record, "对账记录不能为空");
        return new EntryPayload.ReconciliationDecided(record.callId(), record.decision(), record.decidedBy(),
                record.reason(), record.decidedAt(), record.runId());
    }

    /**
     * 按已有记录与本次裁决给出幂等或冲突，并为同一结论补建缺失的后继运行。
     *
     * @param run      原运行
     * @param existing 已有对账记录
     * @param decision 本次裁决
     * @return 裁决结果
     */
    private DecisionResult classify(RunRecord run, ReconciliationRecord existing, ReconciliationDecision decision) {
        if (existing.decision() != decision) {
            return DecisionResult.conflict(existing);
        }
        RunRecord successor = ensureSuccessor(run, store.entries(run.sessionId(), 0L), existing.callId());
        scheduler.accept(successor.runId());
        return DecisionResult.duplicate(existing, successor.runId());
    }

    /**
     * 确保原运行有一个后继运行：已经存在就复用，否则在同一会话里受理一个记录恢复游标的新运行。
     *
     * @param run     原运行
     * @param entries 会话条目
     * @param callId  调用标识
     * @return 后继运行
     */
    private RunRecord ensureSuccessor(RunRecord run, List<Entry> entries, String callId) {
        Optional<RunRecord> existing = store.successorOf(run.runId());
        if (existing.isPresent()) {
            return existing.get();
        }
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(run.callerRef(),
                successorRequestId(run.runId(), callId), run.configHash(), run.input(), clock.now(), run.scopeRef(),
                run.runId(), lastSeqOf(entries, run.runId()));
        AdmissionResult admitted = store.admitRun(run.sessionId(), draft, NO_QUEUE_LIMIT);
        return admitted.run();
    }

    /**
     * 后继运行的请求标识：同一原运行与调用标识每次都得到同一个键，重复受理返回同一个运行。
     *
     * @param runId  原运行标识
     * @param callId 调用标识
     * @return 请求标识
     */
    private static String successorRequestId(RunId runId, String callId) {
        return SUCCESSOR_REQUEST_PREFIX + runId.value() + REQUEST_SEPARATOR + callId;
    }

    /**
     * 原运行最后一条条目的顺序号，后继运行从它之后继续。
     *
     * @param entries 会话条目
     * @param runId   原运行标识
     * @return 顺序号，没有条目时为 0
     */
    private static long lastSeqOf(List<Entry> entries, RunId runId) {
        long last = 0L;
        for (Entry entry : entries) {
            if (entry.runId().equals(runId) && entry.seq() > last) {
                last = entry.seq();
            }
        }
        return last;
    }

    /**
     * 运行是否以待对账结束：失败终态且结束原因是 RECONCILIATION_REQUIRED。
     *
     * @param run 运行记录
     * @return 待对账时为 true
     */
    private static boolean reconcilable(RunRecord run) {
        return run.status() == RunStatus.FAILED && run.finishCause() == FinishCause.RECONCILIATION_REQUIRED;
    }

    /**
     * 组一个运行的详情：未知写调用与原运行结束信息。
     *
     * @param run      运行记录
     * @param entries  会话条目
     * @param decision 已有裁决，可空
     * @return 详情
     */
    private Detail detailOf(RunRecord run, List<Entry> entries, ReconciliationRecord decision) {
        return new Detail(run, unknownCalls(run, entries, store), decision);
    }

    /**
     * 找一次运行里结果未知的写调用：台账已经派发、不是只读、也没有声明可重放。
     *
     * @param run     运行记录
     * @param entries 会话条目
     * @param store   执行存储
     * @return 未知写调用，按台账落库顺序
     */
    private static List<UnknownCall> unknownCalls(RunRecord run, List<Entry> entries, ExecutionStore store) {
        List<UnknownCall> calls = new ArrayList<>(1);
        for (ToolLedgerRecord ledger : store.toolCalls(run.runId())) {
            if (ledger.status() != ToolLedgerStatus.DISPATCHING
                    || ledger.riskLevel() == RiskLevel.READ_ONLY || ledger.replaySafe()) {
                continue;
            }
            EntryPayload.ToolCallRequest request = callEntry(entries, run.runId(), ledger.callId());
            String parameters = request == null ? "" : request.arguments();
            String toolName = request == null ? ledger.toolName() : request.toolName();
            long entrySeq = request == null ? 0L : entrySeqOf(entries, run.runId(), ledger.callId());
            int turnNo = request == null ? 0 : turnNoOf(entries, run.runId(), ledger.callId());
            calls.add(new UnknownCall(ledger.callId(), toolName, parameters, summarize(parameters),
                    ledger.idempotencyKey().value(), ledger.riskLevel(), entrySeq, turnNo));
        }
        return calls;
    }

    /**
     * 找一次调用的工具调用条目。
     *
     * @param entries 会话条目
     * @param runId   运行标识
     * @param callId  调用标识
     * @return 调用条目内容，没有时为空
     */
    private static EntryPayload.ToolCallRequest callEntry(List<Entry> entries, RunId runId, String callId) {
        for (Entry entry : entries) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.ToolCallRequest call
                    && call.callId().equals(callId)) {
                return call;
            }
        }
        return null;
    }

    /**
     * 调用条目在会话里的顺序号。
     *
     * @param entries 会话条目
     * @param runId   运行标识
     * @param callId  调用标识
     * @return 顺序号，没有条目时为 0
     */
    private static long entrySeqOf(List<Entry> entries, RunId runId, String callId) {
        for (Entry entry : entries) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.ToolCallRequest call
                    && call.callId().equals(callId)) {
                return entry.seq();
            }
        }
        return 0L;
    }

    /**
     * 调用条目所属的回合序号。
     *
     * @param entries 会话条目
     * @param runId   运行标识
     * @param callId  调用标识
     * @return 回合序号，没有条目时为 0
     */
    private static int turnNoOf(List<Entry> entries, RunId runId, String callId) {
        for (Entry entry : entries) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.ToolCallRequest call
                    && call.callId().equals(callId)) {
                return entry.turnNo();
            }
        }
        return 0;
    }

    /**
     * 参数摘要：超过上限时保留头部并加省略号。
     *
     * @param parameters 参数 JSON 文本
     * @return 摘要
     */
    static String summarize(String parameters) {
        if (parameters.length() <= PARAMETER_SUMMARY_CHARS) {
            return parameters;
        }
        return parameters.substring(0, PARAMETER_SUMMARY_CHARS) + SUMMARY_ELLIPSIS;
    }

    /**
     * 由未知写调用与原运行组一个审批请求，供授权策略判断谁能裁决。
     *
     * @param run  原运行
     * @param call 未知写调用
     * @return 审批请求
     */
    private static ApprovalRequest approvalRequest(RunRecord run, UnknownCall call) {
        return new ApprovalRequest(run.runId(), call.callId(), call.toolName(), call.parameters(), call.riskLevel(),
                null, run.scopeRef(), run.createdAt(), null);
    }

    /**
     * 原运行里一次调用的风险等级，台账缺失时按写处理。
     *
     * @param runId  原运行标识
     * @param callId 调用标识
     * @return 风险等级
     */
    private RiskLevel riskOf(RunId runId, String callId) {
        for (ToolLedgerRecord ledger : store.toolCalls(runId)) {
            if (ledger.callId().equals(callId)) {
                return ledger.riskLevel();
            }
        }
        return RiskLevel.WRITE;
    }

    /**
     * 一次未知写调用：工具、参数、幂等键与条目位置。
     *
     * @param callId       调用标识
     * @param toolName     工具名
     * @param parameters   调用参数，JSON 文本
     * @param parametersSummary 参数摘要
     * @param idempotencyKey 原工具调用的幂等键文本
     * @param riskLevel    风险等级
     * @param entrySeq     调用条目的顺序号
     * @param turnNo       调用所属回合
     * @author liushuo
     * @date 2026/12/08
     */
    public record UnknownCall(String callId, String toolName, String parameters, String parametersSummary,
            String idempotencyKey, RiskLevel riskLevel, long entrySeq, int turnNo) {
    }

    /**
     * 待对账详情：原运行、未知写调用与已有裁决。
     *
     * @param run          原运行
     * @param unknownCalls 未知写调用
     * @param decision     已有裁决，没有时为空
     * @author liushuo
     * @date 2026/12/08
     */
    public record Detail(RunRecord run, List<UnknownCall> unknownCalls, ReconciliationRecord decision) {

        /**
         * 校验组成部分存在，冻结未知写调用列表。
         */
        public Detail {
            Objects.requireNonNull(run, "运行记录不能为空");
            Objects.requireNonNull(unknownCalls, "未知写调用不能为空");
            unknownCalls = List.copyOf(unknownCalls);
        }
    }

    /**
     * 一次裁决的结果：结论类别、对账记录与后继运行。
     *
     * @param outcome       结果类别
     * @param record        对账记录，未找到或不可对账时为空
     * @param successorRunId 后继运行标识，未创建时为空
     * @author liushuo
     * @date 2026/12/08
     */
    public record DecisionResult(Outcome outcome, ReconciliationRecord record, RunId successorRunId) {

        /**
         * 校验结果类别存在。
         */
        public DecisionResult {
            Objects.requireNonNull(outcome, "结果类别不能为空");
        }

        /**
         * 这次调用是否首次写入裁决。
         *
         * @return 本次生效时为 true
         */
        public boolean applied() {
            return outcome == Outcome.DECIDED;
        }

        /**
         * 本次写入裁决并创建后继运行。
         *
         * @param record        对账记录
         * @param successorRunId 后继运行标识
         * @return 裁决结果
         */
        static DecisionResult decided(ReconciliationRecord record, RunId successorRunId) {
            return new DecisionResult(Outcome.DECIDED, record, successorRunId);
        }

        /**
         * 已有同一结论，重复裁决幂等。
         *
         * @param record        对账记录
         * @param successorRunId 后继运行标识
         * @return 裁决结果
         */
        static DecisionResult duplicate(ReconciliationRecord record, RunId successorRunId) {
            return new DecisionResult(Outcome.DUPLICATE, record, successorRunId);
        }

        /**
         * 已有不同结论，冲突裁决被拒绝。
         *
         * @param record 对账记录
         * @return 裁决结果
         */
        static DecisionResult conflict(ReconciliationRecord record) {
            return new DecisionResult(Outcome.CONFLICT, record, null);
        }

        /**
         * 裁决人不在授权名单里。
         *
         * @return 裁决结果
         */
        static DecisionResult unauthorized() {
            return new DecisionResult(Outcome.UNAUTHORIZED, null, null);
        }

        /**
         * 运行不存在。
         *
         * @return 裁决结果
         */
        static DecisionResult notFound() {
            return new DecisionResult(Outcome.NOT_FOUND, null, null);
        }

        /**
         * 运行不是以待对账结束，或调用不是结果未知的写调用。
         *
         * @return 裁决结果
         */
        static DecisionResult notReconcilable() {
            return new DecisionResult(Outcome.NOT_RECONCILABLE, null, null);
        }

        /**
         * 裁决结果类别。
         */
        public enum Outcome {

            /** 本次写入裁决并创建后继运行。 */
            DECIDED,

            /** 已有同一结论，重复裁决幂等。 */
            DUPLICATE,

            /** 已有不同结论，冲突裁决被拒绝。 */
            CONFLICT,

            /** 裁决人不在授权名单里。 */
            UNAUTHORIZED,

            /** 运行不存在。 */
            NOT_FOUND,

            /** 运行不是以待对账结束，或调用不是结果未知的写调用。 */
            NOT_RECONCILABLE
        }
    }
}
