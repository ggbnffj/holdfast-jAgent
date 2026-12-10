package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.approval.ApprovalDecision;
import io.github.ggbnffj.holdfast.approval.ApprovalNotifier;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalRequest;
import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.internal.state.SessionState;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * 审批域服务：创建待确认、查询、批准、拒绝与过期，并调用审批策略与通知扩展点。
 *
 * 职责说明：
 * 创建待确认发生在持有者提交里，审批行与 approval.requested 条目同一次提交落库。裁决发生在运行挂起、
 * 没有持有者的时候，所以只更新审批行，不写条目；随后向该调用的等待投递唤醒信号，由巡检推进运行。
 * 唤醒后的持有者以 approval.decided 条目把决定落成事实。批准不等于执行，执行前仍要过闸并做放行提交。
 * 通知失败被隔离，不影响审批状态。
 *
 * 约束说明：
 * 重复决定同一结论是幂等的，不同结论按冲突拒绝；不在授权名单里的审批人一律拒绝。管理类查询必须带作用域，
 * 分页只做条数上限，游标分页留给 HTTP 层。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public final class ApprovalService {

    /** 默认审批超时：五分钟。 */
    private static final Duration DEFAULT_TIMEOUT = Duration.ofMinutes(5);

    /** 超时裁决使用的审批人标识。 */
    private static final String TIMEOUT_APPROVER = "timeout";

    /** 超时裁决的理由。 */
    private static final String TIMEOUT_REASON = "审批超时";

    /** 待确认状态的代码。 */
    private static final String PENDING_CODE = ApprovalStatus.PENDING.code();

    /** 审批等待信号键的前缀：一个调用一个键。 */
    private static final String SIGNAL_PREFIX = "approval:";

    /** 日志记录器。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(ApprovalService.class);

    /** 执行存储。 */
    private final ExecutionStore store;

    /** 审批策略。 */
    private final ApprovalPolicy policy;

    /** 审批通知。 */
    private final ApprovalNotifier notifier;

    /** 时钟，用来补全创建时间、截止时间与决定时间。 */
    private final Clock clock;

    /**
     * 用存储、策略、通知与时钟构造。
     *
     * @param store    执行存储
     * @param policy   审批策略
     * @param notifier 审批通知
     * @param clock    时钟
     */
    public ApprovalService(ExecutionStore store, ApprovalPolicy policy, ApprovalNotifier notifier, Clock clock) {
        this.store = Objects.requireNonNull(store, "执行存储不能为空");
        this.policy = Objects.requireNonNull(policy, "审批策略不能为空");
        this.notifier = Objects.requireNonNull(notifier, "审批通知不能为空");
        this.clock = Objects.requireNonNull(clock, "时钟不能为空");
    }

    /**
     * 用默认策略与给定通知构造。
     *
     * @param store    执行存储
     * @param notifier 审批通知
     * @param clock    时钟
     */
    public ApprovalService(ExecutionStore store, ApprovalNotifier notifier, Clock clock) {
        this(store, new DefaultApprovalPolicy(store), notifier, clock);
    }

    /**
     * 用默认策略与默认日志通知构造。
     *
     * @param store 执行存储
     * @param clock 时钟
     */
    public ApprovalService(ExecutionStore store, Clock clock) {
        this(store, new DefaultApprovalPolicy(store), new LoggingApprovalNotifier(), clock);
    }

    /**
     * 这次调用是否需要人工确认。
     *
     * @param request 审批请求
     * @return 需要确认时为 true
     */
    public boolean requiresApproval(ApprovalRequest request) {
        return policy.requiresApproval(request);
    }

    /**
     * 这个审批人是否可以裁决。
     *
     * @param request     审批请求
     * @param approverRef 审批人标识
     * @return 允许裁决时为 true
     */
    public boolean canDecide(ApprovalRequest request, String approverRef) {
        return policy.canDecide(request, approverRef);
    }

    /**
     * 截止时间先到时的收口方式。
     *
     * @param request 审批请求
     * @return 超时收口方式
     */
    public ApprovalPolicy.TimeoutAction onTimeout(ApprovalRequest request) {
        return policy.onTimeout(request);
    }

    /**
     * 补全审批请求的创建时间与截止时间。
     *
     * @param runId      所属运行
     * @param callId     工具调用标识
     * @param toolName   工具名
     * @param parameters 调用参数，JSON 文本
     * @param riskLevel  风险等级
     * @param suggestion 审批建议，可空
     * @param scopeRef   作用域引用，可空
     * @param timeout    审批超时，空表示使用默认的五分钟
     * @return 审批请求
     */
    public ApprovalRequest describe(RunId runId, String callId, String toolName, String parameters,
            RiskLevel riskLevel, String suggestion, String scopeRef, Duration timeout) {
        Instant now = clock.now();
        Instant deadline = now.plus(timeout == null ? DEFAULT_TIMEOUT : timeout);
        return new ApprovalRequest(runId, callId, toolName, parameters, riskLevel, suggestion, scopeRef, now, deadline);
    }

    /**
     * 在持有者提交里创建待确认审批：审批行与 approval.requested 条目同一次提交，调用方把挂起运行的写入一起传入。
     *
     * 策略判定不需要确认时返回空，且不写入任何内容。过闸失败时抛出异常，审批行与条目一起作废。
     *
     * @param holder          当前持有者
     * @param state           持有者的会话状态
     * @param request         审批请求
     * @param turnNo          所属回合序号，不属于任何回合时传 0
     * @param additionalWrites 与审批同一次提交的其它写入，例如挂起运行与释放执行权
     * @return 创建的审批记录，不需要确认时为空
     */
    public Optional<ApprovalRecord> request(Holder holder, SessionState state, ApprovalRequest request, int turnNo,
            List<ExecutionStore.Write> additionalWrites) {
        Objects.requireNonNull(holder, "持有者不能为空");
        Objects.requireNonNull(state, "会话状态不能为空");
        Objects.requireNonNull(request, "审批请求不能为空");
        Objects.requireNonNull(additionalWrites, "附加写入不能为空");
        if (!policy.requiresApproval(request)) {
            return Optional.empty();
        }
        return requestRequired(holder, state, request, turnNo, additionalWrites);
    }

    /**
     * 在策略已经判定需要确认之后创建待确认审批：审批行与 approval.requested 条目同一次提交。
     *
     * 调用方负责先询问审批策略，本方法不再询问。准入失败时抛出异常，审批行与条目一起作废。
     *
     * @param holder          当前持有者
     * @param state           持有者的会话状态
     * @param request         审批请求
     * @param turnNo          所属回合序号，不属于任何回合时传 0
     * @param additionalWrites 与审批同一次提交的其它写入，例如挂起运行与释放执行权
     * @return 创建的审批记录
     */
    public Optional<ApprovalRecord> requestRequired(Holder holder, SessionState state, ApprovalRequest request,
            int turnNo, List<ExecutionStore.Write> additionalWrites) {
        Objects.requireNonNull(holder, "持有者不能为空");
        Objects.requireNonNull(state, "会话状态不能为空");
        Objects.requireNonNull(request, "审批请求不能为空");
        Objects.requireNonNull(additionalWrites, "附加写入不能为空");
        ApprovalRecord record = pendingRecord(request);
        Entry entry = state.propose(request.runId(), turnNo, requestedPayload(request));
        List<ExecutionStore.Write> writes = new ArrayList<>(additionalWrites.size() + 2);
        writes.add(new ExecutionStore.AppendApproval(record));
        writes.add(new ExecutionStore.AppendEntry(entry));
        writes.addAll(additionalWrites);
        if (!holder.commit(writes)) {
            throw new IllegalStateException("审批创建没有通过过闸，运行可能已经失去执行权");
        }
        state.confirm();
        notifyRequested(request);
        return Optional.of(record);
    }

    /**
     * 一次审批对应的等待信号键。挂起时用它开启等待，裁决后用它把等待唤醒。
     *
     * @param callId 工具调用标识
     * @return 信号键
     */
    public static String signalKey(String callId) {
        Objects.requireNonNull(callId, "调用标识不能为空");
        return SIGNAL_PREFIX + callId;
    }

    /**
     * 按运行与调用读一条审批。
     *
     * @param runId  运行标识
     * @param callId 调用标识
     * @return 审批记录，不存在时为空
     */
    public Optional<ApprovalRecord> find(RunId runId, String callId) {
        return store.approvals(runId).stream()
                .filter(approval -> approval.callId().equals(callId))
                .findFirst();
    }

    /**
     * 按作用域列出待确认的审批。
     *
     * @param scopeRef 作用域引用
     * @param limit    最多取几条
     * @return 待确认的审批记录
     */
    public List<ApprovalRecord> pending(String scopeRef, int limit) {
        return store.pendingApprovals(scopeRef, limit);
    }

    /**
     * 按作用域、状态与创建时间列出审批。状态为空表示不限状态，起止时间为空表示不限时间。
     *
     * @param scopeRef 作用域引用
     * @param status   审批状态，可空
     * @param from     创建时间下界，可空
     * @param to       创建时间上界，可空
     * @param limit    最多取几条
     * @return 审批记录
     */
    public List<ApprovalRecord> query(String scopeRef, ApprovalStatus status, Instant from, Instant to, int limit) {
        return store.queryApprovals(scopeRef, status, from, to, limit);
    }

    /**
     * 按作用域、状态与创建时间列出审批，并从游标之后继续。
     *
     * 游标为上一页最后一条的创建时间、运行标识与调用标识，三者一起保证同一创建时间下不漏不重。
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
    public List<ApprovalRecord> query(String scopeRef, ApprovalStatus status, Instant from, Instant to,
            Instant afterCreatedAt, RunId afterRunId, String afterCallId, int limit) {
        return store.queryApprovals(scopeRef, status, from, to, afterCreatedAt, afterRunId, afterCallId, limit);
    }

    /**
     * 批准或拒绝一次审批。只允许从待确认流转一次；重复同一结论幂等，不同结论按冲突拒绝，未授权审批人拒绝。
     *
     * 裁决先更新审批行，再向这个调用的等待投递唤醒信号；不写条目，也不放行台账；批准不等于执行。
     *
     * @param runId       运行标识
     * @param callId      调用标识
     * @param approverRef 审批人标识
     * @param decision    结论，只能是已批准或已拒绝
     * @param reason      决定理由，可空
     * @return 裁决结果
     */
    public ApprovalDecisionResult decide(RunId runId, String callId, String approverRef, ApprovalStatus decision,
            String reason) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(callId, "调用标识不能为空");
        Objects.requireNonNull(approverRef, "审批人标识不能为空");
        Objects.requireNonNull(decision, "审批结论不能为空");
        if (decision == ApprovalStatus.PENDING || decision == ApprovalStatus.EXPIRED) {
            throw new IllegalArgumentException("人工裁决只能是已批准或已拒绝，实际是 " + decision);
        }
        ApprovalRecord current = find(runId, callId).orElse(null);
        if (current == null) {
            return ApprovalDecisionResult.notFound();
        }
        ApprovalRequest request = requestOf(current);
        if (!policy.canDecide(request, approverRef)) {
            return ApprovalDecisionResult.unauthorized(current);
        }
        if (!PENDING_CODE.equals(current.status())) {
            ApprovalDecisionResult existing = classify(current, decision);
            wakeIfDuplicated(runId, callId, existing);
            return existing;
        }
        String normalized = reason == null ? "" : reason;
        Instant now = clock.now();
        if (!store.recordApprovalDecision(runId, callId, decision, approverRef, normalized, now)) {
            ApprovalDecisionResult latest = classifyLatest(runId, callId, decision);
            wakeIfDuplicated(runId, callId, latest);
            return latest;
        }
        deliverWake(runId, callId, now);
        ApprovalDecision decided = new ApprovalDecision(approverRef, decision, normalized, now);
        notifyDecided(request, decided);
        return ApprovalDecisionResult.decided(decidedRecord(current, decided), decided);
    }

    /**
     * 过期一次审批：只有截止时间已到才生效，结论记为已过期，审批人记为超时。
     *
     * 已经批准或拒绝的审批不会再过期；重复过期幂等，不同结论按冲突拒绝。
     *
     * @param runId  运行标识
     * @param callId 调用标识
     * @return 裁决结果
     */
    public ApprovalDecisionResult expire(RunId runId, String callId) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(callId, "调用标识不能为空");
        ApprovalRecord current = find(runId, callId).orElse(null);
        if (current == null) {
            return ApprovalDecisionResult.notFound();
        }
        if (!PENDING_CODE.equals(current.status())) {
            return classify(current, ApprovalStatus.EXPIRED);
        }
        Instant now = clock.now();
        boolean due = current.deadline() != null && !current.deadline().isAfter(now);
        if (!due) {
            return ApprovalDecisionResult.notDue(current);
        }
        if (!store.recordApprovalDecision(runId, callId, ApprovalStatus.EXPIRED, TIMEOUT_APPROVER, TIMEOUT_REASON,
                now)) {
            return classifyLatest(runId, callId, ApprovalStatus.EXPIRED);
        }
        ApprovalDecision decided = new ApprovalDecision(TIMEOUT_APPROVER, ApprovalStatus.EXPIRED, TIMEOUT_REASON, now);
        notifyDecided(requestOf(current), decided);
        return ApprovalDecisionResult.decided(decidedRecord(current, decided), decided);
    }

    /**
     * 把审批请求转换成待确认的存储行。调用方负责在持有者提交里落库。
     *
     * @param request 审批请求
     * @return 待确认的审批记录
     */
    public static ApprovalRecord pendingRecord(ApprovalRequest request) {
        Objects.requireNonNull(request, "审批请求不能为空");
        return new ApprovalRecord(request.runId(), request.callId(), request.toolName(), request.parameters(),
                request.suggestion(), request.riskLevel(), PENDING_CODE, null, null, null, request.deadline(),
                request.scopeRef(), request.createdAt());
    }

    /**
     * 审批请求条目内容：由审批请求转换。
     *
     * @param request 审批请求
     * @return 审批请求条目内容
     */
    public static EntryPayload.ApprovalRequested requestedPayload(ApprovalRequest request) {
        Objects.requireNonNull(request, "审批请求不能为空");
        return new EntryPayload.ApprovalRequested(request.callId(), request.toolName(), request.parameters(),
                request.riskLevel(), request.suggestion(), request.scopeRef(), request.deadline());
    }

    /**
     * 审批决定条目内容：由已裁决的审批记录转换，供唤醒后的持有者以条目补写决定。
     *
     * @param approval 已裁决的审批记录
     * @return 审批决定条目内容
     */
    public static EntryPayload.ApprovalDecided decidedPayload(ApprovalRecord approval) {
        Objects.requireNonNull(approval, "审批记录不能为空");
        ApprovalStatus status = ApprovalStatus.fromCode(approval.status());
        if (!status.decided()) {
            throw new IllegalArgumentException("审批还没有决定：" + approval.callId());
        }
        return new EntryPayload.ApprovalDecided(approval.callId(), status, approval.approverRef(),
                approval.decisionReason(), approval.decidedAt());
    }

    /**
     * 审批记录对应的审批请求。唤醒后的持有者用它重新询问策略，不必自己拼装。
     *
     * @param approval 审批记录
     * @return 审批请求
     */
    public static ApprovalRequest requestOf(ApprovalRecord approval) {
        Objects.requireNonNull(approval, "审批记录不能为空");
        return new ApprovalRequest(approval.runId(), approval.callId(), approval.toolName(), approval.parameters(),
                approval.riskLevel(), approval.suggestion(), approval.scopeRef(), approval.createdAt(),
                approval.deadline());
    }

    /**
     * 已决定的审批记录加上新决定后的完整记录。
     *
     * @param current  原来的待确认记录
     * @param decision 审批决定
     * @return 决定后的记录
     */
    private static ApprovalRecord decidedRecord(ApprovalRecord current, ApprovalDecision decision) {
        return new ApprovalRecord(current.runId(), current.callId(), current.toolName(), current.parameters(),
                current.suggestion(), current.riskLevel(), decision.decision().code(), decision.approverRef(),
                decision.decidedAt(), decision.reason(), current.deadline(), current.scopeRef(), current.createdAt());
    }

    /**
     * 按已有记录与本次请求的结论给出幂等或冲突。
     *
     * @param current  已有记录
     * @param decision 本次请求的结论
     * @return 裁决结果
     */
    private static ApprovalDecisionResult classify(ApprovalRecord current, ApprovalStatus decision) {
        ApprovalStatus existing = ApprovalStatus.fromCode(current.status());
        if (existing == decision) {
            return ApprovalDecisionResult.duplicate(current);
        }
        return ApprovalDecisionResult.conflict(current);
    }

    /**
     * 过闸之外的并发裁决已经落库时，重新读取并按已有结论给出幂等或冲突。
     *
     * @param runId    运行标识
     * @param callId   调用标识
     * @param decision 本次请求的结论
     * @return 裁决结果
     */
    private ApprovalDecisionResult classifyLatest(RunId runId, String callId, ApprovalStatus decision) {
        ApprovalRecord latest = find(runId, callId).orElse(null);
        if (latest == null) {
            return ApprovalDecisionResult.notFound();
        }
        return classify(latest, decision);
    }

    /**
     * 重复决定同一结论时再投递一次唤醒信号：首次投递失败可由重试补齐，信号本身只服务一次等待。
     *
     * @param runId  运行标识
     * @param callId 调用标识
     * @param result 已有结论给出的结果
     */
    private void wakeIfDuplicated(RunId runId, String callId, ApprovalDecisionResult result) {
        if (result.outcome() == ApprovalDecisionResult.Outcome.DUPLICATE) {
            deliverWake(runId, callId, clock.now());
        }
    }

    /**
     * 把审批决定投递给等待中的运行。运行已结束或等待已关闭时投递结论为已关闭，不会唤醒。
     *
     * @param runId  运行标识
     * @param callId 调用标识
     * @param at     投递时间
     */
    private void deliverWake(RunId runId, String callId, Instant at) {
        store.deliverSignal(runId, signalKey(callId), at);
    }

    /**
     * 通知待确认审批，异常只记日志。
     *
     * @param request 审批请求
     */
    private void notifyRequested(ApprovalRequest request) {
        try {
            notifier.requested(request);
        } catch (RuntimeException exception) {
            LOGGER.warn("审批请求通知失败，审批状态不受影响", exception);
        }
    }

    /**
     * 通知审批决定，异常只记日志。
     *
     * @param request  审批请求
     * @param decision 审批决定
     */
    private void notifyDecided(ApprovalRequest request, ApprovalDecision decision) {
        try {
            notifier.decided(request, decision);
        } catch (RuntimeException exception) {
            LOGGER.warn("审批决定通知失败，审批状态不受影响", exception);
        }
    }

    /**
     * 审批裁决结果：结论、裁决后的记录与决定内容。
     *
     * @param outcome   结果类别
     * @param approval  审批记录，未找到时为空
     * @param decision  本次新产生的决定，没有新决定时为空
     * @author liushuo
     * @date 2026/12/08
     */
    public record ApprovalDecisionResult(Outcome outcome, ApprovalRecord approval, ApprovalDecision decision) {

        /**
         * 校验结果类别存在。
         */
        public ApprovalDecisionResult {
            Objects.requireNonNull(outcome, "裁决结果类别不能为空");
        }

        /**
         * 这次调用是否真的把审批推进到了终态。
         *
         * @return 本次生效时为 true
         */
        public boolean applied() {
            return outcome == Outcome.DECIDED;
        }

        /**
         * 本次生效。
         *
         * @param approval 决定后的记录
         * @param decision 决定内容
         * @return 裁决结果
         */
        static ApprovalDecisionResult decided(ApprovalRecord approval, ApprovalDecision decision) {
            return new ApprovalDecisionResult(Outcome.DECIDED, approval, decision);
        }

        /**
         * 重复决定同一结论。
         *
         * @param approval 已有的已决定记录
         * @return 裁决结果
         */
        static ApprovalDecisionResult duplicate(ApprovalRecord approval) {
            return new ApprovalDecisionResult(Outcome.DUPLICATE, approval, null);
        }

        /**
         * 与已有结论冲突。
         *
         * @param approval 已有的已决定记录
         * @return 裁决结果
         */
        static ApprovalDecisionResult conflict(ApprovalRecord approval) {
            return new ApprovalDecisionResult(Outcome.CONFLICT, approval, null);
        }

        /**
         * 审批人未获授权。
         *
         * @param approval 审批记录
         * @return 裁决结果
         */
        static ApprovalDecisionResult unauthorized(ApprovalRecord approval) {
            return new ApprovalDecisionResult(Outcome.UNAUTHORIZED, approval, null);
        }

        /**
         * 审批不存在。
         *
         * @return 裁决结果
         */
        static ApprovalDecisionResult notFound() {
            return new ApprovalDecisionResult(Outcome.NOT_FOUND, null, null);
        }

        /**
         * 截止时间还没有到。
         *
         * @param approval 审批记录
         * @return 裁决结果
         */
        static ApprovalDecisionResult notDue(ApprovalRecord approval) {
            return new ApprovalDecisionResult(Outcome.NOT_DUE, approval, null);
        }

        /**
         * 裁决结果类别。
         */
        public enum Outcome {

            /** 本次调用把审批推进到了终态。 */
            DECIDED,

            /** 已有同一结论，重复决定幂等。 */
            DUPLICATE,

            /** 已有不同结论，冲突决定被拒绝。 */
            CONFLICT,

            /** 审批人不在授权名单里。 */
            UNAUTHORIZED,

            /** 审批不存在。 */
            NOT_FOUND,

            /** 截止时间还没有到，不能过期。 */
            NOT_DUE
        }
    }
}
