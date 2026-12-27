package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.internal.governance.ApprovalService;
import io.github.ggbnffj.holdfast.internal.governance.ReconciliationService;
import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ReconciliationRecord;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.RunWaitRecord;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.SignalDelivery;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.CandidateComparison;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.replay.ReplayReportStore;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 管理类操作门面的实现：把审批与对账域服务、运行收件箱与执行存储组合成公开操作。
 *
 * 职责说明：
 * 内置 REST 端点只调用本类，不接触 internal 的治理服务。投递输入先写收件箱再投递信号；审批按作用域等条件查询，
 * 决定交给审批域服务并按策略校验审批人；对账把待对账详情翻译成公开投影，裁决交给对账域服务。
 *
 * 约束说明：
 * 管理类查询必须带作用域，不提供全库列表。审批记录的智能体键需要按运行与会话回查，过滤在内存里完成，
 * 单次候选有上限；分页游标与完整排序键绑定，同一创建时间下不漏不重。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public final class OperationsFacade implements OperationsClient {

    /** 管理类查询缺少作用域时报告的原因。 */
    private static final String SCOPE_REQUIRED = "管理类查询必须带作用域引用";

    /** 返回条数不是正数时报告的原因。 */
    private static final String LIMIT_INVALID = "最多取几条必须是正数，实际是 ";

    /** 按智能体过滤时多取几倍的候选，避免过滤后不足一页。 */
    private static final int FILTER_FACTOR = 4;

    /** 按智能体过滤时多取的固定余量。 */
    private static final int FILTER_MARGIN = 16;

    /** 按智能体过滤时单次候选的上限。 */
    private static final int FILTER_FETCH_CEILING = 10_000;

    /** 审批游标的分段数：创建时间、运行标识与调用标识。 */
    private static final int APPROVAL_CURSOR_PARTS = 3;

    /** 对账游标的分段数：受理时间与运行标识。 */
    private static final int RECONCILIATION_CURSOR_PARTS = 2;

    /** 游标分段之间的分隔符。 */
    private static final String CURSOR_SEPARATOR = "\n";

    /** 作用域不匹配时报告的原因。 */
    private static final String SCOPE_MISMATCH = "作用域与原运行不一致";

    /** 两次运行输入不同时报告的原因。 */
    private static final String INPUT_MISMATCH = "两次运行的输入不同，不能对比";

    /** 运行尚未结束时报告的原因。 */
    private static final String NOT_TERMINAL = "运行尚未结束，不能对比：";

    /** 回放报告不存在时报告的原因。 */
    private static final String REPORT_ABSENT = "回放报告不存在或已过期：";

    /** 内核。 */
    private final Kernel kernel;

    /** 执行存储。 */
    private final ExecutionStore store;

    /** 审批域服务。 */
    private final ApprovalService approvals;

    /** 对账域服务。 */
    private final ReconciliationService reconciliations;

    /** 时钟。 */
    private final Clock clock;

    /** 回放报告存储，没有启用时为空，报告退回本实例内存。 */
    private final ReplayReportStore replayReportStore;

    /** 按回放运行标识索引的报告，供下载；只在本实例内有效。 */
    private final Map<String, ReplayReport> replayReports = new ConcurrentHashMap<>();

    /** 一键回放的可选幂等键到首次报告的映射；没有外置存储时作为兼容回退。 */
    private final Map<String, ReplayReport> replayIdempotency = new ConcurrentHashMap<>();

    /**
     * 用内核构造：存储、审批域服务、对账域服务与时钟都从内核取。
     *
     * @param kernel 内核
     */
    public OperationsFacade(Kernel kernel) {
        Objects.requireNonNull(kernel, "内核不能为空");
        this.kernel = kernel;
        this.store = kernel.store();
        this.approvals = kernel.approvals();
        this.reconciliations = kernel.reconciliations();
        this.clock = kernel.clock();
        this.replayReportStore = kernel.replayReportStore();
    }

    /**
     * 向运行投递输入与信号。接口说明见管理类操作门面。
     */
    @Override
    public SignalDelivery deliverInput(RunId runId, String signalKey, String input) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        if (signalKey == null || signalKey.isBlank()) {
            throw new IllegalArgumentException("信号键不能为空白");
        }
        Instant now = clock.now();
        RunWaitRecord wait = store.runWait(runId).orElse(null);
        boolean acceptsInput = wait == null
                || wait.closedAt() == null && wait.signalKeys().contains(signalKey);
        if (acceptsInput && input != null && !input.isBlank()) {
            store.appendRunInput(runId, input, now);
        }
        return store.deliverSignal(runId, signalKey, now);
    }

    /**
     * 按作用域等条件列出一页审批。接口说明见管理类操作门面。
     */
    @Override
    public ApprovalPage approvals(String scopeRef, ApprovalStatus status, String agentKey, Instant from, Instant to,
            String cursor, int limit) {
        String scope = requireScope(scopeRef);
        if (limit < 1) {
            throw new IllegalArgumentException(LIMIT_INVALID + limit);
        }
        Cursor after = decodeCursor(cursor, APPROVAL_CURSOR_PARTS);
        if (agentKey == null || agentKey.isBlank()) {
            List<ApprovalRecord> records = approvals.query(scope, status, from, to, createdAt(after), runId(after),
                    callId(after), limit);
            return new ApprovalPage(records, nextApprovalCursor(records, limit));
        }
        int fetch = fetchLimit(limit);
        List<ApprovalRecord> candidates = approvals.query(scope, status, from, to, createdAt(after), runId(after),
                callId(after), fetch);
        List<ApprovalRecord> matched = new ArrayList<>(Math.min(candidates.size(), limit));
        for (ApprovalRecord candidate : candidates) {
            if (agentKeyOf(candidate).equals(agentKey)) {
                matched.add(candidate);
                if (matched.size() >= limit) {
                    break;
                }
            }
        }
        String next;
        if (matched.size() >= limit) {
            next = approvalCursor(matched.get(matched.size() - 1));
        } else if (candidates.size() >= fetch && !candidates.isEmpty()) {
            next = approvalCursor(candidates.get(candidates.size() - 1));
        } else {
            next = null;
        }
        return new ApprovalPage(matched, next);
    }

    /**
     * 批准或拒绝一次审批。接口说明见管理类操作门面。
     */
    @Override
    public ApprovalDecision decideApproval(RunId runId, String callId, String approverRef, ApprovalStatus decision,
            String reason) {
        ApprovalService.ApprovalDecisionResult result = approvals.decide(runId, callId, approverRef, decision,
                reason);
        return new ApprovalDecision(ApprovalDecision.Outcome.valueOf(result.outcome().name()), result.approval());
    }

    /**
     * 按作用域列出一页待对账运行及其未知写调用。接口说明见管理类操作门面。
     */
    @Override
    public ReconciliationPage reconciliations(String scopeRef, Instant from, Instant to, String cursor, int limit) {
        Cursor after = decodeCursor(cursor, RECONCILIATION_CURSOR_PARTS);
        List<ReconciliationService.Detail> details = reconciliations.pending(scopeRef, from, to, createdAt(after),
                runId(after), limit);
        List<ReconciliationView> views = new ArrayList<>(details.size());
        for (ReconciliationService.Detail detail : details) {
            List<ReconciliationCall> calls = new ArrayList<>(detail.unknownCalls().size());
            for (ReconciliationService.UnknownCall call : detail.unknownCalls()) {
                calls.add(new ReconciliationCall(call.callId(), call.toolName(), call.parameters(),
                        call.parametersSummary(), call.idempotencyKey(), call.riskLevel()));
            }
            views.add(new ReconciliationView(detail.run(), calls));
        }
        String next = views.size() >= limit && !views.isEmpty()
                ? reconciliationCursor(views.get(views.size() - 1).run()) : null;
        return new ReconciliationPage(views, next);
    }

    /**
     * 提交一次人工对账裁决。接口说明见管理类操作门面。
     */
    @Override
    public ReconciliationResult reconcile(RunId runId, String callId, String decidedBy,
            ReconciliationDecision decision, String reason) {
        ReconciliationService.DecisionResult result = reconciliations.decide(runId, callId, decidedBy, decision,
                reason);
        return new ReconciliationResult(ReconciliationResult.Outcome.valueOf(result.outcome().name()),
                result.record(), result.successorRunId());
    }

    /**
     * 从一次已结束的运行生成回放。接口说明见管理类操作门面。
     */
    @Override
    public ReplayReport replay(RunId runId, ReplayMode mode, String scopeRef, String idempotencyKey) {
        return replay(runId, mode, scopeRef, idempotencyKey, Map.of());
    }

    /**
     * 从一次已结束的运行生成回放，半量回放与只读实跑可以使用显式指定的候选渠道配置。接口说明见管理类操作门面。
     */
    @Override
    public ReplayReport replay(RunId runId, ReplayMode mode, String scopeRef, String idempotencyKey,
            Map<String, ModelChannelConfig> candidateChannels) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(mode, "回放模式不能为空");
        Map<String, ModelChannelConfig> candidates = ReplayEngine.validateCandidates(candidateChannels);
        RunRecord original = store.run(runId)
                .orElseThrow(() -> new NoSuchElementException("运行不存在：" + runId.value()));
        String originalScope = original.scopeRef();
        if (originalScope != null && !originalScope.isBlank() && !originalScope.equals(scopeRef)) {
            throw new IllegalArgumentException(SCOPE_MISMATCH);
        }
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return executeReplay(runId, mode, candidates);
        }
        String key = idempotencyKeyOf(runId, idempotencyKey);
        if (replayReportStore != null) {
            Optional<ReplayReport> existing = replayReportStore.findByIdempotencyKey(key);
            if (existing.isPresent()) {
                return remember(existing.get());
            }
            ReplayReport report = executeReplay(runId, mode, candidates);
            if (report.replayRunId() == null) {
                return report;
            }
            return remember(replayReportStore.save(report, key));
        }
        synchronized (replayIdempotency) {
            ReplayReport existing = replayIdempotency.get(key);
            if (existing != null) {
                return existing;
            }
            ReplayReport report = executeReplay(runId, mode, candidates);
            replayIdempotency.put(key, report);
            return report;
        }
    }

    /**
     * 按回放运行标识取报告。先查外置存储，再查本实例缓存，查到后写回缓存。
     *
     * @param replayRunId 回放运行标识
     * @return 回放报告
     * @throws NoSuchElementException 报告不存在或已过期
     */
    @Override
    public ReplayReport replayReport(RunId replayRunId) {
        Objects.requireNonNull(replayRunId, "回放运行标识不能为空");
        ReplayReport report = replayReportStore == null ? null
                : replayReportStore.findByReplayRunId(replayRunId).orElse(null);
        if (report == null) {
            report = replayReports.get(replayRunId.value());
        }
        if (report == null) {
            throw new NoSuchElementException(REPORT_ABSENT + replayRunId.value());
        }
        replayReports.put(replayRunId.value(), report);
        return report;
    }

    /**
     * 对比两次已结束运行的执行事实。接口说明见管理类操作门面。
     */
    @Override
    public CandidateComparison compareRuns(RunId baselineRunId, RunId candidateRunId) {
        Objects.requireNonNull(baselineRunId, "基线运行标识不能为空");
        Objects.requireNonNull(candidateRunId, "候选运行标识不能为空");
        RunRecord baseline = store.run(baselineRunId)
                .orElseThrow(() -> new NoSuchElementException("运行不存在：" + baselineRunId.value()));
        RunRecord candidate = store.run(candidateRunId)
                .orElseThrow(() -> new NoSuchElementException("运行不存在：" + candidateRunId.value()));
        if (!baseline.input().equals(candidate.input())) {
            throw new IllegalArgumentException(INPUT_MISMATCH);
        }
        if (!baseline.status().terminal()) {
            throw new IllegalStateException(NOT_TERMINAL + baselineRunId.value());
        }
        if (!candidate.status().terminal()) {
            throw new IllegalStateException(NOT_TERMINAL + candidateRunId.value());
        }
        return new CandidateComparison(baseline.input(), metrics(baseline), metrics(candidate));
    }

    /**
     * 执行一次回放并缓存报告。
     *
     * @param runId             原运行标识
     * @param mode              回放模式
     * @param candidateChannels 候选渠道配置，按渠道名索引
     * @return 回放报告
     */
    private ReplayReport executeReplay(RunId runId, ReplayMode mode,
            Map<String, ModelChannelConfig> candidateChannels) {
        return remember(kernel.replay(runId, mode, candidateChannels));
    }

    /**
     * 把报告写进本实例缓存，按回放运行标识与原运行标识都能取到；没有回放运行标识的报告不缓存。
     *
     * @param report 回放报告
     * @return 原样的报告
     */
    private ReplayReport remember(ReplayReport report) {
        if (report.replayRunId() != null) {
            replayReports.put(report.replayRunId().value(), report);
            replayReports.put(report.originalRunId().value(), report);
        }
        return report;
    }

    /**
     * 一键回放的存储键：长度前缀加运行标识，再加幂等键。
     *
     * 用长度前缀而不是控制字符，既保证不同运行与键不会拼出同一个字符串，
     * 又让键可以安全写进 MySQL 与 PostgreSQL 的文本列。
     *
     * @param runId          原运行标识
     * @param idempotencyKey 宿主提供的幂等键
     * @return 存储键
     */
    private static String idempotencyKeyOf(RunId runId, String idempotencyKey) {
        String value = runId.value();
        return value.length() + ":" + value + ":" + idempotencyKey;
    }

    /**
     * 汇总一次运行的候选指标。
     *
     * @param run 运行记录
     * @return 候选指标
     */
    private CandidateComparison.Candidate metrics(RunRecord run) {
        String agentKey = store.session(run.sessionId()).map(SessionRecord::agentKey).orElse("");
        String skillHash = null;
        for (RunAttemptRecord attempt : store.runAttempts(run.runId())) {
            if (attempt.skillHash() != null) {
                skillHash = attempt.skillHash();
                break;
            }
        }
        int calls = 0;
        int failed = 0;
        for (Entry entry : store.entries(run.sessionId(), 0L)) {
            if (!entry.runId().equals(run.runId())
                    || !(entry.payload() instanceof EntryPayload.ToolResult result)) {
                continue;
            }
            calls++;
            if (result.status() != ToolStatus.SUCCEEDED) {
                failed++;
            }
        }
        double correctness = calls == 0 ? 1.0 : ((double) (calls - failed)) / calls;
        boolean completed = run.status() == RunStatus.COMPLETED && run.finishCause() == FinishCause.GOAL_REACHED;
        CandidateComparison.Quality quality;
        if (completed && failed == 0) {
            quality = CandidateComparison.Quality.GOOD;
        } else if (run.status() == RunStatus.COMPLETED) {
            quality = CandidateComparison.Quality.PARTIAL;
        } else {
            quality = CandidateComparison.Quality.FAILED;
        }
        Usage usage = run.usage();
        long cost = (long) usage.inputTokens() + usage.outputTokens();
        return new CandidateComparison.Candidate(run.runId(), agentKey, run.configHash(), skillHash,
                run.status(), run.finishCause(), completed, calls, failed, correctness, quality, usage, cost,
                latencyMillis(run));
    }

    /**
     * 受理到结束的墙钟毫秒数；未结束或时间倒挂时按 0 处理。
     *
     * @param run 运行记录
     * @return 毫秒数
     */
    private static long latencyMillis(RunRecord run) {
        if (run.finishedAt() == null) {
            return 0L;
        }
        long millis = Duration.between(run.createdAt(), run.finishedAt()).toMillis();
        return Math.max(0L, millis);
    }

    /**
     * 按智能体过滤时多取几条候选，避免过滤后页过短；结果同时受单次候选上限约束。
     *
     * @param limit 分页条数
     * @return 单次读取条数
     */
    private static int fetchLimit(int limit) {
        long wanted = (long) limit * FILTER_FACTOR + FILTER_MARGIN;
        return (int) Math.min(FILTER_FETCH_CEILING, Math.max(limit, wanted));
    }

    /**
     * 未按智能体过滤时的下一页游标：阅读条数达到分页上限时用最后一条。
     *
     * @param records 本页记录
     * @param limit   分页条数
     * @return 下一页游标，没有下一页时为空
     */
    private static String nextApprovalCursor(List<ApprovalRecord> records, int limit) {
        return records.size() >= limit && !records.isEmpty() ? approvalCursor(records.get(records.size() - 1)) : null;
    }

    /**
     * 审批记录的游标：创建时间、运行标识与调用标识。
     *
     * @param record 审批记录
     * @return 游标文本
     */
    private static String approvalCursor(ApprovalRecord record) {
        return encodeCursor(record.createdAt() + CURSOR_SEPARATOR + record.runId().value() + CURSOR_SEPARATOR
                + record.callId());
    }

    /**
     * 待对账运行的游标：受理时间与运行标识。
     *
     * @param run 运行记录
     * @return 游标文本
     */
    private static String reconciliationCursor(RunRecord run) {
        return encodeCursor(run.createdAt() + CURSOR_SEPARATOR + run.runId().value());
    }

    /**
     * 把游标原文编码成 URL 安全的文本。
     *
     * @param raw 游标原文
     * @return 游标文本
     */
    private static String encodeCursor(String raw) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * 解析游标；空文本表示第一页。
     *
     * @param cursor        游标文本
     * @param expectedParts 期望的分段数
     * @return 游标，第一页时为空
     * @throws IllegalArgumentException 游标编码或内容不合法
     */
    private static Cursor decodeCursor(String cursor, int expectedParts) {
        if (cursor == null || cursor.isBlank()) {
            return null;
        }
        String raw;
        try {
            raw = new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("分页游标不是合法的编码", exception);
        }
        String[] parts = raw.split(CURSOR_SEPARATOR, -1);
        if (parts.length != expectedParts) {
            throw new IllegalArgumentException("分页游标的分段数不对，应为 " + expectedParts);
        }
        Instant createdAt;
        try {
            createdAt = Instant.parse(parts[0]);
        } catch (RuntimeException exception) {
            throw new IllegalArgumentException("分页游标的时间不合法", exception);
        }
        String callId = expectedParts == APPROVAL_CURSOR_PARTS ? parts[2] : null;
        if (parts[1].isBlank() || (callId != null && callId.isBlank())) {
            throw new IllegalArgumentException("分页游标缺少标识");
        }
        return new Cursor(createdAt, new RunId(parts[1]), callId);
    }

    /**
     * 游标的创建时间，第一页为空。
     *
     * @param cursor 游标
     * @return 创建时间
     */
    private static Instant createdAt(Cursor cursor) {
        return cursor == null ? null : cursor.createdAt();
    }

    /**
     * 游标的运行标识，第一页为空。
     *
     * @param cursor 游标
     * @return 运行标识
     */
    private static RunId runId(Cursor cursor) {
        return cursor == null ? null : cursor.runId();
    }

    /**
     * 游标的调用标识，第一页或对账游标为空。
     *
     * @param cursor 游标
     * @return 调用标识
     */
    private static String callId(Cursor cursor) {
        return cursor == null ? null : cursor.callId();
    }

    /**
     * 回查审批所属运行的智能体键，查不到时用空串，表示不匹配任何过滤值。
     *
     * @param approval 审批记录
     * @return 智能体键
     */
    private String agentKeyOf(ApprovalRecord approval) {
        RunRecord run = store.run(approval.runId()).orElse(null);
        if (run == null) {
            return "";
        }
        return store.session(run.sessionId()).map(SessionRecord::agentKey).orElse("");
    }

    /**
     * 校验管理类查询的作用域。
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
     * 分页游标的排序键：创建时间、运行标识与可选的调用标识。
     *
     * @param createdAt 创建时间
     * @param runId     运行标识
     * @param callId    调用标识，对账游标为空
     */
    private record Cursor(Instant createdAt, RunId runId, String callId) {
    }
}
