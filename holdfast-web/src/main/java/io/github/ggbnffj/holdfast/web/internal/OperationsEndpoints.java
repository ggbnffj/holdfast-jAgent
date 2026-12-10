package io.github.ggbnffj.holdfast.web.internal;

import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SignalDelivery;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.web.CallerResolver;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * 二期内置端点：投递输入信号、查询与裁决审批、查询与裁决对账。
 *
 * 职责说明：
 * 只做 HTTP 到门面的翻译：解析调用者、把请求翻译成管理类操作门面的参数、把结果与异常翻译成状态码与 JSON。
 * 审批与对账的领域逻辑、授权与幂等都在内核里；本类不接触执行存储，也不直接依赖 internal 的治理服务。
 *
 * 约束说明：
 * 端点默认关闭，与一期端点共用 holdfast.web.enabled 与 holdfast.web.base-path。管理类列表必须带 scopeRef；
 * 鉴权由宿主安全框架完成，审批人权限由审批策略裁定。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Controller
@ConditionalOnProperty(prefix = "holdfast.web", name = "enabled", havingValue = "true")
@RequestMapping("${holdfast.web.base-path:/agent}")
@ResponseBody
public final class OperationsEndpoints {

    /** 匿名或无效调用者的说明。 */
    private static final String CALLER_INVALID = "调用者匿名或无效";

    /** 请求体缺失的说明。 */
    private static final String BODY_REQUIRED = "请求体不能为空";

    /** 作用域缺失的说明。 */
    private static final String SCOPE_REQUIRED = "scopeRef 不能为空白";

    /** 信号键缺失的说明。 */
    private static final String SIGNAL_REQUIRED = "signalKey 不能为空白";

    /** 调用标识缺失的说明。 */
    private static final String CALL_ID_REQUIRED = "callId 不能为空白";

    /** 运行标识缺失的说明。 */
    private static final String RUN_ID_REQUIRED = "runId 不能为空白";

    /** 作用域与原运行不一致的说明。 */
    private static final String SCOPE_MISMATCH = "作用域与原运行不一致";

    /** 默认分页条数。 */
    private static final int DEFAULT_LIMIT = 50;

    /** 分页条数上限。 */
    private static final int MAX_LIMIT = 200;

    /** 内置端点进入内核的门面。 */
    private final AgentClient client;

    /** 管理类操作门面，缺失时端点拒绝服务。 */
    private final OperationsClient operations;

    /** 调用者解析扩展点。 */
    private final CallerResolver callers;

    /**
     * 用内核门面、管理类操作门面与调用者解析构造端点。
     *
     * @param client     内核门面
     * @param operations 管理类操作门面，可空
     * @param callers    调用者解析
     */
    public OperationsEndpoints(AgentClient client, OperationsClient operations, CallerResolver callers) {
        this.client = Objects.requireNonNull(client, "内核门面不能为空");
        this.operations = operations;
        this.callers = Objects.requireNonNull(callers, "调用者解析不能为空");
    }

    /**
     * 向挂起中的运行投递输入或信号。
     *
     * @param runId   运行标识
     * @param body    输入请求体，带信号键与可选的输入文本
     * @param request 当前请求，用来解析调用者
     * @return 投递结论；运行不存在时为 404
     */
    @PostMapping("/runs/{runId}/input")
    public ResponseEntity<InputResponseBody> input(@PathVariable("runId") String runId,
            @RequestBody(required = false) InputBody body, HttpServletRequest request) {
        String caller = caller(request);
        InputBody payload = bodyRequired(body);
        String signalKey = textRequired(payload.signalKey(), SIGNAL_REQUIRED);
        RunRecord record = client.run(new RunId(runId));
        openSession(record.sessionId().value(), caller);
        SignalDelivery delivery = operations().deliverInput(record.runId(), signalKey, payload.input());
        InputResponseBody response = new InputResponseBody(record.runId().value(), signalKey, delivery.name());
        if (delivery == SignalDelivery.NOT_FOUND) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(response);
        }
        return ResponseEntity.ok(response);
    }

    /**
     * 按作用域等条件列出一页审批；缺省只列待确认。
     *
     * @param scopeRef 作用域引用，必填
     * @param status   审批状态，缺省为待确认
     * @param agentKey 智能体键，可缺省
     * @param from     创建时间下界，可缺省
     * @param to       创建时间上界，可缺省
     * @param cursor   分页游标，上一页的 nextCursor；第一页不传
     * @param limit    分页条数，缺省 50，上限 200
     * @param request  当前请求，用来解析调用者
     * @return 审批列表与下一页游标
     */
    @GetMapping("/approvals")
    public ApprovalPageBody approvals(@RequestParam(name = "scopeRef", required = false) String scopeRef,
            @RequestParam(name = "status", required = false) String status,
            @RequestParam(name = "agentKey", required = false) String agentKey,
            @RequestParam(name = "from", required = false) String from,
            @RequestParam(name = "to", required = false) String to,
            @RequestParam(name = "cursor", required = false) String cursor,
            @RequestParam(name = "limit", required = false) Integer limit,
            HttpServletRequest request) {
        caller(request);
        String scope = textRequired(scopeRef, SCOPE_REQUIRED);
        ApprovalStatus parsedStatus = status == null || status.isBlank() ? ApprovalStatus.PENDING
                : approvalStatus(status);
        int size = limit(limit);
        OperationsClient.ApprovalPage page = operations().approvals(scope, parsedStatus, agentKey, instant(from),
                instant(to), cursor, size);
        List<ApprovalBody> items = page.items().stream().map(ApprovalBody::of).toList();
        return new ApprovalPageBody(items, page.nextCursor());
    }

    /**
     * 批准或拒绝一次审批；重复同一结论是幂等的，冲突返回 409。
     *
     * 审批以「运行标识 + 调用标识」唯一定位，二者都作为查询参数，避免复合路径在调用标识含冒号或需要
     * URL 解码时产生歧义。
     *
     * @param runId   运行标识，必填
     * @param callId  工具调用标识，必填
     * @param body    裁决请求体
     * @param request 当前请求，用来解析调用者
     * @return 裁决结果；未授权 403、不存在 404、冲突 409
     */
    @PostMapping("/approvals/decide")
    public ResponseEntity<DecisionResponseBody> decideApproval(
            @RequestParam(name = "runId", required = false) String runId,
            @RequestParam(name = "callId", required = false) String callId,
            @RequestBody(required = false) DecideBody body, HttpServletRequest request) {
        String caller = caller(request);
        DecideBody payload = bodyRequired(body);
        String run = textRequired(runId, RUN_ID_REQUIRED);
        String call = textRequired(callId, CALL_ID_REQUIRED);
        ApprovalStatus decision = approvalDecision(payload.decision());
        OperationsClient.ApprovalDecision result = operations().decideApproval(new RunId(run), call, caller,
                decision, payload.reason());
        DecisionResponseBody response = new DecisionResponseBody(result.outcome().name(),
                result.approval() == null ? null : ApprovalBody.of(result.approval()));
        return switch (result.outcome()) {
            case DECIDED, DUPLICATE -> ResponseEntity.ok(response);
            case CONFLICT, NOT_DUE -> ResponseEntity.status(HttpStatus.CONFLICT).body(response);
            case UNAUTHORIZED -> ResponseEntity.status(HttpStatus.FORBIDDEN).body(response);
            case NOT_FOUND -> ResponseEntity.status(HttpStatus.NOT_FOUND).body(response);
            default -> throw new IllegalStateException("未知的审批裁决结论：" + result.outcome());
        };
    }

    /**
     * 按作用域列出一页待对账运行及其未知写调用。
     *
     * @param scopeRef 作用域引用，必填
     * @param from     受理时间下界，可缺省
     * @param to       受理时间上界，可缺省
     * @param cursor   分页游标，上一页的 nextCursor；第一页不传
     * @param limit    分页条数，缺省 50，上限 200
     * @param request  当前请求，用来解析调用者
     * @return 待对账列表与下一页游标
     */
    @GetMapping("/reconciliations")
    public ReconciliationPageBody reconciliations(
            @RequestParam(name = "scopeRef", required = false) String scopeRef,
            @RequestParam(name = "from", required = false) String from,
            @RequestParam(name = "to", required = false) String to,
            @RequestParam(name = "cursor", required = false) String cursor,
            @RequestParam(name = "limit", required = false) Integer limit,
            HttpServletRequest request) {
        caller(request);
        String scope = textRequired(scopeRef, SCOPE_REQUIRED);
        int size = limit(limit);
        OperationsClient.ReconciliationPage page = operations().reconciliations(scope, instant(from), instant(to),
                cursor, size);
        List<ReconciliationBody> items = page.items().stream().map(ReconciliationBody::of).toList();
        return new ReconciliationPageBody(items, page.nextCursor());
    }

    /**
     * 提交一次人工对账裁决；重复同一结论是幂等的，冲突返回 409。
     *
     * @param runId   原运行标识
     * @param body    裁决请求体
     * @param request 当前请求，用来解析调用者
     * @return 裁决结果与后继运行标识；未授权 403、不存在 404、冲突 409
     */
    @PostMapping("/runs/{runId}/reconcile")
    public ResponseEntity<ReconcileResponseBody> reconcile(@PathVariable("runId") String runId,
            @RequestBody(required = false) ReconcileBody body, HttpServletRequest request) {
        String caller = caller(request);
        ReconcileBody payload = bodyRequired(body);
        String callId = textRequired(payload.callId(), CALL_ID_REQUIRED);
        ReconciliationDecision decision = reconciliationDecision(payload.decision());
        RunRecord record = client.run(new RunId(runId));
        openSession(record.sessionId().value(), caller);
        OperationsClient.ReconciliationResult result = operations().reconcile(record.runId(), callId, caller,
                decision, payload.reason());
        ReconcileResponseBody response = new ReconcileResponseBody(result.outcome().name(), record.runId().value(),
                callId, result.successorRunId() == null ? null : result.successorRunId().value());
        return switch (result.outcome()) {
            case DECIDED, DUPLICATE -> ResponseEntity.ok(response);
            case CONFLICT, NOT_RECONCILABLE -> ResponseEntity.status(HttpStatus.CONFLICT).body(response);
            case UNAUTHORIZED -> ResponseEntity.status(HttpStatus.FORBIDDEN).body(response);
            case NOT_FOUND -> ResponseEntity.status(HttpStatus.NOT_FOUND).body(response);
            default -> throw new IllegalStateException("未知的对账裁决结论：" + result.outcome());
        };
    }

    /**
     * 从一次失败的运行一键生成回放。
     *
     * 请求体选择回放模式，可带作用域与幂等键。调用者必须能读原运行；作用域非空时必须与原运行一致。
     * 材料缺失、哈希不匹配或版本不兼容时不创建空回放，返回 409 与失败说明。
     *
     * @param runId   原运行标识
     * @param body    回放请求体
     * @param request 当前请求，用来解析调用者并拼报告位置
     * @return 回放运行标识、报告位置与回放报告；不存在 404、未授权 403、材料不足 409
     */
    @PostMapping("/runs/{runId}/replay")
    public ResponseEntity<ReplayResponseBody> replay(@PathVariable("runId") String runId,
            @RequestBody(required = false) ReplayBody body, HttpServletRequest request) {
        String caller = caller(request);
        ReplayBody payload = bodyRequired(body);
        ReplayMode mode = replayMode(payload.mode());
        RunRecord record = client.run(new RunId(runId));
        openSession(record.sessionId().value(), caller);
        if (!scopeAllowed(record, payload.scopeRef())) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(new ReplayResponseBody(record.runId().value(), null, null, mode.name(), null, null,
                            false, 0L, SCOPE_MISMATCH, null, null));
        }
        ReplayReport report = operations().replay(record.runId(), mode, payload.scopeRef(),
                payload.idempotencyKey());
        String reportUrl = report.replayRunId() == null ? null : reportUrl(request, record.runId());
        ReplayResponseBody response = new ReplayResponseBody(record.runId().value(),
                report.replayRunId() == null ? null : report.replayRunId().value(),
                report.replaySessionId() == null ? null : report.replaySessionId().value(), report.mode().name(),
                report.status().name(), report.finishCause().name(), report.completed(), report.elapsedMillis(),
                report.failureReason(), reportUrl, report);
        if (report.replayRunId() == null) {
            return ResponseEntity.status(HttpStatus.CONFLICT).body(response);
        }
        return ResponseEntity.ok(response);
    }

    /**
     * 下载一次一键回放生成的报告。
     *
     * 按原运行标识定位最近一次回报；调用者必须能读原运行。
     *
     * @param runId   原运行标识
     * @param request 当前请求，用来解析调用者
     * @return 回放报告；不存在 404
     */
    @GetMapping("/runs/{runId}/replay-report")
    public ReplayReport replayReport(@PathVariable("runId") String runId, HttpServletRequest request) {
        String caller = caller(request);
        RunRecord record = client.run(new RunId(runId));
        openSession(record.sessionId().value(), caller);
        return operations().replayReport(record.runId());
    }

    /**
     * 受理被拒的映射：调用者无效、权限不足、幂等冲突、队列满与会话忙各有对应的状态码。
     *
     * @param exception 受理被拒
     * @return 状态码与错误体
     */
    @ExceptionHandler(AdmissionRejectedException.class)
    public ResponseEntity<ErrorBody> admissionRejected(AdmissionRejectedException exception) {
        return ResponseEntity.status(statusOf(exception.reason()))
                .body(new ErrorBody(exception.reason().name(), exception.getMessage()));
    }

    /**
     * 运行或会话不存在的映射。
     *
     * @param exception 不存在
     * @return 404 与错误体
     */
    @ExceptionHandler(NoSuchElementException.class)
    public ResponseEntity<ErrorBody> notFound(NoSuchElementException exception) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(new ErrorBody("NOT_FOUND", exception.getMessage()));
    }

    /**
     * 请求内容不合法的映射。
     *
     * @param exception 非法参数
     * @return 400 与错误体
     */
    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ErrorBody> invalidRequest(IllegalArgumentException exception) {
        return ResponseEntity.badRequest().body(new ErrorBody("INVALID_REQUEST", exception.getMessage()));
    }

    /**
     * 请求体无法解析的映射。
     *
     * @param exception 无法解析
     * @return 400 与错误体
     */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ErrorBody> unreadableBody(HttpMessageNotReadableException exception) {
        return ResponseEntity.badRequest().body(new ErrorBody("INVALID_REQUEST", "请求体不是合法的 JSON"));
    }

    /**
     * 查询参数类型不对的映射。
     *
     * @param exception 类型不匹配
     * @return 400 与错误体
     */
    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<ErrorBody> mismatchedArgument(MethodArgumentTypeMismatchException exception) {
        return ResponseEntity.badRequest()
                .body(new ErrorBody("INVALID_REQUEST", "参数类型不对：" + exception.getName()));
    }

    /**
     * 取管理类操作门面，缺失时按不存在拒绝。
     *
     * @return 管理类操作门面
     */
    private OperationsClient operations() {
        if (operations == null) {
            throw new NoSuchElementException("管理类操作门面不可用");
        }
        return operations;
    }

    /**
     * 由标识打开已有会话，顺带完成存在性与权限校验。
     *
     * @param id     会话标识
     * @param caller 调用者标识
     */
    private void openSession(String id, String caller) {
        client.open(SessionSpec.resume(new io.github.ggbnffj.holdfast.port.SessionId(id), caller));
    }

    /**
     * 解析调用者；匿名或无效时按受理拒绝的同一套错误报告。
     *
     * @param request 当前请求
     * @return 调用者标识
     */
    private String caller(HttpServletRequest request) {
        String caller = callers.resolve(request);
        if (caller == null || caller.isBlank()) {
            throw new AdmissionRejectedException(AdmissionRejectedException.Reason.INVALID_CALLER, CALLER_INVALID);
        }
        return caller;
    }

    /**
     * 解析审批状态，大小写不敏感。
     *
     * @param value 状态文本
     * @return 审批状态
     * @throws IllegalArgumentException 不认识的状态
     */
    private static ApprovalStatus approvalStatus(String value) {
        try {
            return ApprovalStatus.valueOf(value.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("不认识的审批状态：" + value, exception);
        }
    }

    /**
     * 解析审批裁决：批准或拒绝。
     *
     * @param value 裁决文本
     * @return 审批状态
     * @throws IllegalArgumentException 不是批准或拒绝
     */
    private static ApprovalStatus approvalDecision(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("decision 不能为空白");
        }
        String normalized = value.replace('-', '_').toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case "APPROVE", "APPROVED" -> ApprovalStatus.APPROVED;
            case "REJECT", "REJECTED" -> ApprovalStatus.REJECTED;
            default -> throw new IllegalArgumentException("不认识的审批裁决：" + value);
        };
    }

    /**
     * 解析对账裁决：成功、失败或重试。
     *
     * @param value 裁决文本
     * @return 对账裁决
     * @throws IllegalArgumentException 不认识的裁决
     */
    private static ReconciliationDecision reconciliationDecision(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("decision 不能为空白");
        }
        String normalized = value.replace('-', '_').toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case "SUCCESS", "SUCCEEDED", "SUCCESSFUL" -> ReconciliationDecision.SUCCEEDED;
            case "FAIL", "FAILED", "FAILURE" -> ReconciliationDecision.FAILED;
            case "RETRY" -> ReconciliationDecision.RETRY;
            default -> throw new IllegalArgumentException("不认识的对账裁决：" + value);
        };
    }

    /**
     * 解析回放模式，大小写不敏感，中划线可换成下划线。
     *
     * @param value 模式文本
     * @return 回放模式
     * @throws IllegalArgumentException 不认识或缺失的模式
     */
    private static ReplayMode replayMode(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("mode 不能为空白");
        }
        String normalized = value.replace('-', '_').toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case "FULL" -> ReplayMode.FULL;
            case "HALF" -> ReplayMode.HALF;
            case "READ_ONLY_LIVE" -> ReplayMode.READ_ONLY_LIVE;
            default -> throw new IllegalArgumentException("不认识的回放模式：" + value);
        };
    }

    /**
     * 作用域是否允许访问原运行：未带作用域时按调用者已有会话权限，带了就必须与原运行一致。
     *
     * @param record   原运行
     * @param scopeRef 请求里的作用域，可空
     * @return 允许时为 true
     */
    private static boolean scopeAllowed(RunRecord record, String scopeRef) {
        if (scopeRef == null || scopeRef.isBlank()) {
            return true;
        }
        return scopeRef.equals(record.scopeRef());
    }

    /**
     * 拼出回放报告的下载位置：保留网关可能加的前缀，只替换运行段之后的路径。
     *
     * @param request 当前请求
     * @param runId   原运行标识
     * @return 报告位置
     */
    private static String reportUrl(HttpServletRequest request, RunId runId) {
        String uri = request.getRequestURI();
        int index = uri.indexOf("/runs/");
        String base = index >= 0 ? uri.substring(0, index) : request.getContextPath();
        return base + "/runs/" + runId.value() + "/replay-report";
    }

    /**
     * 解析可选时间。
     *
     * @param value 时间文本
     * @return 时间，缺省时为空
     * @throws IllegalArgumentException 时间格式不对
     */
    private static Instant instant(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(value);
        } catch (RuntimeException exception) {
            throw new IllegalArgumentException("时间格式应为 ISO-8601：" + value, exception);
        }
    }

    /**
     * 校验并归一化分页条数。
     *
     * @param value 请求参数
     * @return 分页条数
     * @throws IllegalArgumentException 不是正数
     */
    private static int limit(Integer value) {
        int size = value == null ? DEFAULT_LIMIT : value;
        if (size < 1) {
            throw new IllegalArgumentException("limit 必须是正数，实际是 " + size);
        }
        return Math.min(size, MAX_LIMIT);
    }

    /**
     * 校验文本不能为空或空白。
     *
     * @param value   文本
     * @param message 错误说明
     * @return 原文本
     */
    private static String textRequired(String value, String message) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(message);
        }
        return value;
    }

    /**
     * 校验请求体存在。
     *
     * @param body 请求体
     * @param <T>  请求体类型
     * @return 原请求体
     */
    private static <T> T bodyRequired(T body) {
        if (body == null) {
            throw new IllegalArgumentException(BODY_REQUIRED);
        }
        return body;
    }

    /**
     * 受理拒绝原因到 HTTP 状态码的映射。
     *
     * @param reason 拒绝原因
     * @return 状态码
     */
    private static HttpStatus statusOf(AdmissionRejectedException.Reason reason) {
        return switch (reason) {
            case INVALID_CALLER -> HttpStatus.UNAUTHORIZED;
            case PERMISSION_DENIED -> HttpStatus.FORBIDDEN;
            case IDEMPOTENCY_CONFLICT, SESSION_IDLE -> HttpStatus.CONFLICT;
            case QUEUE_FULL, SESSION_BUSY -> HttpStatus.TOO_MANY_REQUESTS;
            case RATE_LIMITED, BUDGET_EXHAUSTED -> HttpStatus.TOO_MANY_REQUESTS;
            case QUOTA_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
            case SHUTTING_DOWN -> HttpStatus.SERVICE_UNAVAILABLE;
            default -> HttpStatus.BAD_REQUEST;
        };
    }

    /**
     * 投递输入的请求体。
     *
     * @param signalKey 信号键
     * @param input     输入文本，可空
     */
    public record InputBody(String signalKey, String input) {
    }

    /**
     * 投递输入的响应体。
     *
     * @param runId     运行标识
     * @param signalKey 信号键
     * @param result    投递结论
     */
    public record InputResponseBody(String runId, String signalKey, String result) {
    }

    /**
     * 审批的响应体。
     *
     * @param runId          所属运行
     * @param callId         工具调用标识
     * @param toolName       工具名
     * @param parameters     调用参数，JSON 文本
     * @param suggestion     审批建议，可空
     * @param riskLevel      风险等级
     * @param status         审批状态
     * @param approverRef    审批人标识，未决定时为空
     * @param decidedAt      决定时间，未决定时为空
     * @param decisionReason 决定理由，未决定时为空
     * @param deadline       截止时间，可空
     * @param scopeRef       作用域引用，可空
     * @param createdAt      创建时间
     */
    public record ApprovalBody(String runId, String callId, String toolName, String parameters,
            String suggestion, String riskLevel, String status, String approverRef, String decidedAt,
            String decisionReason, String deadline, String scopeRef, String createdAt) {

        /**
         * 由审批记录构造响应体。
         *
         * @param record 审批记录
         * @return 响应体
         */
        public static ApprovalBody of(ApprovalRecord record) {
            return new ApprovalBody(record.runId().value(), record.callId(), record.toolName(), record.parameters(),
                    record.suggestion(), record.riskLevel().name(), record.status(), record.approverRef(),
                    record.decidedAt() == null ? null : record.decidedAt().toString(), record.decisionReason(),
                    record.deadline() == null ? null : record.deadline().toString(), record.scopeRef(),
                    record.createdAt().toString());
        }
    }

    /**
     * 审批分页的响应体。
     *
     * @param items      审批列表
     * @param nextCursor 下一页游标，没有下一页时为空
     */
    public record ApprovalPageBody(List<ApprovalBody> items, String nextCursor) {
    }

    /**
     * 审批裁决的请求体。
     *
     * @param decision 批准或拒绝
     * @param reason   决定理由，可空
     */
    public record DecideBody(String decision, String reason) {
    }

    /**
     * 审批裁决的响应体。
     *
     * @param outcome  结论类别
     * @param approval 裁决后的审批，未找到时为空
     */
    public record DecisionResponseBody(String outcome, ApprovalBody approval) {
    }

    /**
     * 待对账运行的响应体。
     *
     * @param runId       原运行标识
     * @param sessionId   所属会话
     * @param callerRef   调用者标识
     * @param scopeRef    作用域引用，可空
     * @param finishCause 结束原因
     * @param createdAt   受理时间
     * @param finishedAt  结束时间
     * @param calls       结果未知的写调用
     */
    public record ReconciliationBody(String runId, String sessionId, String callerRef, String scopeRef,
            String finishCause, String createdAt, String finishedAt, List<CallBody> calls) {

        /**
         * 由待对账详情构造响应体。
         *
         * @param view 待对账详情
         * @return 响应体
         */
        public static ReconciliationBody of(OperationsClient.ReconciliationView view) {
            List<CallBody> calls = view.calls().stream().map(CallBody::of).toList();
            RunRecord run = view.run();
            return new ReconciliationBody(run.runId().value(), run.sessionId().value(), run.callerRef(),
                    run.scopeRef(), run.finishCause() == null ? null : run.finishCause().name(),
                    run.createdAt().toString(), run.finishedAt() == null ? null : run.finishedAt().toString(), calls);
        }
    }

    /**
     * 一次结果未知的写调用的响应体。
     *
     * @param callId            调用标识
     * @param toolName          工具名
     * @param parameters        调用参数，JSON 文本
     * @param parametersSummary 参数摘要
     * @param idempotencyKey    幂等键文本
     * @param riskLevel         风险等级
     */
    public record CallBody(String callId, String toolName, String parameters, String parametersSummary,
            String idempotencyKey, String riskLevel) {

        /**
         * 由未知写调用构造响应体。
         *
         * @param call 未知写调用
         * @return 响应体
         */
        public static CallBody of(OperationsClient.ReconciliationCall call) {
            return new CallBody(call.callId(), call.toolName(), call.parameters(), call.parametersSummary(),
                    call.idempotencyKey(), call.riskLevel().name());
        }
    }

    /**
     * 待对账分页的响应体。
     *
     * @param items      待对账列表
     * @param nextCursor 下一页游标，没有下一页时为空
     */
    public record ReconciliationPageBody(List<ReconciliationBody> items, String nextCursor) {
    }

    /**
     * 对账裁决的请求体。
     *
     * @param callId   调用标识
     * @param decision 成功、失败或重试
     * @param reason   裁决理由或人工结论，可空
     */
    public record ReconcileBody(String callId, String decision, String reason) {
    }

    /**
     * 对账裁决的响应体。
     *
     * @param outcome        结论类别
     * @param runId          原运行标识
     * @param callId         调用标识
     * @param successorRunId 后继运行标识，未创建时为空
     */
    public record ReconcileResponseBody(String outcome, String runId, String callId, String successorRunId) {
    }

    /**
     * 一键回放的请求体。
     *
     * @param mode           回放模式：FULL、HALF 或 READ_ONLY_LIVE
     * @param scopeRef       作用域引用，可空；非空时必须与原运行一致
     * @param idempotencyKey 可选幂等键，空表示不去重
     */
    public record ReplayBody(String mode, String scopeRef, String idempotencyKey) {
    }

    /**
     * 一键回放的响应体。
     *
     * @param originalRunId   原运行标识
     * @param replayRunId     回放运行标识，材料不足时为空
     * @param replaySessionId 回放会话标识，材料不足时为空
     * @param mode            回放模式
     * @param status          回放终态，材料不足时为空
     * @param finishCause     回放结束原因，材料不足时为空
     * @param completed       回放是否完整执行
     * @param elapsedMillis   回放耗时毫秒数
     * @param failureReason   失败说明，成功时为空
     * @param reportUrl       报告下载位置，未创建回放时为空
     * @param report          完整回放报告，未创建回放时为空
     */
    public record ReplayResponseBody(String originalRunId, String replayRunId, String replaySessionId, String mode,
            String status, String finishCause, boolean completed, long elapsedMillis, String failureReason,
            String reportUrl, ReplayReport report) {
    }

    /**
     * 错误响应体。
     *
     * @param code    错误代码
     * @param message 错误说明
     */
    public record ErrorBody(String code, String message) {
    }
}
