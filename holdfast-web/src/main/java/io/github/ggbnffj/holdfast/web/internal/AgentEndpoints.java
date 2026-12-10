package io.github.ggbnffj.holdfast.web.internal;

import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.web.CallerResolver;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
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
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * 内置 REST 端点：宿主不写 Controller 就能创建会话、读取条目、受理消息与一次性运行、查看运行与取消运行。
 *
 * 职责说明：
 * 只做 HTTP 到门面的翻译：解析调用者、把请求体翻译成门面参数、把门面结果与异常翻译成状态码与 JSON。
 * 执行逻辑、排队、取消协议与权限裁定都在内核里；本类不接触执行存储，也不持有运行状态。
 *
 * 约束说明：
 * 端点默认关闭，由自动装配按 holdfast.web.enabled 注册；基础路径由 holdfast.web.base-path 配置。
 * 鉴权由宿主自己的安全框架完成，本类只要求调用者解析扩展点给出非空身份。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Controller
@ConditionalOnProperty(prefix = "holdfast.web", name = "enabled", havingValue = "true")
@RequestMapping("${holdfast.web.base-path:/agent}")
@ResponseBody
public final class AgentEndpoints {

    /** 幂等键的请求头。 */
    private static final String IDEMPOTENCY_HEADER = "Idempotency-Key";

    /** 断线续传游标的请求头。 */
    private static final String LAST_EVENT_ID_HEADER = "Last-Event-ID";

    /** 匿名或无效调用者的说明。 */
    private static final String CALLER_INVALID = "调用者匿名或无效";

    /** 请求体缺失的说明。 */
    private static final String BODY_REQUIRED = "请求体不能为空";

    /** 智能体键缺失的说明。 */
    private static final String AGENT_REQUIRED = "agentKey 不能为空白";

    /** 消息文本缺失的说明。 */
    private static final String TEXT_REQUIRED = "text 不能为空白";

    /** 一次性运行输入缺失的说明。 */
    private static final String INPUT_REQUIRED = "input 不能为空白";

    /** 顺序号为负数的说明。 */
    private static final String AFTER_SEQ_NEGATIVE = "afterSeq 不能为负数";

    /** 繁忙策略无法识别的说明。 */
    private static final String BUSY_UNKNOWN = "不认识的繁忙策略：";

    /** 取消原因缺失时的默认值。 */
    private static final String NO_REASON = "";

    /** 内置端点进入内核的唯一门面。 */
    private final AgentClient client;

    /** 调用者解析扩展点。 */
    private final CallerResolver callers;

    /** SSE 连接入口。 */
    private final SseStreams streams;

    /**
     * 用门面、调用者解析与 SSE 入口构造端点。
     *
     * @param client  内核门面
     * @param callers 调用者解析
     * @param streams SSE 连接入口
     */
    public AgentEndpoints(AgentClient client, CallerResolver callers, SseStreams streams) {
        this.client = Objects.requireNonNull(client, "内核门面不能为空");
        this.callers = Objects.requireNonNull(callers, "调用者解析不能为空");
        this.streams = Objects.requireNonNull(streams, "SSE 连接入口不能为空");
    }

    /**
     * 创建一个会话，归属请求体里指定的智能体。
     *
     * @param body    创建会话的请求体
     * @param request 当前请求，用来解析调用者
     * @return 201 与新会话的元数据，Location 指向会话资源
     */
    @PostMapping("/sessions")
    public ResponseEntity<SessionBody> createSession(@RequestBody(required = false) CreateSessionBody body,
            HttpServletRequest request) {
        String caller = caller(request);
        CreateSessionBody payload = bodyRequired(body);
        String agentKey = textRequired(payload.agentKey(), AGENT_REQUIRED);
        AgentSession session = client.open(SessionSpec.of(agentKey, caller));
        SessionRecord record = client.session(session.sessionId());
        URI location = ServletUriComponentsBuilder.fromCurrentRequest().path("/{id}")
                .buildAndExpand(record.sessionId().value()).toUri();
        return ResponseEntity.created(location).body(SessionBody.of(record));
    }

    /**
     * 查看一个会话的元数据。
     *
     * @param id      会话标识
     * @param request 当前请求，用来解析调用者
     * @return 会话元数据
     */
    @GetMapping("/sessions/{id}")
    public SessionBody viewSession(@PathVariable("id") String id, HttpServletRequest request) {
        String caller = caller(request);
        AgentSession session = openSession(id, caller);
        return SessionBody.of(client.session(session.sessionId()));
    }

    /**
     * 按顺序号增量读取会话里的条目。
     *
     * @param id       会话标识
     * @param afterSeq 已读到的顺序号，从头读时传 0
     * @param request  当前请求，用来解析调用者
     * @return 顺序号大于 afterSeq 的条目
     */
    @GetMapping("/sessions/{id}/entries")
    public List<EntryBody> entries(@PathVariable("id") String id,
            @RequestParam(name = "afterSeq", defaultValue = "0") long afterSeq, HttpServletRequest request) {
        String caller = caller(request);
        if (afterSeq < 0) {
            throw new IllegalArgumentException(AFTER_SEQ_NEGATIVE);
        }
        AgentSession session = openSession(id, caller);
        return session.entries(afterSeq).stream().map(EntryBody::of).toList();
    }

    /**
     * 受理一条会话消息：可带幂等键头与繁忙策略参数。
     *
     * @param id             会话标识
     * @param whenBusy       繁忙策略，缺省时取智能体配置
     * @param idempotencyKey 幂等键请求头，可缺省
     * @param body           消息请求体
     * @param request        当前请求，用来解析调用者
     * @return 首次受理为 202，命中幂等键为 200，携带运行标识与排队位置
     */
    @PostMapping("/sessions/{id}/messages")
    public ResponseEntity<AdmissionBody> sendMessage(@PathVariable("id") String id,
            @RequestParam(name = "whenBusy", required = false) String whenBusy,
            @RequestHeader(name = IDEMPOTENCY_HEADER, required = false) String idempotencyKey,
            @RequestBody(required = false) MessageBody body, HttpServletRequest request) {
        String caller = caller(request);
        MessageBody payload = bodyRequired(body);
        String text = textRequired(payload.text(), TEXT_REQUIRED);
        BusyPolicy policy = busyPolicy(whenBusy);
        AgentSession session = openSession(id, caller);
        RunHandle handle = session.send(new Message(text, idempotencyKey, policy));
        return admission(handle);
    }

    /**
     * 受理一次没有会话的一次性运行。
     *
     * @param idempotencyKey 幂等键请求头，可缺省
     * @param body           一次性运行的请求体
     * @param request        当前请求，用来解析调用者
     * @return 首次受理为 202，命中幂等键为 200，携带运行标识与排队位置
     */
    @PostMapping("/runs")
    public ResponseEntity<AdmissionBody> startRun(
            @RequestHeader(name = IDEMPOTENCY_HEADER, required = false) String idempotencyKey,
            @RequestBody(required = false) StartRunBody body, HttpServletRequest request) {
        String caller = caller(request);
        StartRunBody payload = bodyRequired(body);
        String agentKey = textRequired(payload.agentKey(), AGENT_REQUIRED);
        String input = textRequired(payload.input(), INPUT_REQUIRED);
        RunSpec spec = RunSpec.builder().agent(agentKey).caller(caller).input(input).requestId(idempotencyKey)
                .build();
        return admission(client.start(spec));
    }

    /**
     * 查看一个运行的状态与计数。
     *
     * @param runId   运行标识
     * @param request 当前请求，用来解析调用者
     * @return 运行状态
     */
    @GetMapping("/runs/{runId}")
    public RunBody viewRun(@PathVariable("runId") String runId, HttpServletRequest request) {
        String caller = caller(request);
        RunRecord record = client.run(new RunId(runId));
        openSession(record.sessionId().value(), caller);
        return RunBody.of(record);
    }

    /**
     * 订阅一个运行的事件流，支持 Last-Event-ID 断线续传。
     *
     * @param runId       运行标识
     * @param lastEventId 上次收到的事件标识，格式为会话标识:顺序号
     * @param request     当前请求，用来解析调用者
     * @param response    流式响应
     * @throws IOException 写出失败，通常是客户端断开
     */
    @GetMapping("/runs/{runId}/events")
    public void events(@PathVariable("runId") String runId,
            @RequestHeader(name = LAST_EVENT_ID_HEADER, required = false) String lastEventId,
            HttpServletRequest request, HttpServletResponse response) throws IOException {
        String caller = caller(request);
        RunRecord record = client.run(new RunId(runId));
        AgentSession session = openSession(record.sessionId().value(), caller);
        long afterSeq = afterSeq(lastEventId, record.sessionId());
        streams.stream(client, session, record, afterSeq, response);
    }

    /**
     * 取消一次运行；重复取消返回当前状态。
     *
     * @param runId   运行标识
     * @param body    可选的取消请求体，带取消原因
     * @param request 当前请求，用来解析调用者
     * @return 调用返回时的运行状态
     */
    @PostMapping("/runs/{runId}/cancel")
    public CancelResponseBody cancel(@PathVariable("runId") String runId,
            @RequestBody(required = false) CancelRequestBody body, HttpServletRequest request) {
        String caller = caller(request);
        RunRecord record = client.run(new RunId(runId));
        openSession(record.sessionId().value(), caller);
        String reason = body == null || body.reason() == null ? NO_REASON : body.reason();
        RunStatus status = client.cancel(record.runId(), reason);
        return new CancelResponseBody(record.runId().value(), status.name());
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
     * 会话或运行不存在的映射。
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
     * 解析断线续传游标。
     *
     * @param lastEventId 事件标识，为空表示从头读
     * @param sessionId   当前会话
     * @return 只补发顺序号大于它的条目
     */
    private static long afterSeq(String lastEventId, SessionId sessionId) {
        if (lastEventId == null || lastEventId.isBlank()) {
            return 0L;
        }
        int colon = lastEventId.lastIndexOf(':');
        if (colon <= 0 || colon == lastEventId.length() - 1) {
            throw new IllegalArgumentException("Last-Event-ID 的格式应为会话标识:顺序号");
        }
        if (!lastEventId.substring(0, colon).equals(sessionId.value())) {
            throw new IllegalArgumentException("Last-Event-ID 不属于这个会话");
        }
        try {
            long seq = Long.parseLong(lastEventId.substring(colon + 1));
            if (seq < 0) {
                throw new NumberFormatException();
            }
            return seq;
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("Last-Event-ID 的顺序号不合法", exception);
        }
    }

    /**
     * 把受理结果翻译成状态码：首次受理 202，命中幂等键 200。
     *
     * @param handle 运行句柄
     * @return 受理响应
     */
    private static ResponseEntity<AdmissionBody> admission(RunHandle handle) {
        HttpStatus status = handle.duplicate() ? HttpStatus.OK : HttpStatus.ACCEPTED;
        return ResponseEntity.status(status)
                .body(new AdmissionBody(handle.runId().value(), handle.queuePosition(), handle.duplicate()));
    }

    /**
     * 由标识打开已有会话，顺带完成存在性与权限校验。
     *
     * @param id     会话标识
     * @param caller 调用者标识
     * @return 会话
     */
    private AgentSession openSession(String id, String caller) {
        return client.open(SessionSpec.resume(new SessionId(id), caller));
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
     * 把请求体里的繁忙策略翻译成枚举；缺省时为空，表示取智能体的默认值。
     *
     * @param value 请求参数
     * @return 繁忙策略，可能为空
     */
    private static BusyPolicy busyPolicy(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String normalized = value.replace('-', '_').toUpperCase(Locale.ROOT);
        try {
            return BusyPolicy.valueOf(normalized);
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException(BUSY_UNKNOWN + value, exception);
        }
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
     * @param body  请求体
     * @param <T>   请求体类型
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
     * 创建会话的请求体。
     *
     * @param agentKey 会话归属的智能体
     */
    public record CreateSessionBody(String agentKey) {
    }

    /**
     * 会话消息的请求体。
     *
     * @param text 用户输入的文本
     */
    public record MessageBody(String text) {
    }

    /**
     * 一次性运行的请求体。
     *
     * @param agentKey 智能体键
     * @param input    用户输入
     */
    public record StartRunBody(String agentKey, String input) {
    }

    /**
     * 取消运行的请求体。
     *
     * @param reason 取消原因
     */
    public record CancelRequestBody(String reason) {
    }

    /**
     * 会话元数据的响应体。
     *
     * @param sessionId 会话标识
     * @param agentKey  智能体键
     * @param callerRef 调用者标识
     * @param createdAt 创建时间
     */
    public record SessionBody(String sessionId, String agentKey, String callerRef, String createdAt) {

        /**
         * 由会话记录构造响应体。
         *
         * @param record 会话记录
         * @return 响应体
         */
        public static SessionBody of(SessionRecord record) {
            return new SessionBody(record.sessionId().value(), record.agentKey(), record.ownerRef(),
                    record.createdAt().toString());
        }
    }

    /**
     * 一条条目的响应体。
     *
     * @param sessionId 会话标识
     * @param runId     产生它的运行
     * @param seq       顺序号
     * @param turnNo    回合序号
     * @param type      条目类型代码
     * @param payload   条目内容
     */
    public record EntryBody(String sessionId, String runId, long seq, int turnNo, String type,
            EntryPayload payload) {

        /**
         * 由条目构造响应体。
         *
         * @param entry 条目
         * @return 响应体
         */
        public static EntryBody of(Entry entry) {
            return new EntryBody(entry.sessionId().value(), entry.runId().value(), entry.seq(), entry.turnNo(),
                    entry.type().code(), entry.payload());
        }
    }

    /**
     * 受理结果的响应体。
     *
     * @param runId         运行标识
     * @param queuePosition 受理时前面排队的运行数
     * @param duplicate     是否命中幂等键返回了已有的运行
     */
    public record AdmissionBody(String runId, int queuePosition, boolean duplicate) {
    }

    /**
     * 运行状态的响应体。
     *
     * @param runId         运行标识
     * @param sessionId     所属会话
     * @param status        运行状态
     * @param finishCause   结束原因，未结束为空
     * @param turnCount     已执行的回合数
     * @param interruptions 被打断的次数
     * @param usage         累计用量
     * @param createdAt     受理时间
     * @param finishedAt    结束时间，未结束为空
     */
    public record RunBody(String runId, String sessionId, String status, String finishCause, int turnCount,
            int interruptions, UsageBody usage, String createdAt, String finishedAt) {

        /**
         * 由运行记录构造响应体。
         *
         * @param record 运行记录
         * @return 响应体
         */
        public static RunBody of(RunRecord record) {
            String finishCause = record.finishCause() == null ? null : record.finishCause().name();
            String finishedAt = record.finishedAt() == null ? null : record.finishedAt().toString();
            return new RunBody(record.runId().value(), record.sessionId().value(), record.status().name(),
                    finishCause, record.turnCount(), record.interruptions(), UsageBody.of(record.usage()),
                    record.createdAt().toString(), finishedAt);
        }
    }

    /**
     * 用量的响应体。
     *
     * @param inputTokens  输入 token 数
     * @param outputTokens 输出 token 数
     */
    public record UsageBody(int inputTokens, int outputTokens) {

        /**
         * 由用量构造响应体。
         *
         * @param usage 用量
         * @return 响应体
         */
        public static UsageBody of(Usage usage) {
            return new UsageBody(usage.inputTokens(), usage.outputTokens());
        }
    }

    /**
     * 取消运行的响应体。
     *
     * @param runId  运行标识
     * @param status 调用返回时的运行状态
     */
    public record CancelResponseBody(String runId, String status) {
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
