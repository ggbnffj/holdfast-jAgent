package io.github.ggbnffj.holdfast.store.jdbc.soak;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.governance.DefaultApprovalPolicy;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.internal.runtime.OperationsFacade;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcQuotaStore;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcReplayReportStore;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStores;
import io.github.ggbnffj.holdfast.store.jdbc.internal.DriverManagerDataSource;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 长稳场景的实例进程入口：装配真实内核、JDBC 存储、配额与回放报告存储，并暴露本机控制端口供驱动调用。
 *
 * 职责说明：
 * 一个进程就是一个候选实例：真实执行器与巡检线程消费同一隔离库里的运行，模型是确定性的本地替身，
 * 写工具把合成备注落到隔离业务表。控制端口只做门面调用的薄翻译，不是公开管理接口，只监听本机回环地址。
 *
 * 约束说明：
 * 只连接传入的数据库地址（驱动给出的本机故障代理），只使用传入的隔离表前缀；错误响应只返回异常类别与
 * SQL 状态，不返回消息正文、输入内容或凭据。
 *
 * @author liushuo
 * @date 2026/12/27
 */
final class SoakInstanceMain {

    /** 模型上下文窗口 token 数。 */
    private static final int CONTEXT_WINDOW_TOKENS = 16_000;

    /** 配额默认限额里运行次数上限，足够大以免误拒。 */
    private static final int QUOTA_MAX_RUNS = 1_000_000;

    /** 配额默认限额里 token 上限。 */
    private static final long QUOTA_MAX_TOKENS = 1_000_000_000L;

    /** 配额默认并发上限。 */
    private static final int QUOTA_MAX_CONCURRENCY = 32;

    /** 配额估算 token 数。 */
    private static final long QUOTA_ESTIMATE_TOKENS = 100L;

    /** 配额历史保留期。 */
    private static final Duration QUOTA_RETENTION = Duration.ofDays(90L);

    /** 控制端口并发处理线程数。 */
    private static final int HTTP_THREADS = 32;

    /** 建连瞬时失败时的尝试次数。 */
    private static final int CONNECTION_ATTEMPTS = 3;

    /** 建连重试间隔毫秒数。 */
    private static final long CONNECTION_RETRY_MILLIS = 100L;

    /** 实例标识。 */
    private final String instance;

    /** JSON 编解码器。 */
    private final SimpleJsonCodec codec = new SimpleJsonCodec();

    /** 计数。 */
    private final SoakMetrics metrics;

    /** 模型替身。 */
    private final SoakModel model;

    /** 内核。 */
    private final Kernel kernel;

    /** 操作门面。 */
    private final OperationsClient operations;

    /** 停机闩。 */
    private final CountDownLatch shutdownLatch = new CountDownLatch(1);

    /** 控制服务。 */
    private HttpServer server;

    /** 控制服务线程池。 */
    private ThreadPoolExecutor httpExecutor;

    /**
     * 用实例标识、计数、模型与内核构造。
     *
     * @param instance   实例标识
     * @param metrics    计数
     * @param model      模型替身
     * @param kernel     内核
     * @param operations 操作门面
     */
    private SoakInstanceMain(String instance, SoakMetrics metrics, SoakModel model, Kernel kernel,
            OperationsClient operations) {
        this.instance = instance;
        this.metrics = metrics;
        this.model = model;
        this.kernel = kernel;
        this.operations = operations;
    }

    /**
     * 实例进程入口。
     *
     * @param args 键值对参数
     * @throws Exception 启动或等待失败
     */
    public static void main(String[] args) throws Exception {
        Map<String, String> options = parseArgs(args);
        String instance = required(options, "instance");
        String url = required(options, "url");
        String user = required(options, "user");
        String password = options.getOrDefault("password", "");
        String prefix = required(options, "prefix");
        Path portFile = Path.of(required(options, "portFile"));
        long leaseMillis = longValue(options, "leaseMs", 6000L);
        long heartbeatMillis = longValue(options, "heartbeatMs", 1500L);
        long scanMillis = longValue(options, "scanMs", 1000L);
        long approvalTimeoutMillis = longValue(options, "approvalTimeoutMs", 120_000L);
        long temporaryTtlMillis = longValue(options, "temporaryTtlMs", 15_000L);
        long expiryScanMillis = longValue(options, "expiryScanMs", 2000L);
        int maxConcurrentRuns = (int) longValue(options, "maxConcurrentRuns", 8L);
        long slowMillis = longValue(options, "slowMs", 1500L);
        SoakMetrics metrics = new SoakMetrics(instance);
        SoakModel model = new SoakModel(metrics, slowMillis);
        DataSource dataSource = countingDataSource(new DriverManagerDataSource(url, user, password), metrics);
        ExecutionStore store = JdbcStores.create(dataSource, new SimpleJsonCodec(),
                new JdbcStoreConfig(prefix, true));
        JdbcQuotaStore quotaStore = new JdbcQuotaStore(dataSource, prefix);
        JdbcReplayReportStore replayStore = new JdbcReplayReportStore(dataSource, prefix, new SimpleJsonCodec());
        QuotaPolicy quotaPolicy = new QuotaPolicy(true, Duration.ofDays(1L), QUOTA_MAX_RUNS, QUOTA_MAX_TOKENS,
                QUOTA_MAX_CONCURRENCY, QUOTA_ESTIMATE_TOKENS, QUOTA_RETENTION, false,
                Duration.ofMillis(temporaryTtlMillis), Duration.ofMillis(expiryScanMillis));
        ModelChannelConfig channelConfig = new ModelChannelConfig(SoakScenario.CHANNEL, SoakScenario.MODEL_NAME,
                null, null, null, CONTEXT_WINDOW_TOKENS, ModelChannelConfig.charBudget(CONTEXT_WINDOW_TOKENS),
                ModelChannelConfig.CURRENT_PROJECTION_STRATEGY_VERSION);
        SoakTools tools = new SoakTools(dataSource, prefix, metrics);
        Kernel kernel = Kernel.builder()
                .executionStore(store)
                .jsonCodec(new SimpleJsonCodec())
                .clock(new SystemClock())
                .maxConcurrentRuns(maxConcurrentRuns)
                .leaseTtl(Duration.ofMillis(leaseMillis))
                .leaseRenewInterval(Duration.ofMillis(heartbeatMillis))
                .progressPersistInterval(Duration.ZERO)
                .cancelGrace(Duration.ofMillis(1500L))
                .scanInterval(Duration.ofMillis(scanMillis))
                .recoveryEnabled(true)
                .restartLimit(5)
                .toolTimeout(Duration.ofSeconds(20L))
                .modelFirstTokenTimeout(Duration.ofSeconds(10L))
                .modelIdleTimeout(Duration.ofSeconds(10L))
                .modelTotalTimeout(Duration.ofSeconds(30L))
                .approvalTimeout(Duration.ofMillis(approvalTimeoutMillis))
                .replayRetention(Duration.ofDays(30L))
                .quota(quotaPolicy, quotaStore)
                .replayReportStore(replayStore)
                .admissionPermissionPolicy((caller, agentKey, sessionId) -> !SoakScenario.INTRUDER.equals(caller))
                .approvalPolicy(new DefaultApprovalPolicy(store))
                .channelConfig(channelConfig)
                .modelChannelFactory(config -> Optional.of(model))
                .model(SoakScenario.CHANNEL, model)
                .agent(SoakScenario.definition())
                .tools(tools)
                .build();
        OperationsClient operations = new OperationsFacade(kernel);
        SoakInstanceMain main = new SoakInstanceMain(instance, metrics, model, kernel, operations);
        main.serve(portFile);
    }

    /**
     * 启动控制端口，写端口文件后等待停机信号，随后释放资源。
     *
     * @param portFile 端口文件
     * @throws Exception 启动或等待失败
     */
    private void serve(Path portFile) throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        AtomicInteger counter = new AtomicInteger();
        httpExecutor = new ThreadPoolExecutor(4, HTTP_THREADS, 60L, TimeUnit.SECONDS, new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread thread = new Thread(runnable, "soak-http-" + instance + "-" + counter.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                });
        server.setExecutor(httpExecutor);
        server.start();
        Files.writeString(portFile, String.valueOf(server.getAddress().getPort()), StandardCharsets.UTF_8);
        try {
            shutdownLatch.await();
        } finally {
            model.shutdown();
            kernel.shutdown();
            server.stop(0);
            httpExecutor.shutdownNow();
        }
        System.exit(0);
    }

    /**
     * 处理一个控制请求。
     *
     * @param exchange 请求与响应
     * @throws IOException 写出失败
     */
    private void handle(HttpExchange exchange) throws IOException {
        metrics.controlRequested();
        String path = exchange.getRequestURI().getPath();
        boolean shutdown = "/shutdown".equals(path);
        Map<String, Object> response;
        try {
            response = dispatch(path, exchange);
        } catch (Throwable failure) {
            Map<String, Object> error = errorInfo(failure);
            metrics.error(String.valueOf(error.get("error")));
            response = error;
        }
        respond(exchange, response);
        if (shutdown) {
            shutdownLatch.countDown();
        }
    }

    /**
     * 按路径分发控制请求。
     *
     * @param path     路径
     * @param exchange 请求
     * @return 响应体
     * @throws IOException 读请求体失败
     */
    private Map<String, Object> dispatch(String path, HttpExchange exchange) throws IOException {
        if ("/health".equals(path)) {
            Map<String, Object> response = ok();
            response.put("instance", instance);
            response.put("pid", ProcessHandle.current().pid());
            return response;
        }
        if ("/metrics".equals(path)) {
            Map<String, Object> response = ok();
            response.putAll(metrics.snapshot());
            return response;
        }
        if ("/shutdown".equals(path)) {
            return ok();
        }
        Map<String, Object> request = readBody(exchange);
        if ("/submit".equals(path)) {
            return submit(request);
        }
        if ("/cancel".equals(path)) {
            return cancel(request);
        }
        if ("/status".equals(path)) {
            return status(request);
        }
        if ("/approvals".equals(path)) {
            return approvals(request);
        }
        if ("/decide".equals(path)) {
            return decide(request);
        }
        if ("/reconciliations".equals(path)) {
            return reconciliations(request);
        }
        if ("/reconcile".equals(path)) {
            return reconcile(request);
        }
        if ("/replay".equals(path)) {
            return replay(request);
        }
        if ("/read-session".equals(path)) {
            return readSession(request);
        }
        if ("/read-run".equals(path)) {
            return readRun(request);
        }
        return error("NOT_FOUND");
    }

    /**
     * 受理一次合成运行。
     *
     * @param request 请求
     * @return 响应
     */
    private Map<String, Object> submit(Map<String, Object> request) {
        String caller = requiredText(request, "caller");
        String scope = requiredText(request, "scope");
        String input = requiredText(request, "input");
        String requestId = optionalText(request, "requestId");
        RunHandle handle = kernel.start(io.github.ggbnffj.holdfast.RunSpec.builder()
                .agent(SoakScenario.AGENT_KEY)
                .caller(caller)
                .input(input)
                .requestId(requestId == null || requestId.isBlank() ? null : requestId)
                .scopeRef(scope)
                .build());
        RunRecord record = kernel.run(handle.runId());
        Map<String, Object> response = ok();
        response.put("runId", handle.runId().value());
        response.put("sessionId", record.sessionId().value());
        response.put("duplicate", handle.duplicate());
        response.put("queuePosition", handle.queuePosition());
        return response;
    }

    /**
     * 取消一次运行。
     *
     * @param request 请求
     * @return 响应
     */
    private Map<String, Object> cancel(Map<String, Object> request) {
        String runId = requiredText(request, "runId");
        String reason = optionalText(request, "reason");
        RunStatus status = kernel.cancel(new RunId(runId), reason == null ? "" : reason);
        Map<String, Object> response = ok();
        response.put("status", status.name());
        return response;
    }

    /**
     * 查看运行状态与计数。
     *
     * @param request 请求
     * @return 响应
     */
    private Map<String, Object> status(Map<String, Object> request) {
        RunRecord record = kernel.run(new RunId(requiredText(request, "runId")));
        Map<String, Object> response = ok();
        response.put("runId", record.runId().value());
        response.put("sessionId", record.sessionId().value());
        response.put("status", record.status().name());
        response.put("finishCause", record.finishCause() == null ? null : record.finishCause().name());
        response.put("turnCount", record.turnCount());
        response.put("interruptions", record.interruptions());
        response.put("inputTokens", record.usage().inputTokens());
        response.put("outputTokens", record.usage().outputTokens());
        response.put("quotaBinding", record.quotaBinding().name());
        response.put("scopeRef", record.scopeRef());
        return response;
    }

    /**
     * 按作用域列出审批，只返回标识与状态。
     *
     * @param request 请求
     * @return 响应
     */
    private Map<String, Object> approvals(Map<String, Object> request) {
        String scope = requiredText(request, "scope");
        String statusText = optionalText(request, "status");
        ApprovalStatus status = statusText == null || statusText.isBlank() ? null
                : ApprovalStatus.valueOf(statusText.toUpperCase(Locale.ROOT));
        OperationsClient.ApprovalPage page = operations.approvals(scope, status, null, null, null, null, 200);
        List<Map<String, Object>> items = new ArrayList<>();
        for (ApprovalRecord record : page.items()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("runId", record.runId().value());
            item.put("callId", record.callId());
            item.put("toolName", record.toolName());
            item.put("riskLevel", record.riskLevel().name());
            item.put("status", record.status());
            item.put("scopeRef", record.scopeRef());
            items.add(item);
        }
        Map<String, Object> response = ok();
        response.put("items", items);
        response.put("nextCursor", page.nextCursor());
        return response;
    }

    /**
     * 裁决一次审批。
     *
     * @param request 请求
     * @return 响应
     */
    private Map<String, Object> decide(Map<String, Object> request) {
        RunId runId = new RunId(requiredText(request, "runId"));
        String callId = requiredText(request, "callId");
        String approver = requiredText(request, "approver");
        ApprovalStatus decision = ApprovalStatus.valueOf(requiredText(request, "decision").toUpperCase(Locale.ROOT));
        OperationsClient.ApprovalDecision result = operations.decideApproval(runId, callId, approver, decision,
                optionalText(request, "reason"));
        Map<String, Object> response = ok();
        response.put("outcome", result.outcome().name());
        response.put("status", result.approval() == null ? null : result.approval().status());
        return response;
    }

    /**
     * 按作用域列出待对账运行。
     *
     * @param request 请求
     * @return 响应
     */
    private Map<String, Object> reconciliations(Map<String, Object> request) {
        String scope = requiredText(request, "scope");
        OperationsClient.ReconciliationPage page = operations.reconciliations(scope, null, null, null, 100);
        List<Map<String, Object>> items = new ArrayList<>();
        for (OperationsClient.ReconciliationView view : page.items()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("runId", view.run().runId().value());
            item.put("status", view.run().status().name());
            item.put("finishCause", view.run().finishCause() == null ? null : view.run().finishCause().name());
            List<Map<String, Object>> calls = new ArrayList<>();
            for (OperationsClient.ReconciliationCall call : view.calls()) {
                Map<String, Object> callMap = new LinkedHashMap<>();
                callMap.put("callId", call.callId());
                callMap.put("toolName", call.toolName());
                callMap.put("idempotencyKey", call.idempotencyKey());
                callMap.put("riskLevel", call.riskLevel().name());
                calls.add(callMap);
            }
            item.put("calls", calls);
            items.add(item);
        }
        Map<String, Object> response = ok();
        response.put("items", items);
        response.put("nextCursor", page.nextCursor());
        return response;
    }

    /**
     * 提交一次人工对账裁决。
     *
     * @param request 请求
     * @return 响应
     */
    private Map<String, Object> reconcile(Map<String, Object> request) {
        RunId runId = new RunId(requiredText(request, "runId"));
        String callId = requiredText(request, "callId");
        String decidedBy = requiredText(request, "decidedBy");
        ReconciliationDecision decision = ReconciliationDecision.valueOf(
                requiredText(request, "decision").toUpperCase(Locale.ROOT));
        OperationsClient.ReconciliationResult result = operations.reconcile(runId, callId, decidedBy, decision,
                optionalText(request, "reason"));
        Map<String, Object> response = ok();
        response.put("outcome", result.outcome().name());
        response.put("successorRunId", result.successorRunId() == null ? null : result.successorRunId().value());
        return response;
    }

    /**
     * 对一次已结束运行执行回放，只返回报告摘要。
     *
     * @param request 请求
     * @return 响应
     */
    private Map<String, Object> replay(Map<String, Object> request) {
        RunId runId = new RunId(requiredText(request, "runId"));
        ReplayMode mode = ReplayMode.valueOf(requiredText(request, "mode").toUpperCase(Locale.ROOT));
        String scope = optionalText(request, "scope");
        String idempotencyKey = optionalText(request, "idempotencyKey");
        RunRecord original = kernel.run(runId);
        if (scope != null && !scope.isBlank() && !scope.equals(original.scopeRef())) {
            return error("SCOPE_MISMATCH");
        }
        ReplayReport report = operations.replay(runId, mode, scope, idempotencyKey);
        Map<String, Object> response = ok();
        response.put("replayRunId", report.replayRunId() == null ? null : report.replayRunId().value());
        response.put("replaySessionId", report.replaySessionId() == null ? null : report.replaySessionId().value());
        response.put("mode", report.mode().name());
        response.put("status", report.status().name());
        response.put("finishCause", report.finishCause().name());
        response.put("completed", report.completed());
        response.put("entriesMatch", report.entriesMatch());
        response.put("configHashMatched", report.configHashMatched());
        response.put("skillHashMatched", report.skillHashMatched());
        response.put("toolCalls", report.toolCalls().size());
        response.put("entryDifferences", report.entryDifferences().size());
        response.put("limitations", report.limitations());
        response.put("failureReason", report.failureReason());
        return response;
    }

    /**
     * 以指定调用者打开会话并读取条目，用于验证越权读取被宿主权限策略拒绝。
     *
     * @param request 请求
     * @return 响应
     */
    private Map<String, Object> readSession(Map<String, Object> request) {
        String sessionId = requiredText(request, "sessionId");
        String caller = requiredText(request, "caller");
        AgentSession session = kernel.open(SessionSpec.resume(new SessionId(sessionId), caller));
        List<Entry> entries = session.entries(0L);
        Set<String> types = new LinkedHashSet<>();
        for (Entry entry : entries) {
            types.add(entry.type().code());
        }
        Map<String, Object> response = ok();
        response.put("sessionId", sessionId);
        response.put("entryCount", entries.size());
        response.put("entryTypes", new ArrayList<>(types));
        return response;
    }

    /**
     * 以指定调用者查看运行及其会话，用于验证越权读取被拒绝。
     *
     * @param request 请求
     * @return 响应
     */
    private Map<String, Object> readRun(Map<String, Object> request) {
        RunRecord record = kernel.run(new RunId(requiredText(request, "runId")));
        String caller = requiredText(request, "caller");
        kernel.open(SessionSpec.resume(record.sessionId(), caller));
        Map<String, Object> response = ok();
        response.put("runId", record.runId().value());
        response.put("status", record.status().name());
        return response;
    }

    /**
     * 读请求体并解析成映射；空体返回空映射。
     *
     * @param exchange 请求
     * @return 请求映射
     * @throws IOException 读取失败
     */
    private Map<String, Object> readBody(HttpExchange exchange) throws IOException {
        byte[] body = exchange.getRequestBody().readAllBytes();
        if (body.length == 0) {
            return new LinkedHashMap<>();
        }
        return codec.decode(new String(body, StandardCharsets.UTF_8), Map.class);
    }

    /**
     * 写出 JSON 响应。
     *
     * @param exchange 请求与响应
     * @param body     响应映射
     * @throws IOException 写出失败
     */
    private void respond(HttpExchange exchange, Map<String, Object> body) throws IOException {
        byte[] bytes = codec.encode(body).getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(bytes);
        } finally {
            exchange.close();
        }
    }

    /**
     * 把异常翻译成脱敏错误映射：只有类别、SQL 状态与厂商码，不含消息正文。
     *
     * @param failure 异常
     * @return 错误映射
     */
    private static Map<String, Object> errorInfo(Throwable failure) {
        Throwable cursor = failure;
        SQLException sql = null;
        while (cursor != null && sql == null) {
            if (cursor instanceof SQLException exception) {
                sql = exception;
            }
            cursor = cursor.getCause();
        }
        if (failure instanceof AdmissionRejectedException rejected) {
            return error("REJECTED:" + rejected.reason().name());
        }
        if (sql != null) {
            Map<String, Object> error = error("STORAGE:" + (sql.getSQLState() == null
                    ? sql.getClass().getSimpleName() : sql.getSQLState()));
            error.put("sqlState", sql.getSQLState());
            error.put("vendorCode", sql.getErrorCode());
            return error;
        }
        if (failure instanceof StorageException) {
            return error("STORAGE");
        }
        if (failure instanceof IllegalArgumentException) {
            return error("INVALID_ARGUMENT");
        }
        if (failure instanceof NoSuchElementException) {
            return error("NOT_FOUND");
        }
        return error("RUNTIME:" + failure.getClass().getSimpleName());
    }

    /**
     * 成功响应。
     *
     * @return 响应映射
     */
    private static Map<String, Object> ok() {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("ok", Boolean.TRUE);
        return map;
    }

    /**
     * 失败响应。
     *
     * @param category 脱敏类别
     * @return 响应映射
     */
    private static Map<String, Object> error(String category) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("ok", Boolean.FALSE);
        map.put("error", category);
        return map;
    }

    /**
     * 包装数据源，把建连时抛出的存储异常按 SQL 状态计入脱敏计数，便于存储故障现场核对。
     *
     * @param delegate 真实数据源
     * @param metrics  计数
     * @return 包装后的数据源
     */
    private static DataSource countingDataSource(DataSource delegate, SoakMetrics metrics) {
        return (DataSource) java.lang.reflect.Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class}, (proxy, method, arguments) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        if ("equals".equals(method.getName())) {
                            return proxy == arguments[0];
                        }
                        if ("hashCode".equals(method.getName())) {
                            return System.identityHashCode(proxy);
                        }
                        return "SoakDataSource(" + delegate + ")";
                    }
                    return invokeWithRetry(delegate, method, arguments, metrics);
                });
    }

    /**
     * 调用数据源方法；建连遇到存储异常时短暂重试，并把脱敏错误类别计入指标。
     *
     * @param delegate  真实数据源
     * @param method    方法
     * @param arguments 参数
     * @param metrics   计数
     * @return 返回值
     * @throws Throwable 原始异常或重试耗尽后的异常
     */
    private static Object invokeWithRetry(DataSource delegate, java.lang.reflect.Method method, Object[] arguments,
            SoakMetrics metrics) throws Throwable {
        int attempts = "getConnection".equals(method.getName()) ? CONNECTION_ATTEMPTS : 1;
        Throwable last = null;
        for (int attempt = 0; attempt < attempts; attempt++) {
            try {
                return method.invoke(delegate, arguments);
            } catch (java.lang.reflect.InvocationTargetException failure) {
                last = failure.getCause();
                if (last instanceof SQLException sql) {
                    metrics.error("STORAGE:" + (sql.getSQLState() == null
                            ? sql.getClass().getSimpleName() : sql.getSQLState()));
                }
                if (attempt + 1 < attempts) {
                    try {
                        Thread.sleep(CONNECTION_RETRY_MILLIS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw last;
                    }
                }
            }
        }
        throw last;
    }

    /**
     * 解析命令行键值对。
     *
     * @param args 参数
     * @return 映射
     */
    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> map = new HashMap<>();
        for (String arg : args) {
            int at = arg.indexOf('=');
            if (at > 0) {
                map.put(arg.substring(0, at), arg.substring(at + 1));
            }
        }
        return map;
    }

    /**
     * 取必填参数。
     *
     * @param options 参数映射
     * @param key     键
     * @return 值
     */
    private static String required(Map<String, String> options, String key) {
        String value = options.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("缺少参数：" + key);
        }
        return value;
    }

    /**
     * 取长整数参数。
     *
     * @param options  参数映射
     * @param key      键
     * @param fallback 默认值
     * @return 值
     */
    private static long longValue(Map<String, String> options, String key, long fallback) {
        String value = options.get(key);
        return value == null || value.isBlank() ? fallback : Long.parseLong(value);
    }

    /**
     * 取请求里的必填文本。
     *
     * @param request 请求映射
     * @param key     键
     * @return 文本
     */
    private static String requiredText(Map<String, Object> request, String key) {
        String value = optionalText(request, key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("缺少字段：" + key);
        }
        return value;
    }

    /**
     * 取请求里的可选文本。
     *
     * @param request 请求映射
     * @param key     键
     * @return 文本，缺失或不是字符串时为空
     */
    private static String optionalText(Map<String, Object> request, String key) {
        Object value = request.get(key);
        return value instanceof String text ? text : null;
    }
}
