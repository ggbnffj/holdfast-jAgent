package io.github.ggbnffj.holdfast.web.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.architecture.ContractFiles;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ResumeCause;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.web.CallerResolver;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 二期 Web 契约门禁：REST 端点、错误映射与 SSE 帧格式必须与冻结基线兼容。
 *
 * 测试接缝说明：
 * 端点从控制器上的 Spring 注解反射得到；错误映射直接调用控制器的异常处理方法；
 * SSE 帧用固定的代表性事件驱动真实编码器。冻结基线里的条目不能删除或改写，
 * 新增条目必须登记进 compatibility/baseline/increments。显式传入 -Dholdfast.compat.write=true 时写出基线。
 *
 * @author liushuo
 * @date 2026/12/26
 */
class CompatibilityWebContractTest {

    private static final String ENDPOINTS = "endpoints.txt";

    private static final String HTTP_ERRORS = "http-errors.txt";

    private static final String SSE_FRAMES = "sse-frames.txt";

    private static final String AGENT_ENDPOINTS = "io.github.ggbnffj.holdfast.web.internal.AgentEndpoints";

    private static final String OPERATIONS_ENDPOINTS = "io.github.ggbnffj.holdfast.web.internal.OperationsEndpoints";

    private static final SessionId SESSION = new SessionId("s1");

    private static final RunId RUN = new RunId("r1");

    private static final Usage USAGE = new Usage(5, 8);

    private static final Instant INSTANT = Instant.parse("2026-12-01T00:00:00Z");

    @Test
    void endpointsShouldKeepThePhaseTwoBaseline() throws ReflectiveOperationException {
        List<String> current = currentEndpoints();
        assertCompatible(ENDPOINTS, current, "REST 端点");
    }

    @Test
    void httpErrorMappingShouldKeepThePhaseTwoBaseline() throws ReflectiveOperationException {
        List<String> current = currentHttpErrors();
        assertCompatible(HTTP_ERRORS, current, "HTTP 错误映射");
    }

    @Test
    void sseFramesShouldKeepThePhaseTwoBaseline() {
        List<String> current = currentSseFrames();
        Path baseline = ContractFiles.baselineDir().resolve(SSE_FRAMES);
        if (ContractFiles.writeRequested()) {
            ContractFiles.write(baseline, current);
            return;
        }
        ContractFiles.Comparison comparison = ContractFiles.compare(
                ContractFiles.frameBlocks(ContractFiles.lines(baseline)),
                ContractFiles.frameBlocks(current),
                ContractFiles.frameBlocks(ContractFiles.lines(ContractFiles.incrementFile(SSE_FRAMES))));
        assertTrue(comparison.compatible(), () -> "SSE 帧格式与冻结的二期基线不兼容：\n" + comparison.describe());
    }

    @Test
    void everyEventTypeShouldHaveAFrozenSseFrame() {
        if (ContractFiles.writeRequested()) {
            return;
        }
        List<String> current = new ArrayList<>();
        for (String name : eventTypeNames()) {
            current.add("frame " + name);
        }
        Path baseline = ContractFiles.baselineDir().resolve(SSE_FRAMES);
        List<String> baselineFrames = ContractFiles.lines(baseline).stream()
                .filter(line -> line.startsWith("frame ")).toList();
        List<String> incrementFrames = ContractFiles.lines(ContractFiles.incrementFile(SSE_FRAMES)).stream()
                .filter(line -> line.startsWith("frame ")).toList();
        ContractFiles.Comparison comparison = ContractFiles.compare(baselineFrames, current, incrementFrames);
        assertTrue(comparison.compatible(), () -> "SSE 事件类型与冻结的二期基线不兼容：\n" + comparison.describe());
    }

    private static void assertCompatible(String name, List<String> current, String subject) {
        Path baseline = ContractFiles.baselineDir().resolve(name);
        if (ContractFiles.writeRequested()) {
            ContractFiles.write(baseline, current);
            return;
        }
        ContractFiles.Comparison comparison = ContractFiles.compare(ContractFiles.lines(baseline), current,
                ContractFiles.lines(ContractFiles.incrementFile(name)));
        assertTrue(comparison.compatible(), () -> subject + "与冻结的二期基线不兼容：\n" + comparison.describe());
    }

    /**
     * 从控制器注解推导当前全部端点。
     *
     * @return 形如「方法 路径」的行
     * @throws ReflectiveOperationException 找不到控制器类
     */
    private static List<String> currentEndpoints() throws ReflectiveOperationException {
        List<String> lines = new ArrayList<>();
        for (String className : List.of(AGENT_ENDPOINTS, OPERATIONS_ENDPOINTS)) {
            Class<?> type = Class.forName(className);
            RequestMapping baseMapping = type.getAnnotation(RequestMapping.class);
            String base = baseMapping == null ? "" : basePath(baseMapping.value()[0]);
            for (Method method : type.getDeclaredMethods()) {
                GetMapping get = method.getAnnotation(GetMapping.class);
                if (get != null) {
                    addPaths(lines, "GET", base, get.value());
                }
                PostMapping post = method.getAnnotation(PostMapping.class);
                if (post != null) {
                    addPaths(lines, "POST", base, post.value());
                }
            }
        }
        lines.sort(String::compareTo);
        return List.copyOf(new LinkedHashSet<>(lines));
    }

    private static void addPaths(List<String> lines, String method, String base, String[] paths) {
        if (paths.length == 0) {
            lines.add(method + " " + base);
            return;
        }
        for (String path : paths) {
            String full = path.isEmpty() ? base : (path.startsWith("/") ? base + path : base + "/" + path);
            lines.add(method + " " + full);
        }
    }

    private static String basePath(String raw) {
        int colon = raw.indexOf(':');
        int close = raw.lastIndexOf('}');
        return colon >= 0 && close > colon ? raw.substring(colon + 1, close) : raw;
    }

    /**
     * 通过真实控制器异常处理器推导错误状态码与错误体代码。
     *
     * @return 形如「admission-http 原因 status=状态码 code=错误码」与「error-response 处理器 ...」的行
     * @throws ReflectiveOperationException 找不到控制器类
     */
    private static List<String> currentHttpErrors() throws ReflectiveOperationException {
        SseStreams streams = new SseStreams(new ObjectMapper(), Duration.ofSeconds(1), TelemetryEmitter.NONE);
        try {
            AgentClient client = proxy(AgentClient.class);
            CallerResolver callers = request -> "alice";
            AgentEndpoints agent = new AgentEndpoints(client, callers, streams);
            OperationsEndpoints operations = new OperationsEndpoints(client, proxy(OperationsClient.class), callers);
            List<String> lines = new ArrayList<>();
            for (AdmissionRejectedException.Reason reason : AdmissionRejectedException.Reason.values()) {
                AdmissionRejectedException exception = new AdmissionRejectedException(reason, "拒绝");
                ResponseEntity<AgentEndpoints.ErrorBody> first = agent.admissionRejected(exception);
                ResponseEntity<OperationsEndpoints.ErrorBody> second = operations.admissionRejected(exception);
                assertEquals(first.getStatusCode(), second.getStatusCode(), "两个控制器的受理拒绝状态码必须一致：" + reason);
                assertEquals(first.getBody().code(), second.getBody().code(), "两个控制器的受理拒绝错误码必须一致：" + reason);
                lines.add("admission-http " + reason.name() + " status=" + first.getStatusCode().value()
                        + " code=" + first.getBody().code());
            }
            ResponseEntity<AgentEndpoints.ErrorBody> notFound = agent.notFound(new NoSuchElementException("不存在"));
            ResponseEntity<OperationsEndpoints.ErrorBody> notFoundOps = operations
                    .notFound(new NoSuchElementException("不存在"));
            assertEquals(notFound.getStatusCode(), notFoundOps.getStatusCode());
            lines.add("error-response not-found status=" + notFound.getStatusCode().value()
                    + " code=" + notFound.getBody().code());
            ResponseEntity<AgentEndpoints.ErrorBody> invalid = agent.invalidRequest(new IllegalArgumentException("非法"));
            ResponseEntity<OperationsEndpoints.ErrorBody> invalidOps = operations
                    .invalidRequest(new IllegalArgumentException("非法"));
            assertEquals(invalid.getStatusCode(), invalidOps.getStatusCode());
            lines.add("error-response invalid-request status=" + invalid.getStatusCode().value()
                    + " code=" + invalid.getBody().code());
            return lines;
        } finally {
            streams.close();
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("toString")) {
                        return type.getSimpleName() + "Proxy";
                    }
                    if (method.getName().equals("hashCode")) {
                        return System.identityHashCode(proxy);
                    }
                    if (method.getName().equals("equals")) {
                        return proxy == arguments[0];
                    }
                    return null;
                });
    }

    /**
     * 当前 SSE 帧格式：固定代表性事件逐条编码，按行冻结。
     *
     * @return 形如「frame 事件名」、帧行与「end」的行
     */
    private static List<String> currentSseFrames() {
        SseEventEncoder encoder = new SseEventEncoder(new ObjectMapper());
        List<String> lines = new ArrayList<>();
        for (AgentEvent event : representativeEvents()) {
            lines.add("frame " + event.getClass().getSimpleName());
            String frame = encoder.encode(event);
            String[] parts = frame.split("\n", -1);
            int end = parts.length;
            while (end > 0 && parts[end - 1].isEmpty()) {
                end--;
            }
            for (int index = 0; index < end; index++) {
                lines.add(parts[index]);
            }
            lines.add("end");
        }
        return lines;
    }

    private static List<AgentEvent> representativeEvents() {
        RunOutcome completed = new RunOutcome(RUN, SESSION, RunStatus.COMPLETED, FinishCause.GOAL_REACHED, "答", USAGE);
        RunOutcome failed = new RunOutcome(RUN, SESSION, RunStatus.FAILED, FinishCause.CALL_FAILED, "", USAGE);
        RunOutcome cancelled = new RunOutcome(RUN, SESSION, RunStatus.CANCELLED, FinishCause.CANCELLED, "", USAGE);
        List<AgentEvent> events = new ArrayList<>();
        events.add(new AgentEvent.MessageDelta(SESSION, RUN, "你好"));
        events.add(new AgentEvent.RunStarted(SESSION, 3L, RUN));
        events.add(new AgentEvent.RunResuming(SESSION, 4L, RUN, ResumeCause.TAKEOVER));
        events.add(new AgentEvent.RunSuspended(SESSION, RUN, List.of("approval:r1:c1"), INSTANT, "APPROVAL"));
        events.add(new AgentEvent.MessageCompleted(SESSION, 5L, RUN, "答"));
        events.add(new AgentEvent.ApprovalRequested(SESSION, 6L, RUN, "c1", "writeNote", RiskLevel.WRITE, INSTANT));
        events.add(new AgentEvent.ApprovalDecided(SESSION, 7L, RUN, "c1", ApprovalStatus.APPROVED, "bob", "同意",
                INSTANT));
        events.add(new AgentEvent.ToolStarted(SESSION, 8L, RUN, "c1", "writeNote", ToolStatus.RUNNING));
        events.add(new AgentEvent.ToolCompleted(SESSION, 9L, RUN, "c1", "writeNote", ToolStatus.SUCCEEDED));
        events.add(new AgentEvent.RunFinishing(SESSION, RUN, FinishCause.GOAL_REACHED));
        events.add(new AgentEvent.RunCompleted(SESSION, 10L, RUN, completed));
        events.add(new AgentEvent.RunFailed(SESSION, 11L, RUN, failed));
        events.add(new AgentEvent.RunCancelled(SESSION, RUN, cancelled));
        return events;
    }

    private static Set<String> eventTypeNames() {
        Set<String> names = new LinkedHashSet<>();
        collectEventTypes(AgentEvent.class, names);
        return names;
    }

    private static void collectEventTypes(Class<?> type, Set<String> names) {
        Class<?>[] permitted = type.getPermittedSubclasses();
        if (permitted == null) {
            return;
        }
        for (Class<?> candidate : permitted) {
            if (candidate.isInterface()) {
                collectEventTypes(candidate, names);
            } else {
                names.add(candidate.getSimpleName());
            }
        }
    }
}
