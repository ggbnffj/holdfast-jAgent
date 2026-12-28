package io.github.ggbnffj.holdfast.web.gateway;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.web.gateway.backend.E2eFakeModel;
import io.github.ggbnffj.holdfast.web.gateway.backend.GatewayE2eBackend;
import io.github.ggbnffj.holdfast.web.gateway.backend.NoRetryProbe;
import io.github.ggbnffj.holdfast.web.gateway.proxy.GatewayProxyMain;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 端到端：真实 Web 层与真实 Spring Cloud Gateway 之间的流式输出、断线续传与部署约定。
 *
 * 测试接缝说明：后端跑在内嵌 Tomcat 上；网关在独立进程里启动，类路径去掉 Spring MVC，避免网关拒绝
 * 与 Servlet 栈同处一进程。客户端用 JDK 的 HTTP 客户端经网关访问。假模型把回复拆成两段由测试分别放行；
 * 第一段在模型收尾之前到达，就证明代理没有缓冲整段响应。续传用 Last-Event-ID 重连，游标取第一条连接
 * 收到的最后一个持久事件。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@Timeout(120L)
@SpringBootTest(classes = GatewayE2eBackend.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"holdfast.web.enabled=true", "holdfast.web.base-path=/holdfast",
                "holdfast.events.poll-interval=50ms",
                // 同一个测试类路径上同时有 Servlet 栈与网关；后端强制走 Servlet，关掉网关的自动装配
                "spring.autoconfigure.exclude=org.springframework.cloud.gateway.config"
                        + ".GatewayClassPathWarningAutoConfiguration,"
                        + "org.springframework.cloud.gateway.config.GatewayAutoConfiguration"})
class GatewaySseEndToEndTest {

    /** 测试调用者。 */
    private static final String CALLER = "alice";

    /** 幂等键。 */
    private static final String REQUEST_ID = "gateway-e2e-1";

    /** 网关的空闲超时；必须大于模型首字超时并留出余量。 */
    private static final Duration GATEWAY_RESPONSE_TIMEOUT = Duration.ofSeconds(30L);

    /** 等一段事件到达的上限。 */
    private static final Duration WAIT = Duration.ofSeconds(10L);

    /** 网关进程就绪的上限；本机类加载与磁盘较慢，放宽到 120 秒，功能断言不变。 */
    private static final Duration START_TIMEOUT = Duration.ofSeconds(120L);

    /** 端口文件的等待间隔。 */
    private static final long PORT_POLL_MILLIS = 25L;

    /** 网关进程日志最多保留的字符数。 */
    private static final int LOG_LIMIT = 8192;

    /** 类路径过滤：网关进程里不能出现 Spring MVC。 */
    private static final String SPRING_MVC = "spring-webmvc";

    /** 后端端口，由测试框架注入。 */
    @LocalServerPort
    private int backendPort;

    /** 后端上下文里的 JSON 编码器。 */
    @Autowired
    private ObjectMapper json;

    /** 后端上下文里的假模型。 */
    @Autowired
    private E2eFakeModel model;

    /** 不重试探针。 */
    @Autowired
    private NoRetryProbe probe;

    /** 客户端。 */
    private final HttpClient http = HttpClient.newHttpClient();

    /** 网关进程。 */
    private Process gatewayProcess;

    /** 网关端口。 */
    private int gatewayPort;

    /** 网关端口文件。 */
    private Path portFile;

    /**
     * 在独立进程里启动真实网关，转发到随机端口上的后端。
     *
     * @throws Exception 启动失败
     */
    @BeforeEach
    void startGateway() throws Exception {
        portFile = Files.createTempFile("holdfast-gateway-", ".port");
        List<String> command = new ArrayList<>();
        command.add(javaExecutable());
        command.add("-cp");
        command.add(gatewayClasspath());
        command.add("-Dholdfast.e2e.backend=http://127.0.0.1:" + backendPort);
        command.add("-Dholdfast.e2e.port-file=" + portFile.toAbsolutePath());
        command.add("-Dspring.cloud.gateway.httpclient.response-timeout="
                + GATEWAY_RESPONSE_TIMEOUT.toSeconds() + "s");
        command.add(GatewayProxyMain.class.getName());
        ProcessBuilder builder = new ProcessBuilder(command);
        builder.redirectErrorStream(true);
        gatewayProcess = builder.start();
        gatewayPort = awaitPort(gatewayProcess, portFile);
    }

    /**
     * 关闭网关进程并清理端口文件。
     */
    @AfterEach
    void stopGateway() {
        if (gatewayProcess != null) {
            gatewayProcess.destroy();
            try {
                if (!gatewayProcess.waitFor(5L, TimeUnit.SECONDS)) {
                    gatewayProcess.destroyForcibly();
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                gatewayProcess.destroyForcibly();
            }
        }
        if (portFile != null) {
            try {
                Files.deleteIfExists(portFile);
            } catch (IOException ignored) {
                // 临时文件清理失败不影响测试结论。
            }
        }
    }

    @Test
    void shouldStreamIncrementallyAndResumeThroughTheGateway() throws Exception {
        HttpResponse<String> created = postJson("/holdfast/sessions", "{\"agentKey\":\"assistant\"}", null);
        assertThat(created.statusCode()).isEqualTo(201);
        JsonNode session = json.readTree(created.body());
        assertThat(session.get("callerRef").asText()).as("调用者身份应经网关透传").isEqualTo(CALLER);
        String sessionId = session.get("sessionId").asText();

        String message = "{\"text\":\"请分两段回答\"}";
        HttpResponse<String> admitted = postJson("/holdfast/sessions/" + sessionId + "/messages", message, REQUEST_ID);
        assertThat(admitted.statusCode()).isEqualTo(202);
        String runId = json.readTree(admitted.body()).get("runId").asText();

        HttpResponse<String> duplicate = postJson("/holdfast/sessions/" + sessionId + "/messages", message, REQUEST_ID);
        assertThat(duplicate.statusCode()).as("重复受理只由幂等键保护，网关不得自行重试").isEqualTo(200);
        JsonNode duplicateBody = json.readTree(duplicate.body());
        assertThat(duplicateBody.get("duplicate").asBoolean()).isTrue();
        assertThat(duplicateBody.get("runId").asText()).isEqualTo(runId);

        HttpRequest stream = HttpRequest.newBuilder(uri("/holdfast/runs/" + runId + "/events"))
                .header(GatewayE2eBackend.CALLER_HEADER, CALLER)
                .timeout(Duration.ofSeconds(60L))
                .GET().build();
        HttpResponse<InputStream> response = http.send(stream, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("content-type").orElse("")).startsWith("text/event-stream");
        assertThat(response.headers().firstValue("x-accel-buffering").orElse(""))
                .as("SSE 的禁止缓冲响应头应经网关透传").isEqualTo("no");

        String lastEventId;
        SseReader reader = new SseReader(response.body());
        try {
            assertThat(reader.await(line -> line.equals("event: RunStarted"), WAIT))
                    .as("运行开始事件应在模型阻塞时就经网关到达").isTrue();
            model.releaseStart();
            assertThat(reader.await(line -> line.contains(E2eFakeModel.FIRST_SEGMENT), WAIT))
                    .as("第一段文本必须在模型收尾之前经网关到达").isTrue();
            lastEventId = reader.lastId();
            assertThat(lastEventId).as("续传游标应来自持久事件").isNotNull();
        } finally {
            reader.close();
        }
        model.releaseFinish();

        HttpResponse<String> resumed = get("/holdfast/runs/" + runId + "/events", lastEventId);
        assertThat(resumed.statusCode()).isEqualTo(200);
        String body = resumed.body();
        assertThat(body).contains(E2eFakeModel.FIRST_SEGMENT + E2eFakeModel.SECOND_SEGMENT);
        assertThat(body).contains("event: MessageCompleted", "event: RunCompleted");
        assertThat(body).doesNotContain("id: " + lastEventId + "\n");
        assertThat(model.calls()).as("续传不重新调用模型").isEqualTo(1);
    }

    @Test
    void shouldConfigureTheGatewayWithoutRetriesAndWithEnoughIdleRoom() throws Exception {
        HttpResponse<String> response = get("/holdfast-e2e/routes", null);
        assertThat(response.statusCode()).isEqualTo(200);
        JsonNode routes = json.readTree(response.body());
        List<String> filters = new ArrayList<>();
        routes.get("filters").forEach(filter -> filters.add(filter.asText()));
        assertThat(filters).as("受理接口的自动重试只能由幂等键保护，网关路由不得带重试过滤器")
                .noneMatch(filter -> filter.contains("Retry"));

        assertThat(probe.calls()).isZero();
        HttpResponse<String> firstProbe = get("/holdfast/no-retry-probe", null);
        assertThat(firstProbe.statusCode()).as("网关不得自动重试上游请求").isEqualTo(503);
        HttpResponse<String> secondProbe = get("/holdfast/no-retry-probe", null);
        assertThat(secondProbe.statusCode()).isEqualTo(200);
        assertThat(probe.calls()).as("每次客户端请求只转给后端一次").isEqualTo(2);

        long idleMillis = routes.get("idleTimeoutMillis").asLong();
        assertThat(idleMillis).isEqualTo(GATEWAY_RESPONSE_TIMEOUT.toMillis());
        Duration longestSilence = GatewayE2eBackend.MODEL_FIRST_TOKEN_TIMEOUT
                .compareTo(GatewayE2eBackend.MODEL_IDLE_TIMEOUT) >= 0
                ? GatewayE2eBackend.MODEL_FIRST_TOKEN_TIMEOUT
                : GatewayE2eBackend.MODEL_IDLE_TIMEOUT;
        assertThat(Duration.ofMillis(idleMillis))
                .as("网关空闲超时必须大于内核能容忍的最长静默并留出余量")
                .isGreaterThan(longestSilence.plus(GatewayE2eBackend.GATEWAY_TIMEOUT_MARGIN));
    }

    /**
     * 经网关发一个 JSON POST。
     *
     * @param path      路径
     * @param body      请求体
     * @param requestId 幂等键，不带时为空
     * @return 响应
     * @throws Exception 发送失败
     */
    private HttpResponse<String> postJson(String path, String body, String requestId) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri(path))
                .header("Content-Type", "application/json")
                .header(GatewayE2eBackend.CALLER_HEADER, CALLER)
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (requestId != null) {
            builder.header("Idempotency-Key", requestId);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    /**
     * 经网关发一个 GET。
     *
     * @param path        路径
     * @param lastEventId 续传游标，不带时为空
     * @return 响应
     * @throws Exception 发送失败
     */
    private HttpResponse<String> get(String path, String lastEventId) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri(path))
                .header(GatewayE2eBackend.CALLER_HEADER, CALLER)
                .timeout(Duration.ofSeconds(60L))
                .GET();
        if (lastEventId != null) {
            builder.header("Last-Event-ID", lastEventId);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    /**
     * 拼出经网关访问的地址。
     *
     * @param path 路径
     * @return 地址
     */
    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + gatewayPort + path);
    }

    /**
     * 等网关进程把端口写进文件。
     *
     * @param process  网关进程
     * @param portFile 端口文件
     * @return 网关端口
     * @throws Exception 进程提前结束或超时
     */
    private static int awaitPort(Process process, Path portFile) throws Exception {
        StringBuilder log = new StringBuilder();
        Thread pump = new Thread(() -> {
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    synchronized (log) {
                        if (log.length() < LOG_LIMIT) {
                            log.append(line).append('\n');
                        }
                    }
                }
            } catch (IOException ignored) {
                // 进程被关闭时读取结束。
            }
        }, "gateway-process-output");
        pump.setDaemon(true);
        pump.start();
        long deadline = System.nanoTime() + START_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            if (!process.isAlive()) {
                throw new IllegalStateException("网关进程提前结束，退出码 " + process.exitValue()
                        + "：\n" + snapshot(log));
            }
            try {
                String text = Files.readString(portFile, StandardCharsets.UTF_8).trim();
                if (!text.isEmpty()) {
                    return Integer.parseInt(text);
                }
            } catch (IOException | NumberFormatException ignored) {
                // 端口文件可能正被写入，下一轮再读。
            }
            Thread.sleep(PORT_POLL_MILLIS);
        }
        throw new IllegalStateException("网关进程未在时限内就绪：\n" + snapshot(log));
    }

    /**
     * 取一份进程日志快照。
     *
     * @param log 日志
     * @return 日志文本
     */
    private static String snapshot(StringBuilder log) {
        synchronized (log) {
            return log.toString();
        }
    }

    /**
     * 网关子进程的类路径：复用测试类路径，但去掉 Spring MVC，避免网关拒绝启动。
     *
     * @return 类路径
     */
    private static String gatewayClasspath() {
        String separator = System.getProperty("path.separator");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        return Arrays.stream(classpath.split(Pattern.quote(separator)))
                .filter(entry -> !entry.toLowerCase(Locale.ROOT).contains(SPRING_MVC))
                .collect(Collectors.joining(separator));
    }

    /**
     * 当前 JDK 的 java 可执行文件。
     *
     * @return 可执行文件路径
     */
    private static String javaExecutable() {
        String name = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win")
                ? "java.exe" : "java";
        return Path.of(System.getProperty("java.home"), "bin", name).toString();
    }

    /**
     * 后台读一行 SSE 的读取器：把行放进队列，测试带超时地等待某一行出现。
     */
    private static final class SseReader implements AutoCloseable {

        /** 流结束的记号。 */
        private static final String END = new String("sse-end");

        /** 读到的行。 */
        private final BlockingQueue<String> lines = new LinkedBlockingQueue<>();

        /** 响应体。 */
        private final InputStream input;

        /** 读取线程。 */
        private final Thread thread;

        /** 最近一次看到的持久事件 id。 */
        private volatile String lastId;

        /**
         * 开始后台读取。
         *
         * @param input 响应体
         */
        SseReader(InputStream input) {
            this.input = input;
            this.thread = new Thread(this::read, "gateway-sse-reader");
            this.thread.setDaemon(true);
            this.thread.start();
        }

        /**
         * 逐行读取直到流结束。
         */
        private void read() {
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.startsWith("id: ")) {
                        lastId = line.substring("id: ".length());
                    }
                    lines.offer(line);
                }
            } catch (IOException ignored) {
                // 客户端主动断开时读线程会以异常结束，测试不再需要后续行。
            } finally {
                lines.offer(END);
            }
        }

        /**
         * 等一行满足条件。
         *
         * @param predicate 条件
         * @param timeout   最长等待时间
         * @return 在时限内等到时为 true
         * @throws InterruptedException 等待被中断
         */
        boolean await(Predicate<String> predicate, Duration timeout) throws InterruptedException {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0L) {
                    return false;
                }
                String line = lines.poll(remaining, TimeUnit.NANOSECONDS);
                if (line == null || line == END) {
                    return false;
                }
                if (predicate.test(line)) {
                    return true;
                }
            }
        }

        /**
         * 最近一次看到的持久事件 id。
         *
         * @return 事件 id，没有时为空
         */
        String lastId() {
            return lastId;
        }

        /**
         * 断开连接。
         */
        @Override
        public void close() {
            try {
                input.close();
            } catch (IOException ignored) {
                // 断开时的异常不影响测试结论。
            }
            thread.interrupt();
        }
    }
}
