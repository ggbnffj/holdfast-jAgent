package io.github.ggbnffj.holdfast.samples.muse;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.samples.muse.persistence.MuseNote;
import io.github.ggbnffj.holdfast.samples.muse.persistence.MuseNoteMapper;
import io.github.ggbnffj.holdfast.samples.muse.support.FakeModelServer;
import io.github.ggbnffj.holdfast.samples.muse.support.GatewayProcess;
import io.github.ggbnffj.holdfast.samples.muse.support.NacosConfigClient;
import io.github.ggbnffj.holdfast.samples.muse.support.SseReader;
import io.github.ggbnffj.holdfast.samples.muse.transaction.HostAdmissionService;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.ConfigurableEnvironment;

import javax.sql.DataSource;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MUSE 技术栈的试行接入验证：外部配置、Druid 与 MyBatis-Plus、Sa-Token 调用者、宿主事务、网关流式输出。
 *
 * 测试接缝说明：
 * 配置先发布到真实 Nacos，再启动宿主；数据源是 Druid，宿主表与 holdfast 表在同一个 MySQL 库里共存；
 * Spring Cloud Gateway 独立进程前置，宿主是 Servlet 应用。假模型把回复拆成两段，用来确认网关没有缓冲。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@Timeout(180)
class MusePilotIntegrationTest {

    /** 智能体键。 */
    private static final String AGENT = "assistant";

    /** 调用者。 */
    private static final String CALLER = "alice";

    /** Nacos 配置标识。 */
    private static final String DATA_ID = "muse-host-dev.yaml";

    /** Nacos 分组。 */
    private static final String GROUP = "MUSE_SAMPLE";

    /** Sa-Token 的令牌请求头。 */
    private static final String TOKEN_HEADER = "satoken";

    /** 等待一段事件的上限。 */
    private static final Duration WAIT = Duration.ofSeconds(15L);

    /** 宿主事务里写入的内容。 */
    private static final String ROLLBACK_NOTE = "宿主事务内的写入";

    /** Nacos 客户端。 */
    private static NacosConfigClient nacos;

    /** 假模型。 */
    private static FakeModelServer model;

    /** 宿主应用上下文。 */
    private static ConfigurableApplicationContext host;

    /** 网关进程。 */
    private static GatewayProcess gateway;

    /** 宿主端口。 */
    private static int hostPort;

    /** 数据库地址。 */
    private static String mysqlUrl;

    /** 数据库用户。 */
    private static String mysqlUser;

    /** 数据库密码。 */
    private static String mysqlPassword;

    /** 客户端。 */
    private final HttpClient http = HttpClient.newHttpClient();

    /** JSON 解析。 */
    private final ObjectMapper json = new ObjectMapper();

    /**
     * 发布配置、启动宿主与网关。
     *
     * @throws Exception 启动失败
     */
    @BeforeAll
    static void startStack() throws Exception {
        mysqlUrl = System.getProperty("holdfast.test.mysql.url", "");
        Assumptions.assumeTrue(!mysqlUrl.isBlank(), "未配置 holdfast.test.mysql.url，跳过 MUSE 样板");
        mysqlUser = System.getProperty("holdfast.test.mysql.user", "root");
        mysqlPassword = System.getProperty("holdfast.test.mysql.password", "");
        String nacosAddr = System.getProperty("muse.nacos.server-addr", "127.0.0.1:8848");
        nacos = new NacosConfigClient(nacosAddr);
        nacos.awaitReady(Duration.ofSeconds(90L));
        model = FakeModelServer.start();
        resetDatabase();
        nacos.publish(DATA_ID, GROUP, configYaml());
        host = new SpringApplicationBuilder(MuseHostApplication.class)
                .run("--spring.cloud.nacos.config.server-addr=" + nacosAddr,
                        "--server.port=0",
                        "--spring.main.banner-mode=off",
                        "--logging.level.root=warn");
        hostPort = ((WebServerApplicationContext) host).getWebServer().getPort();
        gateway = GatewayProcess.start(hostPort);
    }

    /**
     * 关闭栈并清理 Nacos 配置。
     */
    @AfterAll
    static void stopStack() {
        if (gateway != null) {
            gateway.close();
        }
        if (host != null) {
            host.close();
        }
        if (model != null) {
            model.close();
        }
        if (nacos != null) {
            nacos.deleteQuietly(DATA_ID, GROUP);
        }
    }

    /**
     * 每个用例结束后释放假模型闸门，避免失败用例把后续调用卡住。
     */
    @AfterEach
    void releaseModelGate() {
        if (model != null) {
            model.releaseFirst();
            model.releaseSecond();
        }
    }

    @Test
    void shouldLoadConfigurationFromNacosInsteadOfTheLocalFile() throws Exception {
        ConfigurableEnvironment environment = host.getEnvironment();
        assertThat(environment.getProperty("holdfast.tables-prefix")).isEqualTo("muse");
        assertThat(environment.getProperty("spring.datasource.type"))
                .isEqualTo("com.alibaba.druid.pool.DruidDataSource");

        try (InputStream local = Objects.requireNonNull(
                MusePilotIntegrationTest.class.getResourceAsStream("/application.yml"))) {
            String content = new String(local.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(content).as("宿主本地配置不应包含内核、数据源与鉴权配置")
                    .doesNotContain("holdfast:", "datasource:", "sa-token:", "tables-prefix");
        }
        assertThat(nacos.fetch(DATA_ID, GROUP)).contains("tables-prefix: muse", "spring:", "holdfast:");
    }

    @Test
    void shouldUseDruidAndMyBatisPlusWithPrefixedTables() throws Exception {
        Map<String, DataSource> dataSources = host.getBeansOfType(DataSource.class);
        assertThat(dataSources).as("宿主只提供一个数据源，内核复用它").hasSize(1);
        DataSource dataSource = dataSources.values().iterator().next();
        assertThat(dataSource).isInstanceOf(com.alibaba.druid.pool.DruidDataSource.class);
        assertThat(dataSource).isNotInstanceOf(HikariDataSource.class);

        MuseNoteMapper mapper = host.getBean(MuseNoteMapper.class);
        MuseNote note = new MuseNote("宿主表", LocalDateTime.now());
        mapper.insert(note);
        assertThat(mapper.selectById(note.getId()).getContent()).isEqualTo("宿主表");

        Set<String> tables = tableNames(dataSource);
        assertThat(tables).contains("muse_note", "muse_session", "muse_run", "muse_entry", "muse_tool_call",
                "muse_config_version");
        assertThat(tables).as("holdfast 的表同样使用 muse 前缀").doesNotContain("hfp_session", "session");

        String location = Kernel.class.getProtectionDomain().getCodeSource().getLocation().toString()
                .replace('\\', '/');
        assertThat(location).as("内核应当来自本地仓库安装的制品").contains("holdfast-core").endsWith(".jar");
    }

    @Test
    void shouldCommitAdmissionOutsideTheHostTransaction() throws Exception {
        AgentClient client = host.getBean(AgentClient.class);
        HostAdmissionService service = host.getBean(HostAdmissionService.class);
        MuseNoteMapper mapper = host.getBean(MuseNoteMapper.class);
        AgentSession session = client.open(SessionSpec.of(AGENT, CALLER));
        AtomicReference<RunHandle> handle = new AtomicReference<>();
        AtomicBoolean visible = new AtomicBoolean();

        assertThatThrownBy(() -> service.admitThenRollback(session,
                Message.of("宿主事务测试", "muse-tx-" + System.nanoTime()), handle, visible))
                .isInstanceOf(IllegalStateException.class);
        assertThat(handle.get()).as("受理已经返回句柄").isNotNull();
        assertThat(visible.get()).as("受理返回时运行行已经对独立连接可见").isTrue();

        RunOutcome outcome = handle.get().outcome().toCompletableFuture().get(30L, TimeUnit.SECONDS);
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(client.run(handle.get().runId()).status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(mapper.selectCount(new LambdaQueryWrapper<MuseNote>().eq(MuseNote::getContent, ROLLBACK_NOTE)))
                .as("宿主事务里的写入应当回滚").isEqualTo(0L);
    }

    @Test
    void shouldStreamThroughTheGatewayWithoutBuffering() throws Exception {
        String token = login();
        HttpResponse<String> created = post("/muse/holdfast/sessions", "{\"agentKey\":\"assistant\"}", token, null);
        assertThat(created.statusCode()).isEqualTo(201);
        JsonNode session = json.readTree(created.body());
        assertThat(session.get("callerRef").asText()).as("调用者由 Sa-Token 登录态解析").isEqualTo(CALLER);
        String sessionId = session.get("sessionId").asText();

        model.armGate();
        HttpResponse<String> admitted = post("/muse/holdfast/sessions/" + sessionId + "/messages",
                "{\"text\":\"请分两段回答\"}", token, "muse-gw-" + System.nanoTime());
        assertThat(admitted.statusCode()).isEqualTo(202);
        String runId = json.readTree(admitted.body()).get("runId").asText();

        HttpRequest stream = HttpRequest.newBuilder(uri("/muse/holdfast/runs/" + runId + "/events"))
                .header(TOKEN_HEADER, token)
                .timeout(Duration.ofSeconds(60L))
                .GET().build();
        HttpResponse<InputStream> response = http.send(stream, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("content-type").orElse("")).startsWith("text/event-stream");
        assertThat(response.headers().firstValue("x-accel-buffering").orElse("")).isEqualTo("no");

        SseReader reader = new SseReader(response.body());
        try {
            model.releaseFirst();
            assertThat(reader.await(line -> line.contains(FakeModelServer.FIRST_SEGMENT), WAIT))
                    .as("第一段必须在模型收尾之前经网关到达").isTrue();
            model.releaseSecond();
            assertThat(reader.await(line -> line.contains("event: RunCompleted"), WAIT))
                    .as("经网关应收到运行完成事件").isTrue();
        } finally {
            model.releaseFirst();
            model.releaseSecond();
            reader.close();
        }
    }

    @Test
    void shouldLetTheKernelTimeOutBeforeTheGateway() throws Exception {
        String token = login();
        HttpResponse<String> created = post("/muse/holdfast/sessions", "{\"agentKey\":\"assistant\"}", token, null);
        String sessionId = json.readTree(created.body()).get("sessionId").asText();

        model.armGate();
        HttpResponse<String> admitted = post("/muse/holdfast/sessions/" + sessionId + "/messages",
                "{\"text\":\"让内核先超时\"}", token, "muse-timeout-" + System.nanoTime());
        String runId = json.readTree(admitted.body()).get("runId").asText();

        HttpRequest stream = HttpRequest.newBuilder(uri("/muse/holdfast/runs/" + runId + "/events"))
                .header(TOKEN_HEADER, token)
                .timeout(Duration.ofSeconds(60L))
                .GET().build();
        HttpResponse<InputStream> response = http.send(stream, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.statusCode()).as("网关不应先于内核返回错误").isEqualTo(200);

        SseReader reader = new SseReader(response.body());
        try {
            assertThat(reader.await(line -> line.contains("event: RunFailed"), Duration.ofSeconds(15L)))
                    .as("模型首字超时由内核收尾，早于网关的 30 秒").isTrue();
        } finally {
            model.releaseFirst();
            model.releaseSecond();
            reader.close();
        }
    }

    /**
     * 经网关登录并取令牌。
     *
     * @return Sa-Token 令牌
     * @throws Exception 请求失败
     */
    private String login() throws Exception {
        HttpResponse<String> response = http.send(
                HttpRequest.newBuilder(uri("/muse/login?caller=" + CALLER))
                        .timeout(Duration.ofSeconds(10L))
                        .POST(HttpRequest.BodyPublishers.noBody())
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return json.readTree(response.body()).get("token").asText();
    }

    /**
     * 经网关发一个 JSON POST。
     *
     * @param path      路径
     * @param body      请求体，可为空
     * @param token     Sa-Token 令牌，可为空
     * @param requestId 幂等键，可为空
     * @return 响应
     * @throws Exception 请求失败
     */
    private HttpResponse<String> post(String path, String body, String token, String requestId) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri(path))
                .timeout(Duration.ofSeconds(30L));
        if (token != null) {
            builder.header(TOKEN_HEADER, token);
        }
        if (requestId != null) {
            builder.header("Idempotency-Key", requestId);
        }
        builder.header("Content-Type", "application/json");
        builder.POST(body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body));
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    /**
     * 拼出经网关访问的地址。
     *
     * @param path 路径
     * @return 地址
     */
    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + gateway.port() + path);
    }

    /**
     * 重置宿主与内核的表，再建宿主自己的表。
     *
     * @throws Exception 数据库操作失败
     */
    private static void resetDatabase() throws Exception {
        try (Connection connection = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);
                Statement statement = connection.createStatement()) {
            for (String table : List.of("muse_note", "muse_entry", "muse_run_input", "muse_tool_call", "muse_run",
                    "muse_session", "muse_config_version", "muse_schema_version")) {
                statement.execute("DROP TABLE IF EXISTS " + table);
            }
            statement.execute("CREATE TABLE muse_note (id BIGINT NOT NULL AUTO_INCREMENT, "
                    + "content VARCHAR(255) NOT NULL, created_at DATETIME(6) NOT NULL, PRIMARY KEY (id))");
        }
    }

    /**
     * 读当前库里的表名。
     *
     * @param dataSource 数据源
     * @return 表名集合
     * @throws Exception 数据库操作失败
     */
    private static Set<String> tableNames(DataSource dataSource) throws Exception {
        Set<String> names = new LinkedHashSet<>();
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery(
                        "SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()")) {
            while (result.next()) {
                names.add(result.getString(1).toLowerCase());
            }
        }
        return names;
    }

    /**
     * 发布到 Nacos 的配置：数据源、MyBatis-Plus、Sa-Token 与 holdfast 全部来自这里。
     *
     * @return YAML 配置
     */
    private static String configYaml() {
        return """
                spring:
                  datasource:
                    type: com.alibaba.druid.pool.DruidDataSource
                    driver-class-name: com.mysql.cj.jdbc.Driver
                    url: %s
                    username: %s
                    password: %s
                    druid:
                      initial-size: 1
                      min-idle: 1
                      max-active: 8
                mybatis-plus:
                  configuration:
                    map-underscore-to-camel-case: true
                sa-token:
                  token-name: satoken
                  timeout: 3600
                  is-read-cookie: false
                  is-log: false
                holdfast:
                  tables-prefix: muse
                  store:
                    auto-upgrade: true
                  web:
                    enabled: true
                    base-path: /holdfast
                  events:
                    poll-interval: 50ms
                  progress:
                    persist-interval: 0
                  model:
                    first-token-timeout: 5s
                    idle-timeout: 10s
                    total-timeout: 20s
                  executor:
                    max-concurrent-runs: 4
                  models:
                    default:
                      provider: openai-compatible
                      base-url: %s
                      api-key: test-key
                      model: fake-model
                      context-window: 16000
                      max-concurrent-calls: 4
                  agents:
                    assistant:
                      system-prompt: 你是样板宿主的助理。
                      model: default
                      mode: react
                      budget:
                        max-turns: 4
                        max-tool-calls: 4
                        max-tokens: 4000
                        max-wall-clock: 2m
                """.formatted(mysqlUrl, mysqlUser, mysqlPassword, model.baseUrl());
    }
}
