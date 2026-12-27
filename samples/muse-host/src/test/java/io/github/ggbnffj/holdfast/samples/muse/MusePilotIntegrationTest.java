package io.github.ggbnffj.holdfast.samples.muse;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.TaskClient;
import io.github.ggbnffj.holdfast.TaskHandle;
import io.github.ggbnffj.holdfast.TaskReplay;
import io.github.ggbnffj.holdfast.TaskSpec;
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.samples.muse.persistence.MuseNote;
import io.github.ggbnffj.holdfast.samples.muse.persistence.MuseNoteMapper;
import io.github.ggbnffj.holdfast.samples.muse.support.FakeModelServer;
import io.github.ggbnffj.holdfast.samples.muse.support.GatewayProcess;
import io.github.ggbnffj.holdfast.samples.muse.support.NacosConfigClient;
import io.github.ggbnffj.holdfast.samples.muse.support.SseReader;
import io.github.ggbnffj.holdfast.samples.muse.transaction.HostAdmissionService;
import io.github.ggbnffj.holdfast.springboot.HoldfastProperties;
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
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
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

    /** DAG 智能体键。 */
    private static final String DAG_AGENT = "dag-assistant";

    /** 调用者，同时是样板里的审批人。 */
    private static final String CALLER = "alice";

    /** 没有审批人角色的登录标识。 */
    private static final String UNAUTHORIZED_APPROVER = "bob";

    /** 宿主审批入口，经网关 /muse/approval/decide 到达。 */
    private static final String APPROVAL_DECIDE_PATH = "/muse/approval/decide";

    /** Nacos 配置标识，带票号与样板标识，只读写本测试专用的配置。 */
    private static final String DATA_ID = "muse-pilot-t12-host.yaml";

    /** Nacos 分组，与配置标识一起隔离测试配置。 */
    private static final String GROUP = "MUSE_PILOT_T12";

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

        HoldfastProperties bound = host.getBean(HoldfastProperties.class);
        assertThat(bound.approval().timeout()).as("审批超时来自 Nacos").isEqualTo(Duration.ofSeconds(8L));
        assertThat(bound.approval().defaultPolicy()).as("审批超时默认拒绝并继续").isEqualTo("reject");
        assertThat(bound.replay().retention()).as("回放材料保留期来自 Nacos").isEqualTo(Duration.ofDays(7L));
        assertThat(bound.dag().parallelism()).as("DAG 并行度来自 Nacos").isEqualTo(2);

        try (InputStream local = Objects.requireNonNull(
                MusePilotIntegrationTest.class.getResourceAsStream("/application.yml"))) {
            String content = new String(local.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(content).as("宿主本地配置不应包含内核、数据源与鉴权配置")
                    .doesNotContain("holdfast:", "datasource:", "sa-token:", "tables-prefix");
        }
        assertThat(nacos.fetch(DATA_ID, GROUP)).contains("tables-prefix: muse", "spring:", "holdfast:",
                "approval:", "replay:", "dag:");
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

    @Test
    void shouldApproveWriteOnceAndReplayWithoutExecutingItAgain() throws Exception {
        String token = login();
        TaskClient tasks = host.getBean(TaskClient.class);
        TaskHandle task = tasks.open(new TaskSpec(AGENT, CALLER, "读后写备注", "备注只写一次", "tenant-a"));
        RunHandle run = task.send(Message.of("请读备注并写备注"));

        JsonNode approval = awaitApproval(token, "tenant-a", run.runId().value());
        String callId = approval.path("callId").asText();
        HttpResponse<String> decided = post(APPROVAL_DECIDE_PATH + "?runId=" + run.runId().value()
                + "&callId=" + callId, "{\"decision\":\"approve\",\"reason\":\"同意\"}", token, null);
        assertThat(decided.statusCode()).as("MUSE 侧审批入口经网关批准").isEqualTo(200);

        RunOutcome outcome = run.outcome().toCompletableFuture().get(30L, TimeUnit.SECONDS);
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(noteCount("MUSE 写入备注")).as("写工具只执行一次").isEqualTo(1L);
        assertThat(toolCallCount(run.runId().value(), "writeNote", "FINISHED"))
                .as("写工具台账恰好一行成功").isEqualTo(1L);
        assertThat(entryTypes(run.runId().value())).contains("approval.requested", "approval.decided",
                "tool.result");
        assertThat(approvalStatus(run.runId().value())).isEqualTo("APPROVED");

        OperationsClient operations = host.getBean(OperationsClient.class);
        ReplayReport report = operations.replay(run.runId(), ReplayMode.FULL, "tenant-a", null);
        assertThat(report.completed()).isTrue();
        assertThat(report.entriesMatch()).isTrue();
        assertThat(report.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(noteCount("MUSE 写入备注")).as("回放不重放写工具副作用").isEqualTo(1L);
        assertThat(toolCallCount(run.runId().value(), "writeNote", "FINISHED"))
                .as("回放不新增写工具台账").isEqualTo(1L);
    }

    @Test
    void shouldRunADagWriteNodeThroughApprovalAndReplayWithoutSideEffect() throws Exception {
        String token = login();
        TaskClient tasks = host.getBean(TaskClient.class);
        TaskHandle task = tasks.open(new TaskSpec(DAG_AGENT, CALLER, "DAG 写备注", "只写一次", "tenant-a"));
        RunHandle run = task.send(Message.of("MUSE-DAG-写入"));

        JsonNode approval = awaitApproval(token, "tenant-a", run.runId().value());
        HttpResponse<String> decided = post(APPROVAL_DECIDE_PATH + "?runId=" + run.runId().value()
                + "&callId=" + approval.path("callId").asText(),
                "{\"decision\":\"approve\",\"reason\":\"同意\"}", token, null);
        assertThat(decided.statusCode()).isEqualTo(200);

        RunOutcome outcome = run.outcome().toCompletableFuture().get(30L, TimeUnit.SECONDS);
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(noteCount("MUSE-DAG-写入")).as("DAG 写节点只执行一次").isEqualTo(1L);
        assertThat(nodeEntryCount(run.runId().value(), "node.started", "draft"))
                .as("审批挂起恢复后不重跑已完成的模型节点").isEqualTo(1L);
        assertThat(nodeEntryCount(run.runId().value(), "node.started", "write"))
                .as("写节点只开始一次").isEqualTo(1L);
        assertThat(entryTypes(run.runId().value())).contains("node.started", "node.finished",
                "approval.requested", "approval.decided");

        OperationsClient operations = host.getBean(OperationsClient.class);
        ReplayReport report = operations.replay(run.runId(), ReplayMode.FULL, "tenant-a", null);
        assertThat(report.completed()).isTrue();
        assertThat(report.entriesMatch()).isTrue();
        assertThat(report.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(report.replaySessionId()).isNotNull();
        assertThat(sessionEntryTypes(report.replaySessionId().value()))
                .as("DAG 全量回放保留节点条目").contains("node.started", "node.finished");
        assertThat(noteCount("MUSE-DAG-写入")).as("DAG 回放不重放写工具副作用").isEqualTo(1L);
    }

    @Test
    void shouldRejectApprovalFromAnonymousOrUnauthorizedApprover() throws Exception {
        String token = login();
        TaskClient tasks = host.getBean(TaskClient.class);
        TaskHandle task = tasks.open(new TaskSpec(AGENT, CALLER, "越权审批", "只有审批人可以裁决", "tenant-a"));
        RunHandle run = task.send(Message.of("请读备注并写备注"));
        JsonNode approval = awaitApproval(token, "tenant-a", run.runId().value());
        String path = APPROVAL_DECIDE_PATH + "?runId=" + run.runId().value()
                + "&callId=" + approval.path("callId").asText();
        long notesBefore = noteCount("MUSE 写入备注");

        HttpResponse<String> anonymous = post(path, "{\"decision\":\"approve\"}", null, null);
        assertThat(anonymous.statusCode()).as("匿名不能裁决审批").isEqualTo(401);
        assertThat(approvalStatus(run.runId().value())).as("匿名裁决不改变审批状态").isEqualTo("PENDING");

        String bob = loginAs(UNAUTHORIZED_APPROVER);
        HttpResponse<String> unauthorized = post(path, "{\"decision\":\"approve\"}", bob, null);
        assertThat(unauthorized.statusCode()).as("没有审批人角色返回 403").isEqualTo(403);
        assertThat(approvalStatus(run.runId().value())).as("越权裁决不改变审批状态").isEqualTo("PENDING");

        run.cancel("越权审批用例结束");
        assertThat(run.outcome().toCompletableFuture().get(30L, TimeUnit.SECONDS).status())
                .isEqualTo(RunStatus.CANCELLED);
        assertThat(noteCount("MUSE 写入备注")).as("越权审批不产生业务写").isEqualTo(notesBefore);
    }

    @Test
    void shouldNotWriteWhenTheApproverRejects() throws Exception {
        String token = login();
        TaskClient tasks = host.getBean(TaskClient.class);
        TaskHandle task = tasks.open(new TaskSpec(DAG_AGENT, CALLER, "DAG 拒绝", "拒绝不写", "tenant-a"));
        RunHandle run = task.send(Message.of("MUSE-DAG-拒绝"));
        JsonNode approval = awaitApproval(token, "tenant-a", run.runId().value());

        HttpResponse<String> decided = post(APPROVAL_DECIDE_PATH + "?runId=" + run.runId().value()
                + "&callId=" + approval.path("callId").asText(),
                "{\"decision\":\"reject\",\"reason\":\"不同意\"}", token, null);
        assertThat(decided.statusCode()).isEqualTo(200);

        RunOutcome outcome = run.outcome().toCompletableFuture().get(30L, TimeUnit.SECONDS);
        assertThat(outcome.status()).as("拒绝后运行结束").isEqualTo(RunStatus.FAILED);
        assertThat(approvalStatus(run.runId().value())).isEqualTo("REJECTED");
        assertThat(noteCount("MUSE-DAG-拒绝")).as("拒绝后写工具不执行").isEqualTo(0L);
        assertThat(toolCallCount(run.runId().value(), "writeNote", "FINISHED"))
                .as("拒绝后不产生写工具台账").isEqualTo(0L);
        assertThat(nodeEntryCount(run.runId().value(), "node.finished", "write")).isEqualTo(1L);
    }

    @Test
    void shouldNotWriteWhenTheApprovalTimesOut() throws Exception {
        TaskClient tasks = host.getBean(TaskClient.class);
        TaskHandle task = tasks.open(new TaskSpec(DAG_AGENT, CALLER, "DAG 超时", "超时不写", "tenant-a"));
        RunHandle run = task.send(Message.of("MUSE-DAG-超时"));

        RunOutcome outcome = run.outcome().toCompletableFuture().get(60L, TimeUnit.SECONDS);
        assertThat(outcome.status()).as("审批超时后运行结束").isEqualTo(RunStatus.FAILED);
        assertThat(approvalStatus(run.runId().value())).as("审批行按超时过期").isEqualTo("EXPIRED");
        assertThat(noteCount("MUSE-DAG-超时")).as("审批超时后写工具不执行").isEqualTo(0L);
        assertThat(nodeFinishedStatuses(run.runId().value(), "write")).contains("TIMEOUT");
    }

    @Test
    void shouldCancelADagRunWaitingForApproval() throws Exception {
        String token = login();
        TaskClient tasks = host.getBean(TaskClient.class);
        TaskHandle task = tasks.open(new TaskSpec(DAG_AGENT, CALLER, "DAG 取消", "取消", "tenant-a"));
        RunHandle run = task.send(Message.of("MUSE-DAG-取消"));
        awaitApproval(token, "tenant-a", run.runId().value());

        run.cancel("审批期间取消");
        RunOutcome outcome = run.outcome().toCompletableFuture().get(30L, TimeUnit.SECONDS);
        assertThat(outcome.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(noteCount("MUSE-DAG-取消")).as("取消后写工具不执行").isEqualTo(0L);
        assertThat(nodeFinishedStatuses(run.runId().value(), "write"))
                .as("未完成节点补齐取消结果").contains("CANCELLED");
        assertThat(openWaitCount(run.runId().value())).as("等待记录已经关闭").isZero();
    }

    @Test
    void shouldReplayAFailedRunFromTheTaskFacade() throws Exception {
        TaskClient tasks = host.getBean(TaskClient.class);
        TaskHandle task = tasks.open(new TaskSpec(AGENT, CALLER, "失败回放", "报告可读", "tenant-a"));
        RunHandle run = task.send(Message.of("失败回放"));

        RunOutcome outcome = run.outcome().toCompletableFuture().get(30L, TimeUnit.SECONDS);
        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);

        TaskReplay replay = task.replay(ReplayMode.FULL);
        assertThat(replay.report().completed()).isTrue();
        assertThat(replay.report().entriesMatch()).isTrue();
        assertThat(replay.report().status()).isEqualTo(RunStatus.FAILED);
        assertThat(replay.report().failureReason()).isNull();
    }

    @Test
    void shouldReplayAFailedRunAfterWriteWithoutExecutingItAgain() throws Exception {
        String token = login();
        TaskClient tasks = host.getBean(TaskClient.class);
        TaskHandle task = tasks.open(new TaskSpec(AGENT, CALLER, "写后失败回放", "写后失败可回放", "tenant-a"));
        RunHandle run = task.send(Message.of("写后失败"));
        JsonNode approval = awaitApproval(token, "tenant-a", run.runId().value());
        HttpResponse<String> decided = post(APPROVAL_DECIDE_PATH + "?runId=" + run.runId().value()
                + "&callId=" + approval.path("callId").asText(),
                "{\"decision\":\"approve\",\"reason\":\"同意\"}", token, null);
        assertThat(decided.statusCode()).isEqualTo(200);

        RunOutcome outcome = run.outcome().toCompletableFuture().get(30L, TimeUnit.SECONDS);
        assertThat(outcome.status()).as("写成功之后的模型调用失败").isEqualTo(RunStatus.FAILED);
        assertThat(noteCount(FakeModelServer.FAIL_AFTER_WRITE_CONTENT)).isEqualTo(1L);

        OperationsClient operations = host.getBean(OperationsClient.class);
        ReplayReport report = operations.replay(run.runId(), ReplayMode.FULL, "tenant-a", null);
        assertThat(report.completed()).isTrue();
        assertThat(report.entriesMatch()).isTrue();
        assertThat(report.status()).isEqualTo(RunStatus.FAILED);
        assertThat(noteCount(FakeModelServer.FAIL_AFTER_WRITE_CONTENT))
                .as("失败回放不重放写工具副作用").isEqualTo(1L);
    }

    @Test
    void shouldRejectAnonymousManagementCallsAndKeepTenantScopesSeparate() throws Exception {
        assertThat(get("/muse/holdfast/approvals?scopeRef=tenant-a", null).statusCode())
                .as("匿名不能查审批列表").isEqualTo(401);
        assertThat(get("/muse/holdfast/reconciliations?scopeRef=tenant-a", null).statusCode())
                .as("匿名不能查待对账列表").isEqualTo(401);
        assertThat(post("/muse/holdfast/runs/1/replay",
                "{\"mode\":\"FULL\",\"scopeRef\":\"tenant-a\"}", null, null).statusCode())
                .as("匿名不能发起回放").isEqualTo(401);

        String token = login();
        HttpResponse<String> approvals = get("/muse/holdfast/approvals?scopeRef=tenant-b", token);
        assertThat(approvals.statusCode()).isEqualTo(200);
        assertThat(json.readTree(approvals.body()).path("items").size()).as("tenant-b 没有审批").isZero();
        HttpResponse<String> reconciliations = get("/muse/holdfast/reconciliations?scopeRef=tenant-b", token);
        assertThat(reconciliations.statusCode()).isEqualTo(200);
        assertThat(json.readTree(reconciliations.body()).path("items").size()).as("tenant-b 没有待对账").isZero();
    }

    @Test
    void shouldKeepCrossScopeReadsAndWritesAtZero() throws Exception {
        String token = login();
        TaskClient tasks = host.getBean(TaskClient.class);
        TaskHandle task = tasks.open(new TaskSpec(DAG_AGENT, CALLER, "跨作用域写备注", "跨作用域零读写", "tenant-a"));
        RunHandle run = task.send(Message.of("MUSE-DAG-跨作用域"));

        HttpResponse<String> otherPending = get("/muse/holdfast/approvals?scopeRef=tenant-b", token);
        assertThat(otherPending.statusCode()).isEqualTo(200);
        assertThat(json.readTree(otherPending.body()).path("items").size())
                .as("tenant-b 看不到 tenant-a 的待审批").isZero();
        assertThat(tasks.views("tenant-b", 10)).as("tenant-b 查不到 tenant-a 的任务").isEmpty();
        assertThat(tasks.views("tenant-a", 10)).extracting(view -> view.task().taskId())
                .as("tenant-a 能查到本作用域任务").contains(task.taskId());

        JsonNode approval = awaitApproval(token, "tenant-a", run.runId().value());
        HttpResponse<String> decided = post(APPROVAL_DECIDE_PATH + "?runId=" + run.runId().value()
                + "&callId=" + approval.path("callId").asText(),
                "{\"decision\":\"approve\",\"reason\":\"同意\"}", token, null);
        assertThat(decided.statusCode()).isEqualTo(200);
        RunOutcome outcome = run.outcome().toCompletableFuture().get(30L, TimeUnit.SECONDS);
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(noteCount("MUSE-DAG-跨作用域")).as("本作用域获批写恰好一次").isEqualTo(1L);

        HttpResponse<String> otherApproved = get("/muse/holdfast/approvals?scopeRef=tenant-b&status=APPROVED",
                token);
        assertThat(otherApproved.statusCode()).isEqualTo(200);
        assertThat(json.readTree(otherApproved.body()).path("items").size())
                .as("tenant-b 看不到 tenant-a 的已批准审批").isZero();
        HttpResponse<String> otherReconciliations = get("/muse/holdfast/reconciliations?scopeRef=tenant-b", token);
        assertThat(otherReconciliations.statusCode()).isEqualTo(200);
        assertThat(json.readTree(otherReconciliations.body()).path("items").size()).isZero();

        long runsBefore = count("SELECT COUNT(*) FROM muse_run");
        HttpResponse<String> crossReplay = post("/muse/holdfast/runs/" + run.runId().value() + "/replay",
                "{\"mode\":\"FULL\",\"scopeRef\":\"tenant-b\"}", token, null);
        assertThat(crossReplay.statusCode()).as("跨作用域回放被拒绝").isEqualTo(403);
        assertThat(noteCount("MUSE-DAG-跨作用域")).as("跨作用域回放不新增业务写").isEqualTo(1L);
        assertThat(count("SELECT COUNT(*) FROM muse_run")).as("跨作用域回放不新增运行").isEqualTo(runsBefore);

        OperationsClient operations = host.getBean(OperationsClient.class);
        assertThatThrownBy(() -> operations.replay(run.runId(), ReplayMode.FULL, "tenant-b", null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(noteCount("MUSE-DAG-跨作用域")).as("门面层跨作用域回放不新增业务写").isEqualTo(1L);
        assertThat(count("SELECT COUNT(*) FROM muse_run")).as("门面层跨作用域回放不新增运行").isEqualTo(runsBefore);

        ReplayReport report = operations.replay(run.runId(), ReplayMode.FULL, "tenant-a", null);
        assertThat(report.completed()).isTrue();
        assertThat(report.entriesMatch()).isTrue();
        assertThat(noteCount("MUSE-DAG-跨作用域")).as("同作用域回放不新增业务写").isEqualTo(1L);
    }

    @Test
    void shouldResumePersistedSequenceAfterReconnectWithLastEventId() throws Exception {
        String token = login();
        HttpResponse<String> created = post("/muse/holdfast/sessions", "{\"agentKey\":\"assistant\"}", token,
                null);
        assertThat(created.statusCode()).isEqualTo(201);
        String sessionId = json.readTree(created.body()).get("sessionId").asText();

        HttpResponse<String> admitted = post("/muse/holdfast/sessions/" + sessionId + "/messages",
                "{\"text\":\"断线重连\"}", token, "muse-resume-" + System.nanoTime());
        assertThat(admitted.statusCode()).isEqualTo(202);
        String runId = json.readTree(admitted.body()).get("runId").asText();

        HttpRequest first = HttpRequest.newBuilder(uri("/muse/holdfast/runs/" + runId + "/events"))
                .header(TOKEN_HEADER, token)
                .timeout(Duration.ofSeconds(60L))
                .GET().build();
        HttpResponse<InputStream> firstResponse = http.send(first, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(firstResponse.statusCode()).isEqualTo(200);
        List<String> firstLines;
        SseReader firstReader = new SseReader(firstResponse.body());
        try {
            firstLines = firstReader.collectUntil(line -> line.startsWith("id: "), WAIT);
        } finally {
            firstReader.close();
        }
        String cursorLine = firstLines.stream().filter(line -> line.startsWith("id: "))
                .findFirst().orElseThrow();
        String cursor = cursorLine.substring("id: ".length()).trim();
        assertThat(cursor).startsWith(sessionId + ":");
        long cursorSeq = Long.parseLong(cursor.substring(cursor.lastIndexOf(':') + 1));
        assertThat(cursorSeq).isPositive();

        HttpRequest resumed = HttpRequest.newBuilder(uri("/muse/holdfast/runs/" + runId + "/events"))
                .header(TOKEN_HEADER, token)
                .header("Last-Event-ID", cursor)
                .timeout(Duration.ofSeconds(60L))
                .GET().build();
        HttpResponse<InputStream> resumedResponse = http.send(resumed, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(resumedResponse.statusCode()).as("带 Last-Event-ID 经网关重连成功").isEqualTo(200);
        List<String> resumedLines;
        SseReader resumedReader = new SseReader(resumedResponse.body());
        try {
            resumedLines = resumedReader.collectAll(Duration.ofSeconds(30L));
        } finally {
            resumedReader.close();
        }
        List<Long> resumedSeqs = resumedLines.stream().filter(line -> line.startsWith("id: "))
                .map(line -> Long.parseLong(line.substring(line.lastIndexOf(':') + 1).trim())).toList();
        assertThat(resumedSeqs).as("重连后只续传游标之后的持久事件").isNotEmpty()
                .allMatch(seq -> seq > cursorSeq);
        assertThat(resumedSeqs).as("续传顺序号递增且不重复").isSorted().doesNotHaveDuplicates();
        assertThat(resumedLines).as("重连后收到终态事件").contains("event: RunCompleted");
        assertThat(resumedLines).as("重连后不重发已收到的游标事件").doesNotContain(cursorLine);

        List<Long> persistedAfterCursor = entrySeqs(sessionId, cursorSeq);
        assertThat(persistedAfterCursor).isNotEmpty();
        assertThat(resumedSeqs).isSubsetOf(persistedAfterCursor);
        assertThat(resumedSeqs.get(resumedSeqs.size() - 1))
                .as("续传覆盖到持久条目的最大顺序号")
                .isEqualTo(persistedAfterCursor.get(persistedAfterCursor.size() - 1));

        AgentClient client = host.getBean(AgentClient.class);
        assertThat(client.run(new RunId(runId)).status()).isEqualTo(RunStatus.COMPLETED);
    }

    /**
     * 轮询等待属于某次运行的待确认审批。
     *
     * @param token    Sa-Token 令牌
     * @param scopeRef 作用域
     * @param runId    运行标识
     * @return 审批响应体
     * @throws Exception 请求失败
     */
    private JsonNode awaitApproval(String token, String scopeRef, String runId) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            HttpResponse<String> response = get("/muse/holdfast/approvals?scopeRef=" + scopeRef, token);
            if (response.statusCode() == 200) {
                for (JsonNode item : json.readTree(response.body()).path("items")) {
                    if (runId.equals(item.path("runId").asText())) {
                        return item;
                    }
                }
            }
            Thread.sleep(100L);
        }
        throw new AssertionError("等待审批超时");
    }

    /**
     * 经网关发一个 GET。
     *
     * @param path  路径
     * @param token Sa-Token 令牌
     * @return 响应
     * @throws Exception 请求失败
     */
    private HttpResponse<String> get(String path, String token) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(30L));
        if (token != null) {
            builder.header(TOKEN_HEADER, token);
        }
        return http.send(builder.GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    /**
     * 统计指定内容的备注条数。
     *
     * @param content 内容
     * @return 条数
     * @throws Exception 查询失败
     */
    private static long noteCount(String content) throws Exception {
        return queryLong("SELECT COUNT(*) FROM muse_note WHERE content = ?", content);
    }

    /**
     * 一次运行写下的审批状态。
     *
     * @param runId 运行标识
     * @return 审批状态
     * @throws Exception 查询失败
     */
    private static String approvalStatus(String runId) throws Exception {
        try (Connection connection = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);
                java.sql.PreparedStatement statement = connection.prepareStatement(
                        "SELECT status FROM muse_approval WHERE run_id = ?")) {
            statement.setLong(1, Long.parseLong(runId));
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getString(1) : null;
            }
        }
    }

    /**
     * 一次运行的条目类型。
     *
     * @param runId 运行标识
     * @return 条目类型集合
     * @throws Exception 查询失败
     */
    private static Set<String> entryTypes(String runId) throws Exception {
        Set<String> types = new LinkedHashSet<>();
        try (Connection connection = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);
                java.sql.PreparedStatement statement = connection.prepareStatement(
                        "SELECT type FROM muse_entry WHERE run_id = ? ORDER BY seq")) {
            statement.setLong(1, Long.parseLong(runId));
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    types.add(result.getString(1));
                }
            }
        }
        return types;
    }

    /**
     * 一次运行里某个节点某种条目的条数，按条目的节点列过滤。
     *
     * @param runId  运行标识
     * @param type   条目类型
     * @param nodeId 节点标识
     * @return 条数
     * @throws Exception 查询失败
     */
    private static long nodeEntryCount(String runId, String type, String nodeId) throws Exception {
        try (Connection connection = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);
                java.sql.PreparedStatement statement = connection.prepareStatement(
                        "SELECT COUNT(*) FROM muse_entry WHERE run_id = ? AND type = ? AND node_id = ?")) {
            statement.setLong(1, Long.parseLong(runId));
            statement.setString(2, type);
            statement.setString(3, nodeId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getLong(1) : 0L;
            }
        }
    }

    /**
     * 某个节点的 node.finished 条目里出现的状态。
     *
     * @param runId  运行标识
     * @param nodeId 节点标识
     * @return 状态名称列表
     * @throws Exception 查询失败
     */
    private static Set<String> nodeFinishedStatuses(String runId, String nodeId) throws Exception {
        Set<String> statuses = new LinkedHashSet<>();
        try (Connection connection = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);
                java.sql.PreparedStatement statement = connection.prepareStatement(
                        "SELECT payload FROM muse_entry WHERE run_id = ? AND type = 'node.finished' "
                                + "AND node_id = ? ORDER BY seq")) {
            statement.setLong(1, Long.parseLong(runId));
            statement.setString(2, nodeId);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    String payload = result.getString(1);
                    for (String status : List.of("SUCCEEDED", "FAILED", "REJECTED", "TIMEOUT", "CANCELLED")) {
                        if (payload.contains("\"status\":\"" + status + "\"")) {
                            statuses.add(status);
                        }
                    }
                }
            }
        }
        return statuses;
    }

    /**
     * 一个会话里的条目类型。
     *
     * @param sessionId 会话标识
     * @return 条目类型集合
     * @throws Exception 查询失败
     */
    private static Set<String> sessionEntryTypes(String sessionId) throws Exception {
        Set<String> types = new LinkedHashSet<>();
        try (Connection connection = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);
                java.sql.PreparedStatement statement = connection.prepareStatement(
                        "SELECT DISTINCT type FROM muse_entry WHERE session_id = ?")) {
            statement.setLong(1, Long.parseLong(sessionId));
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    types.add(result.getString(1));
                }
            }
        }
        return types;
    }

    /**
     * 一次运行还没有关闭的等待记录条数。
     *
     * @param runId 运行标识
     * @return 条数
     * @throws Exception 查询失败
     */
    private static long openWaitCount(String runId) throws Exception {
        try (Connection connection = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);
                java.sql.PreparedStatement statement = connection.prepareStatement(
                        "SELECT COUNT(*) FROM muse_run_wait WHERE run_id = ? AND closed_at IS NULL")) {
            statement.setLong(1, Long.parseLong(runId));
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getLong(1) : 0L;
            }
        }
    }

    /**
     * 按一个字符串参数查一个数值。
     *
     * @param sql   查询语句
     * @param value 参数
     * @return 结果
     * @throws Exception 查询失败
     */
    private static long queryLong(String sql, String value) throws Exception {
        try (Connection connection = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);
                java.sql.PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, value);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getLong(1) : 0L;
            }
        }
    }

    /**
     * 查一个不带参数的计数。
     *
     * @param sql 查询语句
     * @return 结果
     * @throws Exception 查询失败
     */
    private static long count(String sql) throws Exception {
        try (Connection connection = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery(sql)) {
            return result.next() ? result.getLong(1) : 0L;
        }
    }

    /**
     * 统计一次运行里某个工具处于某种状态的台账条数。
     *
     * @param runId    运行标识
     * @param toolName 工具名
     * @param status   台账状态
     * @return 条数
     * @throws Exception 查询失败
     */
    private static long toolCallCount(String runId, String toolName, String status) throws Exception {
        try (Connection connection = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT COUNT(*) FROM muse_tool_call WHERE run_id = ? AND tool_name = ? AND status = ?")) {
            statement.setLong(1, Long.parseLong(runId));
            statement.setString(2, toolName);
            statement.setString(3, status);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getLong(1) : 0L;
            }
        }
    }

    /**
     * 读取一个会话里顺序号大于游标的持久条目顺序号。
     *
     * @param sessionId 会话标识
     * @param afterSeq  游标顺序号
     * @return 顺序号列表，按顺序号升序
     * @throws Exception 查询失败
     */
    private static List<Long> entrySeqs(String sessionId, long afterSeq) throws Exception {
        List<Long> seqs = new ArrayList<>();
        try (Connection connection = DriverManager.getConnection(mysqlUrl, mysqlUser, mysqlPassword);
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT seq FROM muse_entry WHERE session_id = ? AND seq > ? ORDER BY seq")) {
            statement.setLong(1, Long.parseLong(sessionId));
            statement.setLong(2, afterSeq);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    seqs.add(result.getLong(1));
                }
            }
        }
        return seqs;
    }

    /**
     * 经网关登录并取令牌。
     *
     * @return Sa-Token 令牌
     * @throws Exception 请求失败
     */
    private String login() throws Exception {
        return loginAs(CALLER);
    }

    /**
     * 以指定调用者经网关登录并取令牌。
     *
     * @param caller 调用者标识
     * @return Sa-Token 令牌
     * @throws Exception 请求失败
     */
    private String loginAs(String caller) throws Exception {
        HttpResponse<String> response = http.send(
                HttpRequest.newBuilder(uri("/muse/login?caller=" + caller))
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
                    "muse_session", "muse_config_version", "muse_schema_version", "muse_task", "muse_run_wait",
                    "muse_approval", "muse_run_attempt", "muse_quota_usage", "muse_blob", "muse_run_signal",
                    "muse_reconciliation")) {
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
                  approval:
                    timeout: 8s
                    default-policy: reject
                  replay:
                    retention: 7d
                  dag:
                    parallelism: 2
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
                      tools:
                        - readNote
                        - writeNote
                      budget:
                        max-turns: 4
                        max-tool-calls: 4
                        max-tokens: 4000
                        max-wall-clock: 2m
                    dag-assistant:
                      system-prompt: 你是样板宿主的 DAG 助理。
                      model: default
                      mode: dag
                      tools:
                        - writeNote
                      budget:
                        max-turns: 4
                        max-tool-calls: 2
                        max-tokens: 4000
                        max-wall-clock: 1m
                      dag:
                        nodes:
                          - id: draft
                            type: MODEL
                            ref: default
                            inputs:
                              '$goal': input
                            output-key: draft
                          - id: write
                            type: TOOL
                            ref: writeNote
                            inputs:
                              draft: content
                            output-key: result
                            write: true
                        edges:
                          - from: draft
                            to: write
                """.formatted(mysqlUrl, mysqlUser, mysqlPassword, model.baseUrl());
    }
}
