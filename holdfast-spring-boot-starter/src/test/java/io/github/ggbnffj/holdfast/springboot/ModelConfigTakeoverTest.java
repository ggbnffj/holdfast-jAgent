package io.github.ggbnffj.holdfast.springboot;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RoutedRunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.routing.ConfigVersion;
import io.github.ggbnffj.holdfast.routing.RequestRouter;
import io.github.ggbnffj.holdfast.routing.RequestSignal;
import io.github.ggbnffj.holdfast.routing.RouteDecision;
import io.github.ggbnffj.holdfast.springboot.internal.JacksonJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 钉住有效配置的端到端核对：实例 A 受理后，默认值不同的实例 B 接管，假模型服务端收到的请求体仍是 A 钉住的值。
 *
 * 测试接缝说明：
 * 两个自动配置上下文共用一份内存执行存储，各自驱动本机假模型服务。A 的假服务把指定的请求挂起不回包，请求到达后
 * 关闭 A 的上下文（等同优雅发版），运行被写回排队；B 以不同的模型名、三项生成参数与输入预算启动，靠巡检接手。
 * 断言全部落在假服务端记录的请求体与请求头上：模型名、reasoning_effort、temperature、max_tokens、投影内容与
 * Authorization，不看内核内部状态。渠道不可还原或工具结构变化时，运行以已登记的恢复失败结束，B 的假服务收不到请求。
 *
 * @author liushuo
 * @date 2026/12/27
 */
@Timeout(90)
class ModelConfigTakeoverTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String QUESTION = "开始";
    private static final String PROMPT = "你是助理。";
    private static final String VERSION_PROMPT = "版本定义";
    private static final String ANSWER = "完成";
    private static final String DONE = "data: [DONE]\n\n";
    private static final Duration WAIT = Duration.ofSeconds(20);
    private static final String TRUNCATED_MARK = "已截断";
    private static final String AUTHORIZATION = "authorization";

    /** 第一个模型调用：多数场景在第一次请求时把受理实例停住。 */
    private static final int FIRST_MODEL_CALL = 1;

    /** 第二个模型调用：带工具调用的运行在拿到工具结果后的那次请求上停住。 */
    private static final int SECOND_MODEL_CALL = 2;

    private static final long POLL_MILLIS = 5L;

    /** JSON 解析与快照编码；注册 JavaTime 模块，与自动装配的编解码器一致。 */
    private final ObjectMapper json = new ObjectMapper().registerModule(new JavaTimeModule());

    /** 两个实例共用的存储，模拟同一个数据库。 */
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(new SystemClock());

    /** 只跑自动配置的运行器。 */
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(HoldfastAutoConfiguration.class))
            .withBean(ExecutionStore.class, () -> store);

    /**
     * ReAct：A 钉住的模型名与三项生成参数在 B 接管后原样进入请求体；凭据不钉住，B 用自己的凭据发请求。
     *
     * @throws Exception 启动假模型或读取请求体失败
     */
    @Test
    void shouldSendThePinnedModelAndParamsWhenAnotherInstanceTakesOverAReactRun() throws Exception {
        try (StarterFakeModelServer serverA = StarterFakeModelServer.start();
                StarterFakeModelServer serverB = StarterFakeModelServer.start()) {
            RunId runId = admitAndStall(serverA, FIRST_MODEL_CALL, reactAgent(null),
                    client -> client.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION)),
                    pinned("default", serverA, "model-a", "high", "0.3", "1000", "40000", "sk-live-a"));
            assertThat(serverA.requests().get(0).headers().get(AUTHORIZATION)).isEqualTo("Bearer sk-live-a");

            serverB.enqueue(finalSse(ANSWER));
            RunRecord finished = takeOver(runId, reactAgent(null),
                    drifted("default", serverB, "model-b", "low", "1.5", "500", "8000", "sk-live-b"));

            assertThat(finished.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(serverB.requests()).hasSize(1);
            assertModelParams(body(serverB.requests().get(0)), "model-a", "high", 0.3D, 1000);
            assertThat(serverB.requests().get(0).headers().get(AUTHORIZATION)).isEqualTo("Bearer sk-live-b");
            assertThat(snapshotJsonOf(finished)).doesNotContain("sk-live-a", "sk-live-b",
                    serverA.baseUri().toString(), serverB.baseUri().toString(), "Authorization", "authorization");
        }
    }

    /**
     * 模型输入投影：A 的上下文窗口更大，工具结果不裁剪；B 的默认窗口更小、本该裁剪，接管后仍按 A 钉住的预算投影。
     *
     * @throws Exception 启动假模型或读取请求体失败
     */
    @Test
    void shouldKeepThePinnedInputBudgetWhenAnotherInstanceTakesOverAToolLoop() throws Exception {
        String longResult = "长".repeat(4500);
        try (StarterFakeModelServer serverA = StarterFakeModelServer.start();
                StarterFakeModelServer serverB = StarterFakeModelServer.start()) {
            serverA.enqueue(toolCallSse("big", "{}"));
            RunId runId = admitAndStall(serverA, SECOND_MODEL_CALL, reactAgent("big"),
                    client -> client.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION)),
                    context -> context.withBean(BigTool.class, () -> new BigTool(longResult)),
                    pinned("default", serverA, "model-a", "high", "0.3", "1000", "40000", "sk-live-a"));
            assertThat(serverA.requests()).hasSize(2);

            serverB.enqueue(finalSse(ANSWER));
            RunRecord finished = takeOver(runId, reactAgent("big"),
                    context -> context.withBean(BigTool.class, () -> new BigTool(longResult)),
                    drifted("default", serverB, "model-b", null, null, null, "8000", "sk-live-b"));

            assertThat(finished.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(serverB.requests()).hasSize(1);
            Map<String, Object> body = body(serverB.requests().get(0));
            assertModelParams(body, "model-a", "high", 0.3D, 1000);
            assertThat(toolResultContent(body))
                    .as("按 A 钉住的 40000 token 上下文窗口，输入预算 80000 字符，工具结果上限 10000，4500 字符不裁剪")
                    .contains(longResult).doesNotContain(TRUNCATED_MARK);
        }
    }

    /**
     * 链式：两个阶段各自引用的渠道都按 A 钉住的值发请求。
     *
     * @throws Exception 启动假模型或读取请求体失败
     */
    @Test
    void shouldKeepEveryChainedStagePinnedWhenAnotherInstanceTakesOver() throws Exception {
        try (StarterFakeModelServer serverA = StarterFakeModelServer.start();
                StarterFakeModelServer serverB = StarterFakeModelServer.start()) {
            RunId runId = admitAndStall(serverA, FIRST_MODEL_CALL, chainedAgent(),
                    client -> client.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION)),
                    pinned("default", serverA, "model-a", null, null, null, "40000", "sk-live-a"),
                    pinned("stage-a", serverA, "model-a", "max", "0.3", "1000", "40000", "sk-live-a"),
                    pinned("stage-b", serverA, "model-b", null, null, "2000", "40000", "sk-live-a"));

            serverB.enqueue(finalSse(ANSWER));
            serverB.enqueue(finalSse(ANSWER));
            RunRecord finished = takeOver(runId, chainedAgent(),
                    drifted("default", serverB, "model-x", "low", "1.5", "500", "8000", "sk-live-b"),
                    drifted("stage-a", serverB, "model-x", "low", "1.5", "500", "8000", "sk-live-b"),
                    drifted("stage-b", serverB, "model-x", "low", "0", "500", "8000", "sk-live-b"));

            assertThat(finished.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(serverB.requests()).hasSize(2);
            Map<String, Object> first = body(serverB.requests().get(0));
            Map<String, Object> second = body(serverB.requests().get(1));
            assertModelParams(first, "model-a", "max", 0.3D, 1000);
            assertModelParams(second, "model-b", null, null, 2000);
            assertThat(messagesText(first)).contains("第一步");
            assertThat(messagesText(second)).contains("第二步");
        }
    }

    /**
     * DAG：模型节点引用的渠道按 A 钉住的值发请求。
     *
     * @throws Exception 启动假模型或读取请求体失败
     */
    @Test
    void shouldKeepTheDagModelNodePinnedWhenAnotherInstanceTakesOver() throws Exception {
        try (StarterFakeModelServer serverA = StarterFakeModelServer.start();
                StarterFakeModelServer serverB = StarterFakeModelServer.start()) {
            RunId runId = admitAndStall(serverA, FIRST_MODEL_CALL, dagAgent(),
                    client -> client.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION)),
                    pinned("default", serverA, "model-a", null, null, null, "40000", "sk-live-a"),
                    pinned("draft", serverA, "model-d", "high", "0.2", "700", "40000", "sk-live-a"));

            serverB.enqueue(finalSse(ANSWER));
            RunRecord finished = takeOver(runId, dagAgent(),
                    drifted("default", serverB, "model-x", "low", "1.5", "500", "8000", "sk-live-b"),
                    drifted("draft", serverB, "model-x", "none", "1.0", "100", "8000", "sk-live-b"));

            assertThat(finished.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(serverB.requests()).hasSize(1);
            Map<String, Object> body = body(serverB.requests().get(0));
            assertModelParams(body, "model-d", "high", 0.2D, 700);
            assertThat(messagesText(body)).contains(QUESTION);
        }
    }

    /**
     * 路由：路由所选配置版本引用的渠道按 A 钉住的值发请求。
     *
     * @throws Exception 启动假模型或读取请求体失败
     */
    @Test
    void shouldKeepTheRoutedVersionChannelPinnedWhenAnotherInstanceTakesOver() throws Exception {
        try (StarterFakeModelServer serverA = StarterFakeModelServer.start();
                StarterFakeModelServer serverB = StarterFakeModelServer.start()) {
            RunId runId = admitAndStall(serverA, FIRST_MODEL_CALL, reactAgent(null), this::routedStart, routing(),
                    pinned("default", serverA, "model-a", "high", "0.3", "1000", "40000", "sk-live-a"),
                    pinned("version-channel", serverA, "model-v", "max", "0.1", "900", "40000", "sk-live-a"));

            serverB.enqueue(finalSse(ANSWER));
            RunRecord finished = takeOver(runId, reactAgent(null), routing(),
                    drifted("default", serverB, "model-x", "low", "1.5", "500", "8000", "sk-live-b"),
                    drifted("version-channel", serverB, "model-w", "low", "2.0", "100", "8000", "sk-live-b"));

            assertThat(finished.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(serverB.requests()).hasSize(1);
            Map<String, Object> body = body(serverB.requests().get(0));
            assertModelParams(body, "model-v", "max", 0.1D, 900);
            assertThat(messagesText(body)).contains(VERSION_PROMPT);
        }
    }

    /**
     * 原渠道在 B 上已经下线：接管后不发任何请求，运行以已登记的恢复失败结束。
     *
     * @throws Exception 启动假模型失败
     */
    @Test
    void shouldStopBeforeAnyModelCallWhenThePinnedChannelIsGoneOnTheTakingOverInstance() throws Exception {
        try (StarterFakeModelServer serverA = StarterFakeModelServer.start();
                StarterFakeModelServer serverB = StarterFakeModelServer.start()) {
            RunId runId = admitAndStall(serverA, FIRST_MODEL_CALL, reactAgent(null), this::routedStart, routing(),
                    pinned("default", serverA, "model-a", "high", "0.3", "1000", "40000", "sk-live-a"),
                    pinned("version-channel", serverA, "model-v", "max", "0.1", "900", "40000", "sk-live-a"));

            RunRecord finished = takeOver(runId, reactAgent(null),
                    drifted("default", serverB, "model-x", "low", "1.5", "500", "8000", "sk-live-b"));

            assertRecoveryFailed(finished);
            assertThat(serverB.requests()).isEmpty();
        }
    }

    /**
     * 工具参数结构在 B 上变了：接管后不发任何请求，运行以已登记的恢复失败结束。
     *
     * @throws Exception 启动假模型失败
     */
    @Test
    void shouldStopBeforeAnyModelCallWhenTheToolSchemaChangedOnTheTakingOverInstance() throws Exception {
        try (StarterFakeModelServer serverA = StarterFakeModelServer.start();
                StarterFakeModelServer serverB = StarterFakeModelServer.start()) {
            RunId runId = admitAndStall(serverA, FIRST_MODEL_CALL, reactAgent("echo"),
                    client -> client.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION)),
                    context -> context.withBean(TextEcho.class, TextEcho::new),
                    pinned("default", serverA, "model-a", "high", "0.3", "1000", "40000", "sk-live-a"));

            RunRecord finished = takeOver(runId, reactAgent("echo"),
                    context -> context.withBean(ContentEcho.class, ContentEcho::new),
                    drifted("default", serverB, "model-b", "low", "1.5", "500", "8000", "sk-live-b"));

            assertRecoveryFailed(finished);
            assertThat(serverB.requests()).isEmpty();
        }
    }

    /**
     * 凭据轮换：换了凭据的实例给同样的配置算出同一个哈希，Authorization 随轮换变化；
     * 快照、日志与只读实跑回放报告都不含密钥与端点地址，回放的实时调用也用钉住的值。
     *
     * @throws Exception 启动假模型或读取请求体失败
     */
    @Test
    void shouldKeepTheHashWhenCredentialsRotateAndKeepKeysOutOfSnapshotsLogsAndReports() throws Exception {
        String firstKey = "sk-live-0001";
        String rotatedKey = "sk-live-0002";
        ListAppender<ILoggingEvent> logs = attachLogCapture();
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueue(finalSse(ANSWER));
            server.enqueue(finalSse(ANSWER));
            Completed first = completeAndReplay(server, firstKey);
            server.enqueue(finalSse(ANSWER));
            server.enqueue(finalSse(ANSWER));
            Completed rotated = completeAndReplay(server, rotatedKey);

            List<StarterFakeModelServer.RecordedRequest> requests = server.requests();
            assertThat(requests).hasSize(4);
            assertThat(requests.get(0).headers().get(AUTHORIZATION)).isEqualTo("Bearer " + firstKey);
            assertThat(requests.get(2).headers().get(AUTHORIZATION)).isEqualTo("Bearer " + rotatedKey);
            assertThat(rotated.hash()).isEqualTo(first.hash());
            for (StarterFakeModelServer.RecordedRequest request : requests) {
                assertModelParams(body(request), "model-a", "high", 0.3D, 1000);
                assertThat(body(request).get("messages").toString()).contains(QUESTION);
            }
            String snapshotJson = first.snapshotJson() + rotated.snapshotJson();
            String reportJson = first.reportJson() + rotated.reportJson();
            assertThat(snapshotJson).doesNotContain(firstKey, rotatedKey, "Bearer", server.baseUri().toString());
            assertThat(reportJson).doesNotContain(firstKey, rotatedKey, "Bearer", server.baseUri().toString());
            assertThat(logs.list).extracting(ILoggingEvent::getFormattedMessage)
                    .noneMatch(line -> line.contains(firstKey) || line.contains(rotatedKey)
                            || line.contains("Bearer"));
        } finally {
            detachLogCapture(logs);
        }
    }

    /**
     * 在受理实例上发起一次运行：假服务收到指定序号的模型请求后关闭上下文，运行停在模型调用途中，被优雅停机写回排队。
     *
     * @param server         受理实例的假模型服务
     * @param heldRequest    要挂起的请求序号，从一开始数
     * @param agent          智能体配置项
     * @param start          发起运行的方式
     * @param extra          额外的上下文定制，例如登记工具或路由
     * @param channels       受理实例的渠道配置项
     * @return 被受理的运行标识
     */
    private RunId admitAndStall(StarterFakeModelServer server, int heldRequest, List<String> agent,
            Function<AgentClient, RunHandle> start, Function<ApplicationContextRunner, ApplicationContextRunner> extra,
            List<String>... channels) {
        List<String> properties = new ArrayList<>(agent);
        properties.add("holdfast.recovery.enabled=false");
        addAll(properties, channels);
        server.holdRequest(heldRequest);
        AtomicReference<RunId> runId = new AtomicReference<>();
        extra.apply(runner.withPropertyValues(properties.toArray(String[]::new))).run(context -> {
            assertThat(context).hasNotFailed();
            runId.set(start.apply(context.getBean(AgentClient.class)).runId());
            assertThat(server.awaitRequests(heldRequest, WAIT)).as("受理实例的模型请求到达假服务").isTrue();
        });
        assertThat(runId.get()).isNotNull();
        assertThat(store.run(runId.get()).orElseThrow().status()).as("优雅停机把运行写回排队")
                .isEqualTo(RunStatus.QUEUED);
        return runId.get();
    }

    /**
     * 不带额外定制的受理。
     *
     * @param server      受理实例的假模型服务
     * @param heldRequest 要挂起的请求序号
     * @param agent       智能体配置项
     * @param start       发起运行的方式
     * @param channels    受理实例的渠道配置项
     * @return 被受理的运行标识
     */
    private RunId admitAndStall(StarterFakeModelServer server, int heldRequest, List<String> agent,
            Function<AgentClient, RunHandle> start, List<String>... channels) {
        return admitAndStall(server, heldRequest, agent, start, Function.identity(), channels);
    }

    /**
     * 一次带实验信号的路由启动。
     *
     * @param client 内核门面
     * @return 运行句柄
     */
    private RunHandle routedStart(AgentClient client) {
        return client.start(new RoutedRunSpec(CALLER, QUESTION, null, null, null, new RequestSignal("experiment")));
    }

    /**
     * 登记路由器与配置版本 v2，把实验流量路由到引用 version-channel 的定义。
     *
     * @return 上下文定制
     */
    private static Function<ApplicationContextRunner, ApplicationContextRunner> routing() {
        AgentDefinition version = AgentDefinition.builder().key(AGENT_KEY).systemPrompt(VERSION_PROMPT)
                .modelChannel("version-channel").budget(new Budget(4, 4, 4000L, Duration.ofMinutes(2))).build();
        return context -> context.withBean(RequestRouter.class, () -> (signal, callerRef, scopeRef) ->
                new RouteDecision(AGENT_KEY, "v2", null, "实验"))
                .withBean(ConfigVersion.class, () -> new ConfigVersion("v2", version));
    }

    /**
     * 让接管实例接手并等到运行进入终态。
     *
     * @param runId      运行标识
     * @param agent      智能体配置项
     * @param extra      额外的上下文定制
     * @param channels   接管实例的渠道配置项
     * @return 终态运行记录
     */
    private RunRecord takeOver(RunId runId, List<String> agent,
            Function<ApplicationContextRunner, ApplicationContextRunner> extra, List<String>... channels) {
        List<String> properties = new ArrayList<>(agent);
        properties.add("holdfast.recovery.enabled=true");
        properties.add("holdfast.recovery.scan-interval=100ms");
        addAll(properties, channels);
        extra.apply(runner.withPropertyValues(properties.toArray(String[]::new))).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(awaitTerminal(runId)).as("接管实例把运行推进到终态").isTrue();
        });
        return store.run(runId).orElseThrow();
    }

    /**
     * 不带额外定制的接管。
     *
     * @param runId    运行标识
     * @param agent    智能体配置项
     * @param channels 接管实例的渠道配置项
     * @return 终态运行记录
     */
    private RunRecord takeOver(RunId runId, List<String> agent, List<String>... channels) {
        return takeOver(runId, agent, Function.identity(), channels);
    }

    /**
     * 跑完一次运行并用只读实跑模式回放一次，两次都真实请求假服务。
     *
     * @param server 假模型服务
     * @param apiKey 本实例的凭据
     * @return 运行钉住的哈希、快照 JSON 与回放报告 JSON
     */
    private Completed completeAndReplay(StarterFakeModelServer server, String apiKey) throws Exception {
        AtomicReference<Completed> result = new AtomicReference<>();
        List<String> properties = new ArrayList<>(reactAgent(null));
        properties.add("holdfast.recovery.enabled=false");
        properties.addAll(pinned("default", server, "model-a", "high", "0.3", "1000", "40000", apiKey));
        runner.withPropertyValues(properties.toArray(String[]::new)).run(context -> {
            assertThat(context).hasNotFailed();
            RunHandle handle = context.getBean(AgentClient.class).open(SessionSpec.of(AGENT_KEY, CALLER))
                    .send(Message.of(QUESTION));
            assertThat(awaitTerminal(handle.runId())).isTrue();
            RunRecord record = store.run(handle.runId()).orElseThrow();
            assertThat(record.status()).isEqualTo(RunStatus.COMPLETED);
            ReplayReport report = context.getBean(OperationsClient.class)
                    .replay(handle.runId(), ReplayMode.READ_ONLY_LIVE, null, null);
            assertThat(report.status()).as("只读实跑回放完成").isEqualTo(RunStatus.COMPLETED);
            JsonCodec codec = context.getBean(JsonCodec.class);
            result.set(new Completed(record.configHash(), codec.encode(store.configSnapshot(record.configHash())
                    .orElseThrow()), json.writeValueAsString(report)));
        });
        return result.get();
    }

    /**
     * 轮询到运行进入终态。
     *
     * @param runId 运行标识
     * @return 时限内进入终态时为 true
     * @throws InterruptedException 等待被中断
     */
    private boolean awaitTerminal(RunId runId) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline && !store.run(runId).orElseThrow().status().terminal()) {
            Thread.sleep(POLL_MILLIS);
        }
        return store.run(runId).orElseThrow().status().terminal();
    }

    /**
     * 解析一次请求的正文。
     *
     * @param request 假服务端记录的请求
     * @return 正文对象
     * @throws Exception 正文不是合法 JSON
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> body(StarterFakeModelServer.RecordedRequest request) throws Exception {
        return json.readValue(request.body(), Map.class);
    }

    /**
     * 直接核对请求体里的模型名与三项生成参数：省略的字段不出现，具体值原样出现。
     *
     * @param body        请求正文
     * @param model       期望的模型名
     * @param effort      期望的 reasoning_effort，为空表示不应出现
     * @param temperature 期望的 temperature，为空表示不应出现
     * @param maxTokens   期望的 max_tokens，为空表示不应出现
     */
    private static void assertModelParams(Map<String, Object> body, String model, String effort, Double temperature,
            Integer maxTokens) {
        assertThat(body.get("model")).isEqualTo(model);
        assertThat(body.containsKey("reasoning_effort")).as("reasoning_effort 有无").isEqualTo(effort != null);
        assertThat(body.containsKey("temperature")).as("temperature 有无").isEqualTo(temperature != null);
        assertThat(body.containsKey("max_tokens")).as("max_tokens 有无").isEqualTo(maxTokens != null);
        if (effort != null) {
            assertThat(body.get("reasoning_effort")).isEqualTo(effort);
        }
        if (temperature != null) {
            assertThat(((Number) body.get("temperature")).doubleValue()).isEqualTo(temperature);
        }
        if (maxTokens != null) {
            assertThat(((Number) body.get("max_tokens")).intValue()).isEqualTo(maxTokens);
        }
    }

    /**
     * 请求体里全部消息的正文拼在一起。
     *
     * @param body 请求正文
     * @return 全部正文
     */
    private static String messagesText(Map<String, Object> body) {
        StringBuilder text = new StringBuilder();
        for (Object message : (List<?>) body.get("messages")) {
            text.append(((Map<?, ?>) message).get("content")).append('\n');
        }
        return text.toString();
    }

    /**
     * 请求体里工具结果消息的正文。
     *
     * @param body 请求正文
     * @return 工具结果正文，没有时为空
     */
    private static String toolResultContent(Map<String, Object> body) {
        for (Object message : (List<?>) body.get("messages")) {
            Map<?, ?> map = (Map<?, ?>) message;
            if ("tool".equals(map.get("role"))) {
                return (String) map.get("content");
            }
        }
        return null;
    }

    /**
     * 运行以已登记的恢复失败结束：终态为失败、结束原因是恢复失败、没有续跑条目。
     *
     * @param finished 终态运行记录
     */
    private void assertRecoveryFailed(RunRecord finished) {
        assertThat(finished.status()).isEqualTo(RunStatus.FAILED);
        assertThat(finished.finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
        assertThat(store.entries(finished.sessionId(), 0L)).extracting(Entry::type)
                .doesNotContain(EntryType.RUN_RESUMED);
    }

    /**
     * 运行钉住的快照经生产编解码器编码后的文本。
     *
     * @param record 运行记录
     * @return 快照 JSON
     */
    private String snapshotJsonOf(RunRecord record) {
        return new JacksonJsonCodec(json).encode(store.configSnapshot(record.configHash()).orElseThrow());
    }

    /**
     * 受理实例的渠道配置项。
     *
     * @param channel     渠道名
     * @param server      模型服务
     * @param model       模型名
     * @param effort      思考强度，可以为空
     * @param temperature 温度，可以为空
     * @param maxOutput   最大输出，可以为空
     * @param window      上下文窗口
     * @param apiKey      凭据
     * @return 配置项列表
     */
    private static List<String> pinned(String channel, StarterFakeModelServer server, String model, String effort,
            String temperature, String maxOutput, String window, String apiKey) {
        return channel(channel, server, model, effort, temperature, maxOutput, window, apiKey);
    }

    /**
     * 接管实例的渠道配置项；与受理实例区分命名只是为了在用例里一眼看出两侧，字段含义相同。
     *
     * @param channel     渠道名
     * @param server      模型服务
     * @param model       模型名
     * @param effort      思考强度，可以为空
     * @param temperature 温度，可以为空
     * @param maxOutput   最大输出，可以为空
     * @param window      上下文窗口
     * @param apiKey      凭据
     * @return 配置项列表
     */
    private static List<String> drifted(String channel, StarterFakeModelServer server, String model, String effort,
            String temperature, String maxOutput, String window, String apiKey) {
        return channel(channel, server, model, effort, temperature, maxOutput, window, apiKey);
    }

    /**
     * 一个模型渠道的配置项，省略的字段不出现。
     *
     * @param channel     渠道名
     * @param server      模型服务
     * @param model       模型名
     * @param effort      思考强度，可以为空
     * @param temperature 温度，可以为空
     * @param maxOutput   最大输出，可以为空
     * @param window      上下文窗口
     * @param apiKey      凭据
     * @return 配置项列表
     */
    private static List<String> channel(String channel, StarterFakeModelServer server, String model, String effort,
            String temperature, String maxOutput, String window, String apiKey) {
        List<String> properties = new ArrayList<>();
        String prefix = "holdfast.models." + channel + ".";
        properties.add(prefix + "provider=openai-compatible");
        properties.add(prefix + "base-url=" + server.baseUri());
        properties.add(prefix + "api-key=" + apiKey);
        properties.add(prefix + "model=" + model);
        properties.add(prefix + "context-window=" + window);
        if (effort != null) {
            properties.add(prefix + "reasoning-effort=" + effort);
        }
        if (temperature != null) {
            properties.add(prefix + "temperature=" + temperature);
        }
        if (maxOutput != null) {
            properties.add(prefix + "max-output-tokens=" + maxOutput);
        }
        return properties;
    }

    /**
     * 把若干组渠道配置项接到属性列表后面。
     *
     * @param properties 属性列表
     * @param channels   渠道配置项
     */
    @SafeVarargs
    private static void addAll(List<String> properties, List<String>... channels) {
        for (List<String> channel : channels) {
            properties.addAll(channel);
        }
    }

    /**
     * 一个 ReAct 智能体，模型渠道为 default，工具白名单只有零或一个工具。
     *
     * @param tool 工具名，为空时不配置白名单
     * @return 配置项列表
     */
    private static List<String> reactAgent(String tool) {
        List<String> properties = agent("react");
        if (tool != null) {
            properties.add("holdfast.agents.assistant.tools[0]=" + tool);
        }
        return properties;
    }

    /**
     * 一个链式智能体：两个阶段分别引用 stage-a 与 stage-b。
     *
     * @return 配置项列表
     */
    private static List<String> chainedAgent() {
        List<String> properties = agent("chained");
        properties.add("holdfast.agents.assistant.chained.stages[0].name=one");
        properties.add("holdfast.agents.assistant.chained.stages[0].model=stage-a");
        properties.add("holdfast.agents.assistant.chained.stages[0].system-prompt=第一步");
        properties.add("holdfast.agents.assistant.chained.stages[1].name=two");
        properties.add("holdfast.agents.assistant.chained.stages[1].model=stage-b");
        properties.add("holdfast.agents.assistant.chained.stages[1].system-prompt=第二步");
        return properties;
    }

    /**
     * 一个 DAG 智能体：单个模型节点引用渠道 draft。
     *
     * @return 配置项列表
     */
    private static List<String> dagAgent() {
        List<String> properties = agent("dag");
        properties.add("holdfast.agents.assistant.dag.nodes[0].id=draft");
        properties.add("holdfast.agents.assistant.dag.nodes[0].type=model");
        properties.add("holdfast.agents.assistant.dag.nodes[0].ref=draft");
        properties.add("holdfast.agents.assistant.dag.nodes[0].output-key=draft");
        return properties;
    }

    /**
     * 智能体的公共配置：提示词、渠道、模式与预算。
     *
     * @param mode 编排模式
     * @return 配置项列表
     */
    private static List<String> agent(String mode) {
        List<String> properties = new ArrayList<>();
        properties.add("holdfast.agents.assistant.system-prompt=" + PROMPT);
        properties.add("holdfast.agents.assistant.model=default");
        properties.add("holdfast.agents.assistant.mode=" + mode);
        properties.add("holdfast.agents.assistant.budget.max-turns=6");
        properties.add("holdfast.agents.assistant.budget.max-tool-calls=6");
        properties.add("holdfast.agents.assistant.budget.max-tokens=40000");
        properties.add("holdfast.agents.assistant.budget.max-wall-clock=2m");
        return properties;
    }

    /**
     * 把根记录器上的全部日志收进内存。
     *
     * @return 日志收集器
     */
    private static ListAppender<ILoggingEvent> attachLogCapture() {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).addAppender(appender);
        return appender;
    }

    /**
     * 摘掉日志收集器。
     *
     * @param appender 日志收集器
     */
    private static void detachLogCapture(ListAppender<ILoggingEvent> appender) {
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).detachAppender(appender);
        appender.stop();
    }

    /**
     * 假服务回应最终答案。
     *
     * @param text 回答文本
     * @return 事件流正文
     */
    private static String finalSse(String text) {
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + text + "\"},\"finish_reason\":null}]}")
                + data("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}")
                + data("{\"choices\":[],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":3}}")
                + DONE;
    }

    /**
     * 假服务回应一条工具调用。
     *
     * @param name      工具名
     * @param arguments 参数 JSON 文本
     * @return 事件流正文
     */
    private static String toolCallSse(String name, String arguments) {
        String encoded = arguments.replace("\\", "\\\\").replace("\"", "\\\"");
        String call = "{\"index\":0,\"id\":\"call-1\",\"type\":\"function\",\"function\":"
                + "{\"name\":\"" + name + "\",\"arguments\":\"" + encoded + "\"}}";
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[" + call
                + "]},\"finish_reason\":null}]}")
                + data("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}")
                + data("{\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}")
                + DONE;
    }

    /**
     * 一条事件流数据帧。
     *
     * @param payload 数据正文
     * @return 事件流片段
     */
    private static String data(String payload) {
        return "data: " + payload + "\n\n";
    }

    /**
     * 一次跑完并回放的运行。
     *
     * @param hash         运行钉住的配置快照哈希
     * @param snapshotJson 快照 JSON
     * @param reportJson   回放报告 JSON
     */
    private record Completed(ConfigSnapshotHash hash, String snapshotJson, String reportJson) {
    }

    /**
     * 参数名为 text 的回显工具。
     */
    static final class TextEcho {

        /**
         * 回显文本。
         *
         * @param text 文本
         * @return 回显
         */
        @AgentTool(name = "echo", description = "回显")
        public String echo(@ToolParam("文本") String text) {
            return "echo:" + text;
        }
    }

    /**
     * 参数名为 content 的回显工具：与 TextEcho 同名不同结构。
     */
    static final class ContentEcho {

        /**
         * 回显内容。
         *
         * @param content 内容
         * @return 回显
         */
        @AgentTool(name = "echo", description = "另一个回显")
        public String echo(@ToolParam("内容") String content) {
            return "echo:" + content;
        }
    }

    /**
     * 返回固定长文本的工具。
     */
    static final class BigTool {

        /** 工具返回的正文。 */
        private final String text;

        /**
         * 用固定正文构造。
         *
         * @param text 正文
         */
        BigTool(String text) {
            this.text = text;
        }

        /**
         * 返回固定正文。
         *
         * @return 正文
         */
        @AgentTool(name = "big", description = "返回长文本")
        public String big() {
            return text;
        }
    }
}
