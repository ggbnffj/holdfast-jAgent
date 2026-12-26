package io.github.ggbnffj.compatibility.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.TaskClient;
import io.github.ggbnffj.holdfast.TelemetryListener;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.AdmissionPermissionPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalNotifier;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.model.openai.ModelDiagnostics;
import io.github.ggbnffj.holdfast.model.openai.OpenAiChannelPolicy;
import io.github.ggbnffj.holdfast.model.openai.OpenAiCompatibleModel;
import io.github.ggbnffj.holdfast.model.openai.OpenAiModelConfig;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.CredentialProvider;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.routing.ConfigVersion;
import io.github.ggbnffj.holdfast.routing.RequestRouter;
import io.github.ggbnffj.holdfast.routing.RouteDecision;
import io.github.ggbnffj.holdfast.routing.RequestSignal;
import io.github.ggbnffj.holdfast.routing.VariantAssigner;
import io.github.ggbnffj.holdfast.springboot.HoldfastProperties;
import io.github.ggbnffj.holdfast.web.CallerResolver;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

import java.net.URI;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * 二期最小客户端与自定义扩展：用二期 BOM 编译，验证旧模型构造、旧配置绑定与扩展点实现。
 *
 * 职责说明：
 * 以普通宿主方式启动真实自动装配，只通过公开门面、端口与扩展点接入；不连接数据库与模型服务。
 * 编译产物不重编即可在候选运行时上直接运行，脚本据此验证二进制兼容；同一份源码也能对候选重编。
 *
 * 约束说明：
 * 只使用公开面类型；执行存储与模型调用都是内存替身或装配期对象，不发起网络与数据库访问。
 *
 * @author liushuo
 * @date 2026/12/26
 */
public final class CompatibilityClientMain {

    private static final Duration BUDGET_WALL_CLOCK = Duration.ofSeconds(30);

    private static final Duration MODEL_TIMEOUT = Duration.ofSeconds(5);

    private static final int EXECUTOR_MAX_RUNS = 4;

    private static final int QUEUE_LIMIT = 4;

    private static final int BUDGET_MAX_TURNS = 4;

    private static final int BUDGET_MAX_TOOL_CALLS = 8;

    private static final long BUDGET_MAX_TOKENS = 2000L;

    private static final int TOOL_RESULT_MAX_BYTES = 65536;

    private static final int PARALLELISM = 2;

    private static final int QUOTA_DEFAULT_RUNS = 100;

    private static final long QUOTA_DEFAULT_TOKENS = 100000L;

    private static final int QUOTA_DEFAULT_CONCURRENCY = 2;

    private static final long QUOTA_ESTIMATE_TOKENS = 512L;

    private static final int LEASE_TTL_SECONDS = 20;

    private static final int APPROVAL_TIMEOUT_MINUTES = 2;

    /**
     * 工具类，不允许实例化。
     */
    private CompatibilityClientMain() {
    }

    /**
     * 入口：依次验证旧模型构造、旧配置绑定与扩展点，并打印通过标记。
     *
     * @param args 命令行参数，未使用
     */
    public static void main(String[] args) {
        verifyOldModelConstruction();
        System.out.println("PASS old-model-construction");
        verifyConfigBindingAndExtensions();
        System.out.println("COMPAT CLIENT OK runtime=" + runtimeLocation());
    }

    /**
     * 校验条件成立，不成立时以明确原因失败。
     *
     * @param condition 条件
     * @param message   失败说明
     */
    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException("兼容性检查失败：" + message);
        }
    }

    /**
     * 校验对象存在，不存在时以明确原因失败。
     *
     * @param value   对象
     * @param message 失败说明
     */
    private static void requireNotNull(Object value, String message) {
        require(value != null, message);
    }

    /**
     * 用旧构造器与旧静态工厂构造核心公开类型。
     *
     * @return 一份智能体定义，供配置版本复用
     */
    public static AgentDefinition assistantDefinition() {
        Budget budget = new Budget(BUDGET_MAX_TURNS, BUDGET_MAX_TOOL_CALLS, BUDGET_MAX_TOKENS, BUDGET_WALL_CLOCK);
        return new AgentDefinition("assistant", "你是兼容性客户端。", "default", Set.of("lookupOrder"),
                OrchestrationMode.REACT, budget, BusyPolicy.FOLLOW_UP, 3);
    }

    /**
     * 验证旧模型构造可用。
     */
    private static void verifyOldModelConstruction() {
        AgentDefinition definition = assistantDefinition();
        require(definition.key().equals("assistant"), "旧构造器应保留智能体键");
        require(definition.mode() == OrchestrationMode.REACT, "旧构造器应保留编排模式");

        Budget budget = new Budget(4, 8, 2000L, BUDGET_WALL_CLOCK);
        require(budget.maxTurns() == 4, "预算应保留回合上限");

        ConfigSnapshot snapshot = new ConfigSnapshot(new ConfigSnapshotHash("compat-hash-1"), "assistant",
                "你是兼容性客户端。", "default", List.of("lookupOrder"), "REACT", 4, 8, 2000L, BUDGET_WALL_CLOCK,
                "FOLLOW_UP", 3, Map.of("lookupOrder", "schema-1"), Map.of());
        require(snapshot.parallelism() == AgentDefinition.DEFAULT_PARALLELISM, "旧快照构造器应使用默认并行度");

        SessionSpec sessionSpec = SessionSpec.of("assistant", "alice");
        Message message = Message.of("你好", "req-1");
        RunSpec runSpec = RunSpec.builder().agent("assistant").caller("alice").input("你好").requestId("req-1")
                .scopeRef("tenant-a").build();
        require(sessionSpec.agentKey().equals("assistant"), "会话规格应保留智能体键");
        require(message.requestId().equals("req-1"), "消息应保留请求标识");
        require(runSpec.scopeRef().equals("tenant-a"), "运行规格应保留作用域");

        CredentialProvider credentials = channel -> Optional.of("rotated-key");
        OpenAiModelConfig config = new OpenAiModelConfig("default", URI.create("http://127.0.0.1:1/v1"),
                "compat-model", "compat-key");
        OpenAiCompatibleModel model = new OpenAiCompatibleModel(config, new JacksonCodec(), ModelDiagnostics.NONE,
                credentials, OpenAiChannelPolicy.defaults(), MODEL_TIMEOUT);
        requireNotNull(model, "模型适配器应能通过旧公开构造器创建");
    }

    /**
     * 用旧配置启动真实自动装配，验证配置绑定与扩展点 Bean 被接受。
     */
    private static void verifyConfigBindingAndExtensions() {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(CompatHostConfiguration.class)
                .web(WebApplicationType.NONE)
                .properties(hostProperties())
                .run()) {
            HoldfastProperties properties = context.getBean(HoldfastProperties.class);
            require(properties.models().get("default").model().equals("compat-model"), "模型渠道应绑定");
            require(properties.models().get("default").apiKey().equals("compat-key"), "模型密钥应绑定");
            require(properties.models().get("default").contextWindow() == 16000, "上下文窗口应绑定");
            require(properties.agents().get("assistant").budget().maxTurns() == BUDGET_MAX_TURNS, "预算应绑定");
            require(properties.agents().get("assistant").tools().equals(List.of("lookupOrder")), "工具白名单应绑定");
            require(properties.executor().maxConcurrentRuns() == EXECUTOR_MAX_RUNS, "并发上限应绑定");
            require(properties.session().queueLimit() == QUEUE_LIMIT, "队列上限应绑定");
            require(properties.lease().ttl().equals(Duration.ofSeconds(LEASE_TTL_SECONDS)), "租约应绑定");
            require(properties.tools().resultMaxBytes() == TOOL_RESULT_MAX_BYTES, "工具结果上限应绑定");
            require(properties.tools().parallelReadOnlyLimit() == PARALLELISM, "并行只读上限应绑定");
            require(properties.approval().timeout().equals(Duration.ofMinutes(APPROVAL_TIMEOUT_MINUTES)),
                    "审批超时应绑定");
            require(properties.replay().retention().equals(Duration.ofDays(7)), "回放保留期应绑定");
            require(properties.dag().parallelism() == PARALLELISM, "DAG 并行度应绑定");
            require(properties.quota().enabled(), "配额开关应绑定");
            require(properties.quota().defaultRuns() == QUOTA_DEFAULT_RUNS, "配额运行次数应绑定");
            require(properties.quota().defaultTokens() == QUOTA_DEFAULT_TOKENS, "配额 token 应绑定");
            require(properties.quota().defaultConcurrency() == QUOTA_DEFAULT_CONCURRENCY, "配额并发应绑定");
            require(properties.quota().estimateTokens() == QUOTA_ESTIMATE_TOKENS, "配额估算 token 应绑定");
            require(properties.tablesPrefix().equals("compat"), "表前缀应绑定");
            System.out.println("PASS config-binding");

            AgentClient client = context.getBean(AgentClient.class);
            requireNotNull(client, "应装配门面");
            requireNotNull(context.getBean(TaskClient.class), "应装配任务门面");
            requireNotNull(context.getBean(OperationsClient.class), "应装配管理操作门面");
            requireNotNull(context.getBean(ToolPermissionPolicy.class), "应装配工具权限策略");
            requireNotNull(context.getBean(AdmissionPermissionPolicy.class), "应装配受理权限策略");
            ApprovalPolicy approvalPolicy = context.getBean(ApprovalPolicy.class);
            ApprovalNotifier approvalNotifier = context.getBean(ApprovalNotifier.class);
            RequestRouter router = context.getBean(RequestRouter.class);
            ConfigVersion version = context.getBean(ConfigVersion.class);
            VariantAssigner assigner = context.getBean(VariantAssigner.class);
            TelemetryListener telemetry = context.getBean("compatTelemetryListener", TelemetryListener.class);
            CredentialProvider credentials = context.getBean(CredentialProvider.class);
            CallerResolver callers = context.getBean(CallerResolver.class);
            requireNotNull(approvalPolicy, "应装配审批策略");
            requireNotNull(approvalNotifier, "应装配审批通知");
            requireNotNull(router, "应装配请求路由器");
            requireNotNull(version, "应装配配置版本");
            requireNotNull(assigner, "应装配 A/B 分配器");
            requireNotNull(telemetry, "应装配遥测监听器");
            requireNotNull(credentials, "应装配凭据提供者");
            requireNotNull(callers, "应装配调用者解析");

            RouteDecision decision = router.route(new RequestSignal("compat"), "alice", "tenant-a");
            require(decision.agentKey().equals("assistant"), "路由器应返回配置的智能体");
            require(version.version().equals("v1"), "配置版本名应保留");
            require(credentials.resolve("default").orElseThrow().equals("compat-key"), "凭据提供者应返回密钥");
            require(assigner.assign("exp", "alice", List.of("a", "b")).matches("a|b"), "分配器应返回候选");

            AgentSession session = client.open(SessionSpec.of("assistant", "alice"));
            require(session.sessionId().value().equals(CompatHostConfiguration.SESSION_ID), "门面应能打开会话");
            System.out.println("PASS extension-points");
        }
    }

    private static Map<String, Object> hostProperties() {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("spring.main.web-application-type", "none");
        values.put("spring.main.banner-mode", "off");
        values.put("logging.level.root", "ERROR");
        values.put("holdfast.recovery.enabled", "false");
        values.put("holdfast.recovery.scan-interval", "0s");
        values.put("holdfast.lease.heartbeat", "0s");
        values.put("holdfast.telemetry.enabled", "false");
        values.put("holdfast.web.enabled", "false");
        values.put("holdfast.tables-prefix", "compat");
        values.put("holdfast.executor.max-concurrent-runs", String.valueOf(EXECUTOR_MAX_RUNS));
        values.put("holdfast.session.queue-limit", String.valueOf(QUEUE_LIMIT));
        values.put("holdfast.lease.ttl", LEASE_TTL_SECONDS + "s");
        values.put("holdfast.tools.timeout", "10s");
        values.put("holdfast.tools.result-max-bytes", String.valueOf(TOOL_RESULT_MAX_BYTES));
        values.put("holdfast.tools.parallel-read-only-limit", String.valueOf(PARALLELISM));
        values.put("holdfast.approval.timeout", APPROVAL_TIMEOUT_MINUTES + "m");
        values.put("holdfast.approval.default-policy", "reject");
        values.put("holdfast.replay.retention", "7d");
        values.put("holdfast.dag.parallelism", String.valueOf(PARALLELISM));
        values.put("holdfast.quota.enabled", "true");
        values.put("holdfast.quota.period", "day");
        values.put("holdfast.quota.default-runs", String.valueOf(QUOTA_DEFAULT_RUNS));
        values.put("holdfast.quota.default-tokens", String.valueOf(QUOTA_DEFAULT_TOKENS));
        values.put("holdfast.quota.default-concurrency", String.valueOf(QUOTA_DEFAULT_CONCURRENCY));
        values.put("holdfast.quota.estimate-tokens", String.valueOf(QUOTA_ESTIMATE_TOKENS));
        values.put("holdfast.quota.retention", "30d");
        values.put("holdfast.quota.fail-open", "false");
        values.put("holdfast.redis.enabled", "false");
        values.put("holdfast.tracing.enabled", "false");
        values.put("holdfast.blob.enabled", "true");
        values.put("holdfast.blob.threshold-bytes", String.valueOf(TOOL_RESULT_MAX_BYTES));
        values.put("holdfast.sink.enabled", "false");
        values.put("holdfast.sink.retention", "3d");
        values.put("holdfast.models.default.provider", "openai-compatible");
        values.put("holdfast.models.default.base-url", "http://127.0.0.1:1/v1");
        values.put("holdfast.models.default.api-key", "compat-key");
        values.put("holdfast.models.default.model", "compat-model");
        values.put("holdfast.models.default.context-window", "16000");
        values.put("holdfast.agents.assistant.system-prompt", "你是兼容性客户端。");
        values.put("holdfast.agents.assistant.model", "default");
        values.put("holdfast.agents.assistant.mode", "react");
        values.put("holdfast.agents.assistant.tools", "lookupOrder");
        values.put("holdfast.agents.assistant.budget.max-turns", String.valueOf(BUDGET_MAX_TURNS));
        values.put("holdfast.agents.assistant.budget.max-tool-calls", String.valueOf(BUDGET_MAX_TOOL_CALLS));
        values.put("holdfast.agents.assistant.budget.max-tokens", String.valueOf(BUDGET_MAX_TOKENS));
        values.put("holdfast.agents.assistant.budget.max-wall-clock", "30s");
        return values;
    }

    private static String runtimeLocation() {
        try {
            return AgentClient.class.getProtectionDomain().getCodeSource().getLocation().toString();
        } catch (RuntimeException exception) {
            return "unknown";
        }
    }

    /**
     * 兼容性客户端自带的极简 JSON 编解码端口：只用于构造模型适配器，不发起调用。
     *
     * @author liushuo
     * @date 2026/12/26
     */
    static final class JacksonCodec implements JsonCodec {

        private final ObjectMapper mapper = new ObjectMapper();

        @Override
        public String encode(Object value) {
            try {
                return mapper.writeValueAsString(value);
            } catch (com.fasterxml.jackson.core.JsonProcessingException exception) {
                throw new IllegalArgumentException("JSON 编码失败", exception);
            }
        }

        @Override
        public <T> T decode(String json, Class<T> type) {
            try {
                return mapper.readValue(json, type);
            } catch (com.fasterxml.jackson.core.JsonProcessingException exception) {
                throw new IllegalArgumentException("JSON 解码失败", exception);
            }
        }
    }
}
