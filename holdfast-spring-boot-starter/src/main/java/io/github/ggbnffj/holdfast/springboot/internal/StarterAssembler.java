package io.github.ggbnffj.holdfast.springboot.internal;

import io.github.ggbnffj.holdfast.AdmissionPermissionPolicy;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalNotifier;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.internal.runtime.RunTelemetry;
import io.github.ggbnffj.holdfast.internal.runtime.ThreadMode;
import io.github.ggbnffj.holdfast.port.BlobStore;
import io.github.ggbnffj.holdfast.port.EventBroadcast;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelPriceTable;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.TraceContextSource;
import io.github.ggbnffj.holdfast.replay.ReplayReportStore;
import io.github.ggbnffj.holdfast.routing.ConfigVersion;
import io.github.ggbnffj.holdfast.routing.RequestRouter;
import io.github.ggbnffj.holdfast.skill.SkillPolicy;
import io.github.ggbnffj.holdfast.skill.SkillSource;
import io.github.ggbnffj.holdfast.springboot.HoldfastProperties;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.util.StreamUtils;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * 把绑定好的配置翻译成内核装配：模型渠道、智能体、执行器与各项治理参数。
 *
 * 职责说明：
 * 只做翻译与缺省值补齐，不实现执行逻辑与治理规则。预算、超时、熔断等缺省值取自设计里的初始值；
 * 模型渠道的治理默认值由适配器自己的默认策略提供。系统提示词支持 classpath 等资源地址。
 *
 * 约束说明：
 * 属于 starter 内部，不在公开面上。至少需要一个模型渠道与一个智能体；智能体引用的渠道必须存在。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class StarterAssembler {

    /** 默认每实例并发运行数。 */
    private static final int DEFAULT_MAX_RUNS = 500;

    /** 默认开启自动接管。 */
    private static final boolean DEFAULT_RECOVERY_ENABLED = true;

    /** 默认租约时长。 */
    private static final Duration DEFAULT_LEASE_TTL = Duration.ofSeconds(30);

    /** 默认续租周期。 */
    private static final Duration DEFAULT_LEASE_HEARTBEAT = Duration.ofSeconds(10);

    /** 默认巡检周期。 */
    private static final Duration DEFAULT_SCAN_INTERVAL = Duration.ofSeconds(1);

    /** 默认生成中文本落库间隔。 */
    private static final Duration DEFAULT_PROGRESS_INTERVAL = Duration.ofSeconds(1);

    /** 默认取消宽限。 */
    private static final Duration DEFAULT_CANCEL_GRACE = Duration.ofSeconds(5);

    /** 默认工具超时。 */
    private static final Duration DEFAULT_TOOL_TIMEOUT = Duration.ofSeconds(30);

    /** 默认工具结果上限。 */
    private static final int DEFAULT_TOOL_RESULT_MAX_BYTES = 256 * 1024;

    /** 默认同批只读工具并行上限。 */
    private static final int DEFAULT_TOOL_PARALLELISM = 4;

    /** 默认审批超时。 */
    private static final Duration DEFAULT_APPROVAL_TIMEOUT = Duration.ofMinutes(5);

    /** 默认回放材料保留期。 */
    private static final Duration DEFAULT_REPLAY_RETENTION = Duration.ofDays(30);

    /** 渠道没有配置上下文窗口时的默认 token 数，与内核默认值一致。 */
    private static final int DEFAULT_CONTEXT_WINDOW_TOKENS = 16_000;

    /** 超时结束运行的配置值。 */
    private static final String APPROVAL_FAIL_RUN = "fail_run";

    /** 默认首字超时。 */
    private static final Duration DEFAULT_FIRST_TOKEN_TIMEOUT = Duration.ofSeconds(30);

    /** 默认空闲超时。 */
    private static final Duration DEFAULT_IDLE_TIMEOUT = Duration.ofSeconds(60);

    /** 默认总超时。 */
    private static final Duration DEFAULT_TOTAL_TIMEOUT = Duration.ofSeconds(300);

    /** 默认会话排队上限。 */
    private static final int DEFAULT_QUEUE_LIMIT = 8;

    /** 默认重启上限。 */
    private static final int DEFAULT_RESTART_LIMIT = 5;

    /** 默认回合上限。 */
    private static final int DEFAULT_MAX_TURNS = 12;

    /** 默认工具调用上限。 */
    private static final int DEFAULT_MAX_TOOL_CALLS = 40;

    /** 默认 token 预算。 */
    private static final long DEFAULT_MAX_TOKENS = 40_000L;

    /** 默认墙钟时限。 */
    private static final Duration DEFAULT_MAX_WALL_CLOCK = Duration.ofMinutes(5);

    /** 至少一个模型渠道的要求。 */
    private static final String MODELS_REQUIRED = "至少配置一个模型渠道（holdfast.models）";

    /** 至少一个智能体的要求。 */
    private static final String AGENTS_REQUIRED = "至少配置一个智能体（holdfast.agents）";

    /** 智能体引用不存在的渠道。 */
    private static final String CHANNEL_MISSING = "智能体引用了未配置的模型渠道：";

    /** 不认识的线程模式。 */
    private static final String THREAD_MODE_UNKNOWN = "不认识的执行器线程模式：";

    /** 不认识的编排模式。 */
    private static final String MODE_UNKNOWN = "只支持 react、chained 与 dag 编排模式，实际是：";

    /** 非链式模式配置了链式定义。 */
    private static final String CHAINED_MODE_REQUIRED = "只有 chained 编排模式才能配置 holdfast.agents[].chained";

    /** 非 DAG 模式配置了 DAG 定义。 */
    private static final String DAG_MODE_REQUIRED = "只有 dag 编排模式才能配置 holdfast.agents[].dag";

    /** 阶段引用了未配置的模型渠道。 */
    private static final String STAGE_CHANNEL_MISSING = "链式阶段引用了未配置的模型渠道：";

    /** DAG 模型节点引用了未配置的模型渠道。 */
    private static final String NODE_CHANNEL_MISSING = "DAG 模型节点引用了未配置的模型渠道：";

    /** 不认识的阶段门槛无效输出策略。 */
    private static final String GATE_POLICY_UNKNOWN = "不认识的门槛无效输出策略：";

    /** 不认识的繁忙策略。 */
    private static final String BUSY_UNKNOWN = "不认识的繁忙策略：";

    /** 提示词资源不存在。 */
    private static final String PROMPT_MISSING = "系统提示词资源不存在：";

    /** 提示词读取失败。 */
    private static final String PROMPT_FAILED = "读取系统提示词失败：";

    /** 默认配额保留期。 */
    private static final Duration DEFAULT_QUOTA_RETENTION = Duration.ofDays(90);

    /** 默认配额 token 估算。 */
    private static final long DEFAULT_QUOTA_ESTIMATE = 1024L;

    /** 默认遥测 sink 保留期。 */
    private static final Duration DEFAULT_SINK_RETENTION = Duration.ofDays(7);

    /** 按天配额的配置值。 */
    private static final String PERIOD_DAY = "day";

    /** 按小时配额的配置值。 */
    private static final String PERIOD_HOUR = "hour";

    /**
     * 工具类，不允许实例化。
     */
    private StarterAssembler() {
    }

    /**
     * 装配内核。
     *
     * @param properties      配置
     * @param store           执行存储
     * @param codec           JSON 编解码端口
     * @param toolBeans       带工具方法的 Bean
     * @param resources       资源加载器
     * @param admission       宿主的受理权限策略，可以为空
     * @param toolPermission  宿主的工具权限策略，可以为空
     * @param prices          单价表，可以为空
     * @param telemetry       运行遥测
     * @param emitter         遥测发射器
     * @return 内核
     */
    public static Kernel assemble(HoldfastProperties properties, ExecutionStore store, JsonCodec codec,
            List<Object> toolBeans, ResourceLoader resources, AdmissionPermissionPolicy admission,
            ToolPermissionPolicy toolPermission, ModelPriceTable prices, RunTelemetry telemetry,
            TelemetryEmitter emitter) {
        return assemble(properties, store, codec, toolBeans, resources, admission, toolPermission, prices, telemetry,
                emitter, null, null);
    }

    /**
     * 装配内核，并接入宿主提供的审批策略与审批通知。
     *
     * @param properties      配置
     * @param store           执行存储
     * @param codec           JSON 编解码端口
     * @param toolBeans       带工具方法的 Bean
     * @param resources       资源加载器
     * @param admission       宿主的受理权限策略，可以为空
     * @param toolPermission  宿主的工具权限策略，可以为空
     * @param prices          单价表，可以为空
     * @param telemetry       运行遥测
     * @param emitter         遥测发射器
     * @param approvalPolicy  宿主的审批策略，为空时用默认策略
     * @param approvalNotifier 宿主的审批通知，为空时写日志
     * @return 内核
     */
    public static Kernel assemble(HoldfastProperties properties, ExecutionStore store, JsonCodec codec,
            List<Object> toolBeans, ResourceLoader resources, AdmissionPermissionPolicy admission,
            ToolPermissionPolicy toolPermission, ModelPriceTable prices, RunTelemetry telemetry,
            TelemetryEmitter emitter, ApprovalPolicy approvalPolicy, ApprovalNotifier approvalNotifier) {
        return assemble(properties, store, codec, toolBeans, resources, admission, toolPermission, prices, telemetry,
                emitter, approvalPolicy, approvalNotifier, null, List.of());
    }

    /**
     * 装配内核，并接入宿主的请求路由器与配置版本。
     *
     * @param properties      配置
     * @param store           执行存储
     * @param codec           JSON 编解码端口
     * @param toolBeans       带工具方法的 Bean
     * @param resources       资源加载器
     * @param admission       宿主的受理权限策略，可以为空
     * @param toolPermission  宿主的工具权限策略，可以为空
     * @param prices          单价表，可以为空
     * @param telemetry       运行遥测
     * @param emitter         遥测发射器
     * @param approvalPolicy  宿主的审批策略，为空时用默认策略
     * @param approvalNotifier 宿主的审批通知，为空时写日志
     * @param requestRouter   宿主的请求路由器，可以为空
     * @param configVersions  宿主的配置版本
     * @return 内核
     */
    public static Kernel assemble(HoldfastProperties properties, ExecutionStore store, JsonCodec codec,
            List<Object> toolBeans, ResourceLoader resources, AdmissionPermissionPolicy admission,
            ToolPermissionPolicy toolPermission, ModelPriceTable prices, RunTelemetry telemetry,
            TelemetryEmitter emitter, ApprovalPolicy approvalPolicy, ApprovalNotifier approvalNotifier,
            RequestRouter requestRouter, List<ConfigVersion> configVersions) {
        return assemble(properties, store, codec, toolBeans, resources, admission, toolPermission, prices, telemetry,
                emitter, approvalPolicy, approvalNotifier, requestRouter, configVersions, Extras.none());
    }

    /**
     * 装配内核，并接入配额、大对象、广播与追踪等二期扩展点。
     *
     * @param properties      配置
     * @param store           执行存储
     * @param codec           JSON 编解码端口
     * @param toolBeans       带工具方法的 Bean
     * @param resources       资源加载器
     * @param admission       宿主的受理权限策略，可以为空
     * @param toolPermission  宿主的工具权限策略，可以为空
     * @param prices          单价表，可以为空
     * @param telemetry       运行遥测
     * @param emitter         遥测发射器
     * @param approvalPolicy  宿主的审批策略，为空时用默认策略
     * @param approvalNotifier 宿主的审批通知，为空时写日志
     * @param requestRouter   宿主的请求路由器，可以为空
     * @param configVersions  宿主的配置版本
     * @param extras          二期扩展点
     * @return 内核
     */
    public static Kernel assemble(HoldfastProperties properties, ExecutionStore store, JsonCodec codec,
            List<Object> toolBeans, ResourceLoader resources, AdmissionPermissionPolicy admission,
            ToolPermissionPolicy toolPermission, ModelPriceTable prices, RunTelemetry telemetry,
            TelemetryEmitter emitter, ApprovalPolicy approvalPolicy, ApprovalNotifier approvalNotifier,
            RequestRouter requestRouter, List<ConfigVersion> configVersions, Extras extras) {
        Objects.requireNonNull(properties, "配置不能为空");
        if (properties.models().isEmpty()) {
            throw new IllegalArgumentException(MODELS_REQUIRED);
        }
        if (properties.agents().isEmpty()) {
            throw new IllegalArgumentException(AGENTS_REQUIRED);
        }
        Extras effective = extras == null ? Extras.none() : extras;
        Duration cancelGrace = duration(properties.cancel().grace(), DEFAULT_CANCEL_GRACE);
        Kernel.Builder builder = Kernel.builder()
                .telemetry(telemetry == null ? RunTelemetry.NONE : telemetry)
                .traceSource(effective.traceSource())
                .executionStore(store)
                .jsonCodec(codec)
                .executorMode(threadMode(properties.executor().mode()))
                .maxConcurrentRuns(integer(properties.executor().maxConcurrentRuns(), DEFAULT_MAX_RUNS))
                .leaseTtl(duration(properties.lease().ttl(), DEFAULT_LEASE_TTL))
                .leaseRenewInterval(duration(properties.lease().heartbeat(), DEFAULT_LEASE_HEARTBEAT))
                .progressPersistInterval(duration(properties.progress().persistInterval(),
                        DEFAULT_PROGRESS_INTERVAL))
                .cancelGrace(cancelGrace)
                .sessionQueueLimit(integer(properties.session().queueLimit(), DEFAULT_QUEUE_LIMIT))
                .scanInterval(duration(properties.recovery().scanInterval(), DEFAULT_SCAN_INTERVAL))
                .recoveryEnabled(bool(properties.recovery().enabled(), DEFAULT_RECOVERY_ENABLED))
                .restartLimit(integer(properties.recovery().restartLimit(), DEFAULT_RESTART_LIMIT))
                .toolTimeout(duration(properties.tools().timeout(), DEFAULT_TOOL_TIMEOUT))
                .toolResultMaxBytes(integer(properties.tools().resultMaxBytes(), DEFAULT_TOOL_RESULT_MAX_BYTES))
                .toolParallelism(integer(properties.tools().parallelReadOnlyLimit(), DEFAULT_TOOL_PARALLELISM))
                .dagParallelism(integer(properties.dag().parallelism(), DEFAULT_TOOL_PARALLELISM))
                .dagNodeBudgetEnabled(bool(properties.dag().nodeBudgetEnabled(), false))
                .modelFirstTokenTimeout(duration(properties.model().firstTokenTimeout(),
                        DEFAULT_FIRST_TOKEN_TIMEOUT))
                .modelIdleTimeout(duration(properties.model().idleTimeout(), DEFAULT_IDLE_TIMEOUT))
                .modelTotalTimeout(duration(properties.model().totalTimeout(), DEFAULT_TOTAL_TIMEOUT))
                .approvalTimeout(duration(properties.approval().timeout(), DEFAULT_APPROVAL_TIMEOUT))
                .approvalTimeoutAction(approvalTimeoutAction(properties.approval().defaultPolicy()))
                .replayRetention(duration(properties.replay().retention(), DEFAULT_REPLAY_RETENTION));
        if (admission != null) {
            builder.admissionPermissionPolicy(admission);
        }
        if (requestRouter != null) {
            builder.requestRouter(requestRouter);
        }
        for (ConfigVersion version : configVersions) {
            builder.configVersion(version);
        }
        List<SkillSource> skillSources = new ArrayList<>(properties.skills().sources().size());
        for (String source : properties.skills().sources()) {
            skillSources.add(skillSource(source));
        }
        if (!skillSources.isEmpty()) {
            builder.skillSources(skillSources.toArray(SkillSource[]::new));
        }
        // 只配来源、不细分策略时保留内核的「全部技能作为白名单」默认，避免扫描到的技能被静默禁用。
        if (!properties.skills().required().isEmpty() || !properties.skills().allowed().isEmpty()
                || !properties.skills().explicitOnly().isEmpty()) {
            builder.skillPolicy(new SkillPolicy(properties.skills().required(), properties.skills().allowed(),
                    properties.skills().explicitOnly()));
        }
        if (toolPermission != null) {
            builder.toolPermissionPolicy(toolPermission);
        }
        if (prices != null) {
            builder.modelPriceTable(prices);
        }
        if (approvalPolicy != null) {
            builder.approvalPolicy(approvalPolicy);
        }
        if (approvalNotifier != null) {
            builder.approvalNotifier(approvalNotifier);
        }
        if (!toolBeans.isEmpty()) {
            builder.tools(toolBeans.toArray());
        }
        if (effective.blobStore() != null) {
            builder.blobStore(effective.blobStore(), effective.blobThresholdBytes());
        }
        QuotaPolicy quotaPolicy = quotaPolicy(properties);
        if (quotaPolicy.enabled()) {
            builder.quota(quotaPolicy, effective.quotaStore());
        }
        if (effective.eventBroadcast() != null) {
            builder.eventBroadcast(effective.eventBroadcast());
        }
        if (effective.replayReportStore() != null) {
            builder.replayReportStore(effective.replayReportStore());
        }
        builder.modelChannelFactory(config -> pinnedModel(properties, config, codec, cancelGrace, emitter));
        for (Map.Entry<String, HoldfastProperties.ModelProperties> entry : properties.models().entrySet()) {
            HoldfastProperties.ModelProperties modelProperties = entry.getValue();
            ModelPort port = AdapterFactory.openAiModel(entry.getKey(), modelProperties, codec, cancelGrace,
                    emitter == null ? TelemetryEmitter.NONE : emitter);
            builder.model(entry.getKey(), port);
            Integer window = modelProperties.contextWindow();
            int effectiveWindow = window != null && window > 0 ? window : DEFAULT_CONTEXT_WINDOW_TOKENS;
            if (window != null && window > 0) {
                builder.contextWindow(entry.getKey(), window);
            }
            builder.channelConfig(new ModelChannelConfig(entry.getKey(), modelProperties.model(),
                    modelProperties.reasoningEffort(), modelProperties.temperature(),
                    modelProperties.maxOutputTokens(), effectiveWindow, ModelInputAssembler.charBudget(effectiveWindow),
                    ModelInputAssembler.PROJECTION_STRATEGY_VERSION));
        }
        for (Map.Entry<String, HoldfastProperties.AgentProperties> entry : properties.agents().entrySet()) {
            builder.agent(agent(entry.getKey(), entry.getValue(), properties, resources));
        }
        return builder.build();
    }

    /**
     * 按钉住的渠道配置还原模型端口：渠道仍在当前配置里时用当前端点与凭据提供者，模型名与生成参数取钉住值。
     *
     * @param properties     当前配置
     * @param config         钉住的渠道配置
     * @param codec          JSON 编解码端口
     * @param cancelGrace    取消宽限
     * @param emitter        遥测发射器，可以为空
     * @return 模型端口；渠道已不在配置里或无法按钉住值创建时为空
     */
    private static Optional<ModelPort> pinnedModel(HoldfastProperties properties, ModelChannelConfig config,
            JsonCodec codec, Duration cancelGrace, TelemetryEmitter emitter) {
        HoldfastProperties.ModelProperties current = properties.models().get(config.channel());
        if (current == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(AdapterFactory.openAiModelPinned(config.channel(), current, config, codec, cancelGrace,
                    emitter == null ? TelemetryEmitter.NONE : emitter));
        } catch (RuntimeException exception) {
            return Optional.empty();
        }
    }

    /**
     * 把技能来源配置翻译成来源：带 classpath: 前缀的按 classpath 读取，其余按文件系统目录。
     *
     * @param value 配置值
     * @return 技能来源
     */
    private static SkillSource skillSource(String value) {
        String location = value == null ? "" : value.strip();
        if (location.startsWith("classpath:")) {
            return SkillSource.classpath(location.substring("classpath:".length()));
        }
        if (location.startsWith("file:")) {
            return SkillSource.directory(Path.of(location.substring("file:".length())));
        }
        return SkillSource.directory(Path.of(location));
    }

    /**
     * 把一个智能体配置翻译成定义。
     *
     * @param key        智能体键
     * @param properties 智能体配置
     * @param root       整体配置
     * @param resources  资源加载器
     * @return 智能体定义
     */
    private static AgentDefinition agent(String key, HoldfastProperties.AgentProperties properties,
            HoldfastProperties root, ResourceLoader resources) {
        String channel = properties.model();
        if (channel == null || channel.isBlank()) {
            channel = root.models().size() == 1 ? root.models().keySet().iterator().next() : "default";
        }
        if (!root.models().containsKey(channel)) {
            throw new IllegalArgumentException(CHANNEL_MISSING + channel);
        }
        HoldfastProperties.BudgetProperties rawBudget = properties.budget();
        Budget budget = new Budget(integer(rawBudget.maxTurns(), DEFAULT_MAX_TURNS),
                integer(rawBudget.maxToolCalls(), DEFAULT_MAX_TOOL_CALLS),
                rawBudget.maxTokens() == null ? DEFAULT_MAX_TOKENS : rawBudget.maxTokens(),
                duration(rawBudget.maxWallClock(), DEFAULT_MAX_WALL_CLOCK));
        String busy = properties.whenBusy() == null || properties.whenBusy().isBlank()
                ? root.session().whenBusy() : properties.whenBusy();
        OrchestrationMode mode = mode(properties.mode());
        return AgentDefinition.builder()
                .key(key)
                .systemPrompt(prompt(properties.systemPrompt(), resources))
                .modelChannel(channel)
                .tools(properties.tools().toArray(new String[0]))
                .mode(mode)
                .budget(budget)
                .whenBusy(busy(busy))
                .noProgressTurns(integer(properties.noProgressTurns(),
                        AgentDefinition.DEFAULT_NO_PROGRESS_TURNS))
                .chained(chained(properties.chained(), root, mode, channel, resources))
                .dag(dag(properties.dag(), root, mode))
                .build();
    }

    /**
     * 把链式配置翻译成链式定义。
     *
     * @param raw           链式配置，可以为空
     * @param root          整体配置
     * @param mode          编排模式
     * @param defaultChannel 智能体默认的模型渠道
     * @param resources     资源加载器
     * @return 链式定义，没有配置时为空
     */
    private static ChainedDefinition chained(HoldfastProperties.ChainedProperties raw, HoldfastProperties root,
            OrchestrationMode mode, String defaultChannel, ResourceLoader resources) {
        if (raw == null) {
            return null;
        }
        if (mode != OrchestrationMode.CHAINED) {
            throw new IllegalArgumentException(CHAINED_MODE_REQUIRED);
        }
        List<ChainedDefinition.Stage> stages = new ArrayList<>(raw.stages().size());
        for (HoldfastProperties.StageProperties stage : raw.stages()) {
            String model = stage.model() == null || stage.model().isBlank() ? defaultChannel : stage.model();
            if (!root.models().containsKey(model)) {
                throw new IllegalArgumentException(STAGE_CHANNEL_MISSING + model);
            }
            stages.add(new ChainedDefinition.Stage(stage.name(), model,
                    prompt(stage.systemPrompt(), resources), Set.copyOf(stage.tools()),
                    gate(stage.gate()), Boolean.TRUE.equals(stage.skippable())));
        }
        return new ChainedDefinition(stages);
    }

    /**
     * 把阶段门槛配置翻译成门槛。
     *
     * @param raw 门槛配置，可以为空
     * @return 门槛，没有配置时为空
     */
    private static ChainedDefinition.Gate gate(HoldfastProperties.GateProperties raw) {
        if (raw == null) {
            return null;
        }
        String value = raw.onInvalid();
        ChainedDefinition.InvalidGatePolicy policy;
        if (value == null || value.isBlank() || "stay".equalsIgnoreCase(value)) {
            policy = ChainedDefinition.InvalidGatePolicy.STAY;
        } else if ("fail".equalsIgnoreCase(value)) {
            policy = ChainedDefinition.InvalidGatePolicy.FAIL;
        } else {
            throw new IllegalArgumentException(GATE_POLICY_UNKNOWN + value);
        }
        return new ChainedDefinition.Gate(raw.instruction(), Set.copyOf(raw.targets()), policy);
    }

    /**
     * 把 DAG 配置翻译成 DAG 定义。
     *
     * @param raw   DAG 配置，可以为空
     * @param root  整体配置
     * @param mode  编排模式
     * @return DAG 定义，没有配置时为空
     */
    private static DagDefinition dag(HoldfastProperties.DagPlanProperties raw, HoldfastProperties root,
            OrchestrationMode mode) {
        if (raw == null) {
            return null;
        }
        if (mode != OrchestrationMode.DAG) {
            throw new IllegalArgumentException(DAG_MODE_REQUIRED);
        }
        List<DagDefinition.Node> nodes = new ArrayList<>(raw.nodes().size());
        for (HoldfastProperties.NodeProperties node : raw.nodes()) {
            DagDefinition.NodeType type = DagDefinition.NodeType.parse(node.type());
            if (type == DagDefinition.NodeType.MODEL && !root.models().containsKey(node.ref())) {
                throw new IllegalArgumentException(NODE_CHANNEL_MISSING + node.ref());
            }
            nodes.add(new DagDefinition.Node(node.id(), type, node.ref(), dagInputs(node.inputs()), node.outputKey(),
                    Boolean.TRUE.equals(node.write()), node.timeout(), integer(node.maxRetries(), 0),
                    nodeBudget(node.budget())));
        }
        List<DagDefinition.Edge> edges = new ArrayList<>(raw.edges().size());
        for (HoldfastProperties.EdgeProperties edge : raw.edges()) {
            edges.add(new DagDefinition.Edge(edge.from(), edge.to()));
        }
        return new DagDefinition(nodes, edges);
    }

    /**
     * 翻译节点输入映射。Spring 的配置属性名不接受美元符号，宿主写成 goal 时在这里还原成 $goal。
     *
     * @param inputs 配置里的输入映射
     * @return 内核认识的输入映射
     */
    private static Map<String, String> dagInputs(Map<String, String> inputs) {
        Map<String, String> translated = new java.util.LinkedHashMap<>(inputs.size());
        for (Map.Entry<String, String> input : inputs.entrySet()) {
            String source = "goal".equals(input.getKey()) ? "$goal" : input.getKey();
            translated.put(source, input.getValue());
        }
        return translated;
    }

    /**
     * 把节点预算配置翻译成预算；没有配置任何预算项时为空。
     *
     * @param raw 预算配置，可以为空
     * @return 预算，没有配置时为空
     */
    private static Budget nodeBudget(HoldfastProperties.BudgetProperties raw) {
        if (raw == null || raw.maxTurns() == null && raw.maxToolCalls() == null && raw.maxTokens() == null
                && raw.maxWallClock() == null) {
            return null;
        }
        return new Budget(integer(raw.maxTurns(), DEFAULT_MAX_TURNS),
                integer(raw.maxToolCalls(), DEFAULT_MAX_TOOL_CALLS),
                raw.maxTokens() == null ? DEFAULT_MAX_TOKENS : raw.maxTokens(),
                duration(raw.maxWallClock(), DEFAULT_MAX_WALL_CLOCK));
    }

    /**
     * 解析线程模式。
     *
     * @param value 配置值
     * @return 线程模式
     */
    private static ThreadMode threadMode(String value) {
        if (value == null || value.isBlank() || "platform".equalsIgnoreCase(value)) {
            return ThreadMode.PLATFORM;
        }
        if ("virtual".equalsIgnoreCase(value)) {
            return ThreadMode.VIRTUAL;
        }
        throw new IllegalArgumentException(THREAD_MODE_UNKNOWN + value);
    }

    /**
     * 解析编排模式。
     *
     * @param value 配置值
     * @return 编排模式
     */
    private static OrchestrationMode mode(String value) {
        if (value == null || value.isBlank() || "react".equalsIgnoreCase(value)) {
            return OrchestrationMode.REACT;
        }
        if ("chained".equalsIgnoreCase(value)) {
            return OrchestrationMode.CHAINED;
        }
        if ("dag".equalsIgnoreCase(value)) {
            return OrchestrationMode.DAG;
        }
        throw new IllegalArgumentException(MODE_UNKNOWN + value);
    }

    /**
     * 解析繁忙策略。
     *
     * @param value 配置值
     * @return 繁忙策略
     */
    private static BusyPolicy busy(String value) {
        if (value == null || value.isBlank()) {
            return BusyPolicy.FOLLOW_UP;
        }
        String normalized = value.replace('-', '_').toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case "FOLLOW_UP", "FOLLOWUP" -> BusyPolicy.FOLLOW_UP;
            case "STEER" -> BusyPolicy.STEER;
            case "REJECT" -> BusyPolicy.REJECT;
            case "BUSY_ONLY" -> BusyPolicy.BUSY_ONLY;
            default -> throw new IllegalArgumentException(BUSY_UNKNOWN + value);
        };
    }

    /**
     * 读取系统提示词：带资源前缀时按资源读取，否则当作字面文本。
     *
     * @param value     配置值
     * @param resources 资源加载器
     * @return 提示词正文
     */
    private static String prompt(String value, ResourceLoader resources) {
        if (value == null || value.isBlank()) {
            return "";
        }
        String location = value.strip();
        boolean resourceLocation = location.startsWith("classpath:") || location.startsWith("file:")
                || location.startsWith("http:") || location.startsWith("https:");
        if (!resourceLocation) {
            return value;
        }
        Resource resource = resources.getResource(location);
        if (!resource.exists()) {
            throw new IllegalStateException(PROMPT_MISSING + location);
        }
        try (InputStream input = resource.getInputStream()) {
            return StreamUtils.copyToString(input, StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new IllegalStateException(PROMPT_FAILED + location, exception);
        }
    }

    /**
     * 取时长配置，缺失时用默认值。
     *
     * @param value    配置值
     * @param fallback 默认值
     * @return 时长
     */
    private static Duration duration(Duration value, Duration fallback) {
        return value == null ? fallback : value;
    }

    /**
     * 把审批超时策略配置翻译成收口方式，缺失或不是 fail_run 时按拒绝并继续。
     *
     * @param value 配置值
     * @return 超时收口方式
     */
    private static ApprovalPolicy.TimeoutAction approvalTimeoutAction(String value) {
        if (value == null) {
            return ApprovalPolicy.TimeoutAction.REJECT_AND_CONTINUE;
        }
        String normalized = value.strip().toLowerCase(Locale.ROOT);
        if (APPROVAL_FAIL_RUN.equals(normalized)) {
            return ApprovalPolicy.TimeoutAction.FAIL_RUN;
        }
        return ApprovalPolicy.TimeoutAction.REJECT_AND_CONTINUE;
    }

    /**
     * 取整数配置，缺失时用默认值。
     *
     * @param value    配置值
     * @param fallback 默认值
     * @return 整数
     */
    private static int integer(Integer value, int fallback) {
        return value == null ? fallback : value;
    }

    /**
     * 取布尔配置，缺失时用默认值。
     *
     * @param value    配置值
     * @param fallback 默认值
     * @return 布尔值
     */
    private static boolean bool(Boolean value, boolean fallback) {
        return value == null ? fallback : value;
    }

    /**
     * 按配额配置构造策略。未启用时返回禁用策略。
     *
     * @param properties 配置
     * @return 配额策略
     */
    private static QuotaPolicy quotaPolicy(HoldfastProperties properties) {
        HoldfastProperties.QuotaProperties quota = properties.quota();
        if (!bool(quota.enabled(), false)) {
            return QuotaPolicy.disabled();
        }
        Duration period = quotaPeriod(quota.period());
        int runs = integer(quota.defaultRuns(), 0);
        long tokens = quota.defaultTokens() == null ? 0L : quota.defaultTokens();
        int concurrency = integer(quota.defaultConcurrency(), 0);
        long estimate = quota.estimateTokens() == null ? DEFAULT_QUOTA_ESTIMATE : quota.estimateTokens();
        Duration retention = duration(quota.retention(), DEFAULT_QUOTA_RETENTION);
        Duration temporaryTtl = duration(quota.temporaryTtl(), QuotaPolicy.DEFAULT_TEMPORARY_TTL);
        Duration scanInterval = duration(quota.scanInterval(), QuotaPolicy.DEFAULT_SCAN_INTERVAL);
        return new QuotaPolicy(true, period, runs, tokens, concurrency, estimate, retention,
                bool(quota.failOpen(), false), temporaryTtl, scanInterval);
    }

    /**
     * 解析配额周期：day、hour 或 ISO-8601 时长。
     *
     * @param value 配置值
     * @return 周期
     */
    private static Duration quotaPeriod(String value) {
        if (value == null || value.isBlank()) {
            return QuotaPolicy.DEFAULT_PERIOD;
        }
        String normalized = value.strip().toLowerCase(Locale.ROOT);
        if (PERIOD_DAY.equals(normalized) || "daily".equals(normalized)) {
            return Duration.ofDays(1);
        }
        if (PERIOD_HOUR.equals(normalized) || "hourly".equals(normalized)) {
            return Duration.ofHours(1);
        }
        try {
            return Duration.parse(value.strip());
        } catch (RuntimeException exception) {
            throw new IllegalArgumentException("不认识的配额周期：" + value, exception);
        }
    }

    /**
     * 二期扩展点：追踪来源、大对象存储、配额存储、事件广播与回放报告存储。任意一项可以为空。
     *
     * @param traceSource        追踪上下文来源
     * @param blobStore          大对象存储
     * @param blobThresholdBytes 大对象转存阈值
     * @param quotaStore         配额存储
     * @param eventBroadcast     跨实例唤醒广播
     * @param replayReportStore  回放报告存储
     */
    public record Extras(TraceContextSource traceSource, BlobStore blobStore, int blobThresholdBytes,
            QuotaStore quotaStore, EventBroadcast eventBroadcast, ReplayReportStore replayReportStore) {

        /**
         * 没有回放报告存储的旧调用方式，其余扩展点照常传入。
         *
         * @param traceSource        追踪上下文来源
         * @param blobStore          大对象存储
         * @param blobThresholdBytes 大对象转存阈值
         * @param quotaStore         配额存储
         * @param eventBroadcast     跨实例唤醒广播
         */
        public Extras(TraceContextSource traceSource, BlobStore blobStore, int blobThresholdBytes,
                QuotaStore quotaStore, EventBroadcast eventBroadcast) {
            this(traceSource, blobStore, blobThresholdBytes, quotaStore, eventBroadcast, null);
        }

        /**
         * 没有扩展点。
         *
         * @return 空扩展点
         */
        public static Extras none() {
            return new Extras(TraceContextSource.NONE, null, 0, null, null, null);
        }
    }
}
