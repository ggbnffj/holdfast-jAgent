package io.github.ggbnffj.holdfast.springboot;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * 宿主在 application.yml 里写的 holdfast 配置。
 *
 * 职责说明：
 * 绑定模型渠道、智能体、执行器、会话、租约、恢复、取消、进度、工具、模型超时、存储、事件、web、表前缀、遥测，
 * 以及二期预留的审批、回放、DAG、配额、Redis、追踪与大对象各组参数。
 * 缺省字段在装配时取设计里的初始值；这里只承载值，不执行任何治理规则。
 *
 * 二期分组在对应实现票接入：审批超时 5 分钟、回放保留 30 天、DAG 并行度 4、并行只读工具上限 4、
 * 配额周期按天、Redis 默认关闭、追踪默认开启、大对象端口默认启用且阈值沿用工具结果内联上限。
 * 配额、Redis、追踪、大对象与遥测 sink 的默认值都选安全的一侧：配额与 sink 关闭，Redis 关闭，追踪开启。
 *
 * 约束说明：
 * 模型渠道与智能体都以名称为键；至少各配一个才能装配内核。类型是记录，构造时冻结映射与列表。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@ConfigurationProperties(prefix = "holdfast")
public record HoldfastProperties(Map<String, ModelProperties> models, Map<String, AgentProperties> agents,
        ExecutorProperties executor, SessionProperties session, LeaseProperties lease,
        RecoveryProperties recovery, CancelProperties cancel, ProgressProperties progress,
        ToolsProperties tools, ModelTimeoutsProperties model, StoreProperties store, EventsProperties events,
        WebProperties web, String tablesPrefix, TelemetryProperties telemetry,
        ApprovalProperties approval, ReplayProperties replay, DagProperties dag, QuotaProperties quota,
        RedisProperties redis, TracingProperties tracing, BlobProperties blob, SinkProperties sink,
        SkillsProperties skills) {

    /**
     * 冻结映射，缺失的组给一个全空对象。
     */
    public HoldfastProperties {
        models = models == null ? Map.of() : Map.copyOf(models);
        agents = agents == null ? Map.of() : Map.copyOf(agents);
        executor = executor == null ? new ExecutorProperties(null, null) : executor;
        session = session == null ? new SessionProperties(null, null) : session;
        lease = lease == null ? new LeaseProperties(null, null) : lease;
        recovery = recovery == null ? new RecoveryProperties(null, null, null) : recovery;
        cancel = cancel == null ? new CancelProperties(null) : cancel;
        progress = progress == null ? new ProgressProperties(null) : progress;
        tools = tools == null ? new ToolsProperties(null, null, null) : tools;
        model = model == null ? new ModelTimeoutsProperties(null, null, null) : model;
        store = store == null ? new StoreProperties(null, null) : store;
        events = events == null ? new EventsProperties(null) : events;
        web = web == null ? new WebProperties(null, null) : web;
        telemetry = telemetry == null ? new TelemetryProperties(null) : telemetry;
        approval = approval == null ? new ApprovalProperties(null, null) : approval;
        replay = replay == null ? new ReplayProperties(null) : replay;
        dag = dag == null ? new DagProperties(null, null) : dag;
        quota = quota == null
                ? new QuotaProperties(null, null, null, null, null, null, null, null, null, null) : quota;
        redis = redis == null ? new RedisProperties(null, null, null, null, null, null, null) : redis;
        tracing = tracing == null ? new TracingProperties(null) : tracing;
        blob = blob == null ? new BlobProperties(null, null) : blob;
        sink = sink == null ? new SinkProperties(null, null) : sink;
        skills = skills == null ? new SkillsProperties(null, null, null, null) : skills;
    }

    /**
     * 一个模型渠道的配置。
     *
     * 生成参数三项都是可选的：思考强度支持 none/low/high/max，温度限定在零到二之间的有限值，
     * 最大输出必须是正整数；未配置时请求体不出现对应字段，保持旧行为。
     * 凭据故障切换默认关闭：显式打开 credential-failover 并配置备用密钥列表 api-keys 后，
     * 主密钥与备用密钥组成同渠道凭据池，才在首个增量之前按错误类别切换凭据。
     */
    public record ModelProperties(String provider, String baseUrl, String apiKey, String model,
            Integer contextWindow, List<String> endpoints, Integer maxConcurrentCalls, Integer maxQueuedCalls,
            Duration queueWait, Integer maxEndpointSwitches, Integer circuitFailureThreshold,
            Duration circuitOpen, Integer maxRateLimitRetries, List<String> apiKeys,
            String reasoningEffort, Double temperature, Integer maxOutputTokens, Boolean credentialFailover) {

        /**
         * 冻结端点与备用密钥列表。规范构造显式标注构造绑定，旧构造只供代码直接调用。
         */
        @ConstructorBinding
        public ModelProperties {
            endpoints = endpoints == null ? List.of() : List.copyOf(endpoints);
            apiKeys = apiKeys == null ? List.of() : List.copyOf(apiKeys);
        }

        /**
         * 不带凭据故障切换开关的十六参构造，保留给按生成参数规范构造编写的宿主与测试；开关为空，按关闭处理。
         *
         * @param provider                协议
         * @param baseUrl                 根地址
         * @param apiKey                  密钥
         * @param model                   模型名
         * @param contextWindow           上下文窗口
         * @param endpoints               端点列表
         * @param maxConcurrentCalls      渠道并发上限
         * @param maxQueuedCalls          渠道等待队列上限
         * @param queueWait               等待超时
         * @param maxEndpointSwitches     最多换端点次数
         * @param circuitFailureThreshold 熔断阈值
         * @param circuitOpen             熔断时长
         * @param maxRateLimitRetries     限流重试上限
         * @param apiKeys                 备用密钥列表
         * @param reasoningEffort         思考强度
         * @param temperature             采样温度
         * @param maxOutputTokens         最大输出 token 数
         */
        public ModelProperties(String provider, String baseUrl, String apiKey, String model,
                Integer contextWindow, List<String> endpoints, Integer maxConcurrentCalls, Integer maxQueuedCalls,
                Duration queueWait, Integer maxEndpointSwitches, Integer circuitFailureThreshold,
                Duration circuitOpen, Integer maxRateLimitRetries, List<String> apiKeys,
                String reasoningEffort, Double temperature, Integer maxOutputTokens) {
            this(provider, baseUrl, apiKey, model, contextWindow, endpoints, maxConcurrentCalls, maxQueuedCalls,
                    queueWait, maxEndpointSwitches, circuitFailureThreshold, circuitOpen, maxRateLimitRetries,
                    apiKeys, reasoningEffort, temperature, maxOutputTokens, null);
        }

        /**
         * 不带生成参数与凭据故障切换的旧构造，保留给旧宿主与测试；三项生成参数都为空，请求体不出现对应字段。
         *
         * @param provider                协议
         * @param baseUrl                 根地址
         * @param apiKey                  密钥
         * @param model                   模型名
         * @param contextWindow           上下文窗口
         * @param endpoints               端点列表
         * @param maxConcurrentCalls      渠道并发上限
         * @param maxQueuedCalls          渠道等待队列上限
         * @param queueWait               等待超时
         * @param maxEndpointSwitches     最多换端点次数
         * @param circuitFailureThreshold 熔断阈值
         * @param circuitOpen             熔断时长
         * @param maxRateLimitRetries     限流重试上限
         * @param apiKeys                 备用密钥列表
         */
        public ModelProperties(String provider, String baseUrl, String apiKey, String model,
                Integer contextWindow, List<String> endpoints, Integer maxConcurrentCalls, Integer maxQueuedCalls,
                Duration queueWait, Integer maxEndpointSwitches, Integer circuitFailureThreshold,
                Duration circuitOpen, Integer maxRateLimitRetries, List<String> apiKeys) {
            this(provider, baseUrl, apiKey, model, contextWindow, endpoints, maxConcurrentCalls, maxQueuedCalls,
                    queueWait, maxEndpointSwitches, circuitFailureThreshold, circuitOpen, maxRateLimitRetries,
                    apiKeys, null, null, null, null);
        }
    }

    /**
     * 一个智能体的配置。
     */
    public record AgentProperties(String systemPrompt, String model, String mode, List<String> tools,
            BudgetProperties budget, String whenBusy, Integer noProgressTurns,
            ChainedProperties chained, DagPlanProperties dag) {

        /**
         * 冻结工具白名单，缺失的预算给全空对象。
         */
        public AgentProperties {
            tools = tools == null ? List.of() : List.copyOf(tools);
            budget = budget == null ? new BudgetProperties(null, null, null, null) : budget;
        }
    }

    /**
     * 链式定义的配置：阶段列表。
     */
    public record ChainedProperties(List<StageProperties> stages) {

        /**
         * 冻结阶段列表。
         */
        public ChainedProperties {
            stages = stages == null ? List.of() : List.copyOf(stages);
        }
    }

    /**
     * 一个链式阶段的配置。
     */
    public record StageProperties(String name, String model, String systemPrompt, List<String> tools,
            GateProperties gate, Boolean skippable) {

        /**
         * 冻结阶段工具子集。
         */
        public StageProperties {
            tools = tools == null ? List.of() : List.copyOf(tools);
        }
    }

    /**
     * 阶段门槛的配置。
     */
    public record GateProperties(String instruction, List<String> targets, String onInvalid) {

        /**
         * 冻结转移目标列表。
         */
        public GateProperties {
            targets = targets == null ? List.of() : List.copyOf(targets);
        }
    }

    /**
     * 智能体 DAG 定义的配置：节点与依赖边。
     */
    public record DagPlanProperties(List<NodeProperties> nodes, List<EdgeProperties> edges) {

        /**
         * 冻结节点与依赖边列表。
         */
        public DagPlanProperties {
            nodes = nodes == null ? List.of() : List.copyOf(nodes);
            edges = edges == null ? List.of() : List.copyOf(edges);
        }
    }

    /**
     * 一个 DAG 节点的配置。
     */
    public record NodeProperties(String id, String type, String ref, Map<String, String> inputs,
            String outputKey, Boolean write, Duration timeout, Integer maxRetries, BudgetProperties budget) {

        /**
         * 冻结输入映射。
         */
        public NodeProperties {
            inputs = inputs == null ? Map.of() : Map.copyOf(inputs);
        }
    }

    /**
     * 一条 DAG 依赖边的配置。
     */
    public record EdgeProperties(String from, String to) {
    }

    /**
     * 一次运行的预算配置。
     */
    public record BudgetProperties(Integer maxTurns, Integer maxToolCalls, Long maxTokens, Duration maxWallClock) {
    }

    /**
     * 执行器配置。
     */
    public record ExecutorProperties(String mode, Integer maxConcurrentRuns) {
    }

    /**
     * 会话受理配置。
     */
    public record SessionProperties(Integer queueLimit, String whenBusy) {
    }

    /**
     * 执行权租约配置。
     */
    public record LeaseProperties(Duration ttl, Duration heartbeat) {
    }

    /**
     * 自动接管配置。
     */
    public record RecoveryProperties(Boolean enabled, Duration scanInterval, Integer restartLimit) {
    }

    /**
     * 取消宽限配置。
     */
    public record CancelProperties(Duration grace) {
    }

    /**
     * 生成中文本的落库配置。
     */
    public record ProgressProperties(Duration persistInterval) {
    }

    /**
     * 工具执行配置：单次调用超时、结果内联上限，以及二期预留的并行只读工具上限（默认 4，reserved）。
     */
    public record ToolsProperties(Duration timeout, Integer resultMaxBytes, Integer parallelReadOnlyLimit) {
    }

    /**
     * 模型调用超时配置。
     */
    public record ModelTimeoutsProperties(Duration firstTokenTimeout, Duration idleTimeout, Duration totalTimeout) {
    }

    /**
     * 执行存储配置：连接池大小与是否自动升级表结构。
     */
    public record StoreProperties(Integer connectionPoolSize, Boolean autoUpgrade) {
    }

    /**
     * 事件轮询配置。
     */
    public record EventsProperties(Duration pollInterval) {
    }

    /**
     * 内置端点配置：开关与基础路径。
     */
    public record WebProperties(Boolean enabled, String basePath) {
    }

    /**
     * 遥测配置：默认开启，关闭后不创建遥测调度器与监听器。
     */
    public record TelemetryProperties(Boolean enabled) {
    }

    /**
     * 审批配置（reserved）：超时默认 5 分钟，超时后默认拒绝并继续（策略值 reject）。
     * 哪些工具需要审批、谁可以批准与超时如何收尾在审批实现票接入。
     */
    public record ApprovalProperties(Duration timeout, String defaultPolicy) {
    }

    /**
     * 回放配置：回放材料保留期默认 30 天；内核巡检按保留期清理运行尝试，最多每小时一次。
     */
    public record ReplayProperties(Duration retention) {
    }

    /**
     * DAG 配置：节点并行度默认 4；节点预算默认关闭，开启后节点预算只能收紧 Run 剩余预算，
     * 未配置节点预算的节点继承 Run 剩余，关闭时节点预算字段不生效、行为与按 Run 计一致。
     */
    public record DagProperties(Integer parallelism, Boolean nodeBudgetEnabled) {

        /**
         * 规范构造显式标注构造绑定，旧构造只供代码直接调用。
         */
        @ConstructorBinding
        public DagProperties {
        }

        /**
         * 只配置并行度的旧调用方式，节点预算保持关闭。
         *
         * @param parallelism 节点并行度
         */
        public DagProperties(Integer parallelism) {
            this(parallelism, null);
        }
    }

    /**
     * 配额配置：周期默认按天，存储不可用时默认 fail-closed；限额为空表示这一维不限制。
     * 受理写库前按估算 token 原子预占，写库后绑定到运行标识，运行结束按实际用量结算；拒绝或调度失败时释放预占。
     * 临时预占有效期与过期扫描间隔独立于历史保留期，缺省分别取 120 秒与 30 秒，必须为正数。
     */
    public record QuotaProperties(Boolean enabled, String period, Long defaultTokens, Integer defaultRuns,
            Integer defaultConcurrency, Long estimateTokens, Duration retention, Boolean failOpen,
            Duration temporaryTtl, Duration scanInterval) {

        /**
         * 规范构造显式标注构造绑定，旧构造只供代码直接调用。
         */
        @ConstructorBinding
        public QuotaProperties {
        }

        /**
         * 不带临时预占有效期与扫描间隔的旧构造，兼容旧调用方；两项取空，由装配取默认值。
         *
         * @param enabled           是否启用
         * @param period            周期
         * @param defaultTokens     默认 token 上限
         * @param defaultRuns       默认运行次数上限
         * @param defaultConcurrency 默认并发上限
         * @param estimateTokens    估算 token
         * @param retention         保留期
         * @param failOpen          存储故障是否放行
         */
        public QuotaProperties(Boolean enabled, String period, Long defaultTokens, Integer defaultRuns,
                Integer defaultConcurrency, Long estimateTokens, Duration retention, Boolean failOpen) {
            this(enabled, period, defaultTokens, defaultRuns, defaultConcurrency, estimateTokens, retention, failOpen,
                    null, null);
        }
    }

    /**
     * Redis 广播配置：只做跨实例唤醒信号，默认关闭；数据库仍是唯一事实源。
     */
    public record RedisProperties(Boolean enabled, String address, String password, Boolean ssl, Duration timeout,
            Duration reconnectInterval, String channel) {
    }

    /**
     * 追踪配置：traceId/spanId 贯穿运行，默认开启；没有追踪实现时由内核生成标识。
     */
    public record TracingProperties(Boolean enabled) {
    }

    /**
     * 大对象配置：端口默认启用，阈值缺失时沿用工具结果内联上限（默认 256 KB）。
     */
    public record BlobProperties(Boolean enabled, Integer thresholdBytes) {
    }

    /**
     * 遥测 sink 配置：默认关闭，只存元数据，保留期默认七天。
     */
    public record SinkProperties(Boolean enabled, Duration retention) {
    }

    /**
     * 技能配置：来源目录或 classpath 前缀、必载技能、白名单与只允许显式加载的技能。
     *
     * 来源为空时不扫描任何技能。技能不支持运行时安装。
     */
    public record SkillsProperties(List<String> sources, List<String> required, List<String> allowed,
            List<String> explicitOnly) {

        /**
         * 冻结列表，缺失时为空。
         */
        public SkillsProperties {
            sources = sources == null ? List.of() : List.copyOf(sources);
            required = required == null ? List.of() : List.copyOf(required);
            allowed = allowed == null ? List.of() : List.copyOf(allowed);
            explicitOnly = explicitOnly == null ? List.of() : List.copyOf(explicitOnly);
        }
    }
}
