package io.github.ggbnffj.holdfast.springboot;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * 宿主在 application.yml 里写的 holdfast 配置。
 *
 * 职责说明：
 * 绑定模型渠道、智能体、执行器、会话、租约、恢复、取消、进度、工具、模型超时、存储、事件、web、表前缀与遥测的各组参数。
 * 缺省字段在装配时取设计里的初始值；这里只承载值，不执行任何治理规则。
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
        WebProperties web, String tablesPrefix, TelemetryProperties telemetry) {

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
        tools = tools == null ? new ToolsProperties(null, null) : tools;
        model = model == null ? new ModelTimeoutsProperties(null, null, null) : model;
        store = store == null ? new StoreProperties(null, null) : store;
        events = events == null ? new EventsProperties(null) : events;
        web = web == null ? new WebProperties(null, null) : web;
        telemetry = telemetry == null ? new TelemetryProperties(null) : telemetry;
    }

    /**
     * 一个模型渠道的配置。
     */
    public record ModelProperties(String provider, String baseUrl, String apiKey, String model,
            Integer contextWindow, List<String> endpoints, Integer maxConcurrentCalls, Integer maxQueuedCalls,
            Duration queueWait, Integer maxEndpointSwitches, Integer circuitFailureThreshold,
            Duration circuitOpen, Integer maxRateLimitRetries) {

        /**
         * 冻结端点列表。
         */
        public ModelProperties {
            endpoints = endpoints == null ? List.of() : List.copyOf(endpoints);
        }
    }

    /**
     * 一个智能体的配置。
     */
    public record AgentProperties(String systemPrompt, String model, String mode, List<String> tools,
            BudgetProperties budget, String whenBusy, Integer noProgressTurns) {

        /**
         * 冻结工具白名单，缺失的预算给全空对象。
         */
        public AgentProperties {
            tools = tools == null ? List.of() : List.copyOf(tools);
            budget = budget == null ? new BudgetProperties(null, null, null, null) : budget;
        }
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
     * 工具执行配置。
     */
    public record ToolsProperties(Duration timeout, Integer resultMaxBytes) {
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
}
