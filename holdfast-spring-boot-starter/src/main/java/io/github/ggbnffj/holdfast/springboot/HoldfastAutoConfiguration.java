package io.github.ggbnffj.holdfast.springboot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.zaxxer.hikari.HikariDataSource;
import io.github.ggbnffj.holdfast.AdmissionPermissionPolicy;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.TaskClient;
import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.TelemetryListener;
import io.github.ggbnffj.holdfast.TelemetrySink;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalNotifier;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.internal.runtime.OperationsFacade;
import io.github.ggbnffj.holdfast.internal.runtime.RunTelemetry;
import io.github.ggbnffj.holdfast.internal.runtime.TaskService;
import io.github.ggbnffj.holdfast.internal.runtime.TelemetryDispatcher;
import io.github.ggbnffj.holdfast.port.BlobStore;
import io.github.ggbnffj.holdfast.port.EventBroadcast;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelPriceTable;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.TraceContextSource;
import io.github.ggbnffj.holdfast.replay.ReplayReportStore;
import io.github.ggbnffj.holdfast.routing.ConfigVersion;
import io.github.ggbnffj.holdfast.routing.RequestRouter;
import io.github.ggbnffj.holdfast.springboot.internal.AdapterFactory;
import io.github.ggbnffj.holdfast.springboot.internal.JacksonJsonCodec;
import io.github.ggbnffj.holdfast.springboot.internal.StarterAssembler;
import io.github.ggbnffj.holdfast.springboot.internal.ToolScanner;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ResourceLoader;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * holdfast 的 Spring Boot 自动装配：宿主引入 starter 与适配器，写配置并注入 AgentClient 即可使用。
 *
 * 职责说明：
 * 注册 Jackson 的 JSON 端口、JDBC 执行存储、遥测调度器与内核门面，扫描带工具方法的 Bean，按配置装配模型渠道和智能体。
 * starter 只做装配与配置翻译，执行逻辑与治理规则都在核心里。
 *
 * 约束说明：
 * 没有执行存储适配器且宿主也没有提供 ExecutionStore Bean 时，启动失败并说明该引哪个依赖、配哪一项。
 * 模型适配器同理。宿主自己提供 AgentClient 时自动装配退让。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@AutoConfiguration(after = DataSourceAutoConfiguration.class)
@EnableConfigurationProperties(HoldfastProperties.class)
public class HoldfastAutoConfiguration {

    /** 没有数据源时的说明。 */
    private static final String DATA_SOURCE_MISSING = "没有可用的执行存储：请引入 holdfast-store-jdbc 依赖，"
            + "并配置 spring.datasource.url；或提供自己的 DataSource / ExecutionStore Bean。";

    /** 遥测队列容量。 */
    private static final int TELEMETRY_QUEUE_CAPACITY = 4096;

    /** 自建连接池的默认大小。 */
    private static final int DEFAULT_POOL_SIZE = 32;

    /** 工具结果内联上限的默认值。 */
    private static final int DEFAULT_RESULT_MAX_BYTES = 256 * 1024;

    /** 大对象上限相对转存阈值的最小倍数。 */
    private static final int BLOB_MAX_MULTIPLIER = 4;

    /** 大对象上限的默认下限，1 MB。默认上限必须严格大于转存阈值，否则超阈值的结果永远存不进去。 */
    private static final int DEFAULT_BLOB_MAX_BYTES = 1024 * 1024;

    /** 默认开启链路追踪。 */
    private static final boolean DEFAULT_TRACING_ENABLED = true;

    /** 默认遥测 sink 保留期，七天。 */
    private static final Duration DEFAULT_SINK_RETENTION = Duration.ofDays(7);

    /**
     * 默认的 Jackson JSON 端口；宿主提供 JsonCodec 时退让。
     *
     * @param mappers 宿主的 ObjectMapper，没有时用默认配置
     * @return JSON 编解码端口
     */
    @Bean
    @ConditionalOnMissingBean(JsonCodec.class)
    public JsonCodec holdfastJsonCodec(ObjectProvider<ObjectMapper> mappers) {
        ObjectMapper base = mappers.getIfAvailable(ObjectMapper::new);
        ObjectMapper mapper = base.copy().registerModule(new JavaTimeModule());
        return new JacksonJsonCodec(mapper);
    }

    /**
     * 没有宿主数据源时按 spring.datasource 配置自建连接池；宿主提供 DataSource、ExecutionStore 或 AgentClient 时退让。
     *
     * @param properties  配置
     * @param environment 环境，用来读 spring.datasource 的连接参数
     * @return 数据源
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean({DataSource.class, ExecutionStore.class, AgentClient.class})
    public DataSource holdfastDataSource(HoldfastProperties properties, Environment environment) {
        String url = environment.getProperty("spring.datasource.url");
        if (url == null || url.isBlank()) {
            throw new IllegalStateException(DATA_SOURCE_MISSING);
        }
        Integer configured = properties.store().connectionPoolSize();
        int poolSize = configured == null ? DEFAULT_POOL_SIZE : configured;
        if (poolSize <= 0) {
            throw new IllegalArgumentException("连接池大小必须是正数，实际是 " + poolSize);
        }
        HikariDataSource dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(url);
        dataSource.setUsername(environment.getProperty("spring.datasource.username"));
        dataSource.setPassword(environment.getProperty("spring.datasource.password"));
        String driver = environment.getProperty("spring.datasource.driver-class-name");
        if (driver != null && !driver.isBlank()) {
            dataSource.setDriverClassName(driver);
        }
        dataSource.setMaximumPoolSize(poolSize);
        return dataSource;
    }

    /**
     * JDBC 执行存储；宿主提供 ExecutionStore 或自己的 AgentClient 时退让。
     *
     * @param properties 配置
     * @param codec      JSON 编解码端口
     * @param dataSource 数据源
     * @return 执行存储
     */
    @Bean
    @ConditionalOnMissingBean({ExecutionStore.class, AgentClient.class})
    public ExecutionStore holdfastExecutionStore(HoldfastProperties properties, JsonCodec codec,
            DataSource dataSource) {
        return AdapterFactory.jdbcStore(dataSource, codec, properties.tablesPrefix(),
                properties.store().autoUpgrade());
    }

    /**
     * 遥测调度器：收集宿主与适配器提供的监听器，附带默认日志监听器，事件经有界队列异步投递。
     *
     * @param listeners 宿主与适配器提供的遥测监听器
     * @return 遥测调度器
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(prefix = "holdfast.telemetry", name = "enabled", havingValue = "true",
            matchIfMissing = true)
    public TelemetryDispatcher holdfastTelemetryDispatcher(ObjectProvider<TelemetryListener> listeners) {
        return new TelemetryDispatcher(listeners.orderedStream().toList(), TELEMETRY_QUEUE_CAPACITY);
    }

    /**
     * Micrometer 指标监听器；宿主引入 holdfast-metrics 且有 MeterRegistry 时生效。
     *
     * @param context Spring 应用上下文
     * @return 遥测监听器
     */
    @Bean
    @ConditionalOnClass(name = {AdapterFactory.METER_REGISTRY, AdapterFactory.MICROMETER_TELEMETRY})
    @ConditionalOnMissingBean(name = "holdfastMicrometerTelemetry")
    public TelemetryListener holdfastMicrometerTelemetry(ApplicationContext context) {
        return AdapterFactory.micrometerTelemetry(context);
    }

    /**
     * 追踪上下文来源：默认开启，桥接 Micrometer Tracing；没有实现时返回空来源。
     *
     * @param context Spring 应用上下文
     * @param properties 配置
     * @return 追踪上下文来源
     */
    @Bean
    @ConditionalOnMissingBean(TraceContextSource.class)
    public TraceContextSource holdfastTraceContextSource(ApplicationContext context, HoldfastProperties properties) {
        Boolean enabled = properties.tracing().enabled();
        return AdapterFactory.traceSource(context, enabled == null ? DEFAULT_TRACING_ENABLED : enabled);
    }

    /**
     * 大对象存储：默认启用；宿主提供 BlobStore 或没有 JDBC 适配器时不注册。
     *
     * @param properties 配置
     * @param store      执行存储
     * @return 大对象存储，没有适配器时为空
     */
    @Bean
    @ConditionalOnMissingBean(BlobStore.class)
    @ConditionalOnBean(ExecutionStore.class)
    @ConditionalOnProperty(prefix = "holdfast.blob", name = "enabled", havingValue = "true",
            matchIfMissing = true)
    public BlobStore holdfastBlobStore(HoldfastProperties properties, ExecutionStore store) {
        int max = blobMaxBytes(properties);
        return AdapterFactory.jdbcBlobStore(store, max);
    }

    /**
     * 配额存储：启用配额且宿主没有提供 QuotaStore 时使用 JDBC 适配器。
     *
     * @param properties 配置
     * @param dataSource 数据源
     * @return 配额存储
     */
    @Bean
    @ConditionalOnMissingBean(QuotaStore.class)
    @ConditionalOnBean(DataSource.class)
    @ConditionalOnProperty(prefix = "holdfast.quota", name = "enabled", havingValue = "true")
    public QuotaStore holdfastQuotaStore(HoldfastProperties properties, DataSource dataSource) {
        return AdapterFactory.jdbcQuotaStore(dataSource, properties.tablesPrefix());
    }

    /**
     * 遥测 sink：默认关闭；启用时使用 JDBC 实现，只存元数据。
     *
     * @param properties 配置
     * @param dataSource 数据源
     * @return 遥测 sink
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(TelemetrySink.class)
    @ConditionalOnBean(DataSource.class)
    @ConditionalOnProperty(prefix = "holdfast.sink", name = "enabled", havingValue = "true")
    public TelemetrySink holdfastTelemetrySink(HoldfastProperties properties, DataSource dataSource) {
        Duration retention = properties.sink().retention() == null
                ? DEFAULT_SINK_RETENTION : properties.sink().retention();
        return AdapterFactory.jdbcTelemetrySink(dataSource, properties.tablesPrefix(), retention);
    }

    /**
     * Redis 事件广播：默认关闭；启用时使用 holdfast-store-redis 适配器。
     *
     * @param properties 配置
     * @return 事件广播
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(EventBroadcast.class)
    @ConditionalOnProperty(prefix = "holdfast.redis", name = "enabled", havingValue = "true")
    public EventBroadcast holdfastEventBroadcast(HoldfastProperties properties) {
        HoldfastProperties.RedisProperties redis = properties.redis();
        String address = redis.address() == null || redis.address().isBlank()
                ? "localhost:6379" : redis.address();
        boolean ssl = redis.ssl() != null && redis.ssl();
        return AdapterFactory.redisBroadcast(address, redis.password(), ssl, redis.timeout(),
                redis.reconnectInterval(), redis.channel());
    }

    /**
     * 内核门面；宿主提供 AgentClient 时退让。销毁时优雅停机。
     *
     * @param properties     配置
     * @param store          执行存储
     * @param codec          JSON 编解码端口
     * @param admissions     宿主的受理权限策略
     * @param toolPolicies   宿主的工具权限策略
     * @param prices         宿主的单价表
     * @param approvals      宿主的审批策略
     * @param notifiers      宿主的审批通知
     * @param routers        宿主的请求路由器
     * @param versions       宿主的配置版本
     * @param telemetries    遥测调度器
     * @param beanFactory    Bean 工厂，用来扫描工具
     * @param resourceLoader 资源加载器，用来读系统提示词
     * @param quotaStores    宿主的配额存储
     * @param blobStores     宿主的大对象存储
     * @param broadcasts     宿主的跨实例事件广播
     * @param traces         宿主的追踪上下文来源
     * @param replayReports  宿主的回放报告存储
     * @param dataSources    数据源，用来按需创建 JDBC 回放报告存储
     * @return 内核
     */
    @Bean(destroyMethod = "shutdown")
    @ConditionalOnMissingBean(AgentClient.class)
    public Kernel holdfastAgentClient(HoldfastProperties properties, ExecutionStore store, JsonCodec codec,
            ObjectProvider<AdmissionPermissionPolicy> admissions,
            ObjectProvider<ToolPermissionPolicy> toolPolicies, ObjectProvider<ModelPriceTable> prices,
            ObjectProvider<ApprovalPolicy> approvals, ObjectProvider<ApprovalNotifier> notifiers,
            ObjectProvider<RequestRouter> routers, ObjectProvider<ConfigVersion> versions,
            ObjectProvider<TelemetryDispatcher> telemetries, ConfigurableListableBeanFactory beanFactory,
            ResourceLoader resourceLoader, ObjectProvider<QuotaStore> quotaStores,
            ObjectProvider<BlobStore> blobStores, ObjectProvider<EventBroadcast> broadcasts,
            ObjectProvider<TraceContextSource> traces, ObjectProvider<ReplayReportStore> replayReports,
            ObjectProvider<DataSource> dataSources) {
        Objects.requireNonNull(properties, "配置不能为空");
        List<Object> tools = ToolScanner.scan(beanFactory);
        TelemetryDispatcher dispatcher = telemetries.getIfAvailable();
        RunTelemetry telemetry = dispatcher == null ? RunTelemetry.NONE : dispatcher;
        TelemetryEmitter emitter = dispatcher == null ? TelemetryEmitter.NONE : dispatcher;
        boolean blobEnabled = properties.blob().enabled() == null || properties.blob().enabled();
        BlobStore blob = blobEnabled ? blobStores.getIfAvailable() : null;
        QuotaStore quota = properties.quota().enabled() != null && properties.quota().enabled()
                ? quotaStores.getIfAvailable() : null;
        StarterAssembler.Extras extras = new StarterAssembler.Extras(traces.getIfAvailable(),
                blob, blobThresholdBytes(properties), quota, broadcasts.getIfAvailable(),
                replayReportStore(properties, codec, replayReports, dataSources));
        return StarterAssembler.assemble(properties, store, codec, tools, resourceLoader,
                admissions.getIfAvailable(), toolPolicies.getIfAvailable(), prices.getIfAvailable(), telemetry,
                emitter, approvals.getIfAvailable(), notifiers.getIfAvailable(), routers.getIfAvailable(),
                versions.orderedStream().toList(), extras);
    }

    /**
     * 回放报告存储：宿主提供 Bean 时直接用；否则在有数据源且 JDBC 适配器存在时自动创建；
     * 没有数据源或适配器时为空，退回单实例内存行为。
     *
     * @param properties   配置
     * @param codec        JSON 编解码端口
     * @param replayReports 宿主提供的回放报告存储
     * @param dataSources  数据源
     * @return 回放报告存储，不可用时为空
     */
    private static ReplayReportStore replayReportStore(HoldfastProperties properties, JsonCodec codec,
            ObjectProvider<ReplayReportStore> replayReports, ObjectProvider<DataSource> dataSources) {
        ReplayReportStore provided = replayReports.getIfAvailable();
        if (provided != null) {
            return provided;
        }
        DataSource dataSource = dataSources.getIfAvailable();
        return dataSource == null ? null
                : AdapterFactory.jdbcReplayReportStore(dataSource, properties.tablesPrefix(), codec);
    }

    /**
     * 大对象存储的字节上限：取转存阈值的四倍与 1 MB 的较大者，保证默认上限严格大于转存阈值。
     * 阈值可以配到很大，用长整型计算后夹到 int 上限，避免溢出成负数。
     *
     * @param properties 配置
     * @return 字节上限
     */
    private static int blobMaxBytes(HoldfastProperties properties) {
        int threshold = blobThresholdBytes(properties);
        long quadruple = (long) threshold * BLOB_MAX_MULTIPLIER;
        long max = Math.max(quadruple, DEFAULT_BLOB_MAX_BYTES);
        return (int) Math.min(Integer.MAX_VALUE, max);
    }

    /**
     * 大对象转存阈值：配置了正数就用配置值，否则回退到工具结果内联上限。
     *
     * @param properties 配置
     * @return 转存阈值
     */
    private static int blobThresholdBytes(HoldfastProperties properties) {
        Integer threshold = properties.blob().thresholdBytes();
        if (threshold != null && threshold > 0) {
            return threshold;
        }
        Integer resultMax = properties.tools().resultMaxBytes();
        return resultMax == null || resultMax <= 0 ? DEFAULT_RESULT_MAX_BYTES : resultMax;
    }

    /**
     * 任务门面；宿主提供 TaskClient 时退让。内核与会话由同一个 AgentClient 提供。
     *
     * @param kernel 内核
     * @return 任务门面
     */
    @Bean
    @ConditionalOnBean(Kernel.class)
    @ConditionalOnMissingBean(TaskClient.class)
    public TaskClient holdfastTaskClient(Kernel kernel) {
        return new TaskService(kernel);
    }

    /**
     * 管理类操作门面：内置端点用它投递输入、查询与裁决审批和对账；宿主提供时退让。
     *
     * @param kernel 内核
     * @return 管理类操作门面
     */
    @Bean
    @ConditionalOnBean(Kernel.class)
    @ConditionalOnMissingBean(OperationsClient.class)
    public OperationsClient holdfastOperationsClient(Kernel kernel) {
        return new OperationsFacade(kernel);
    }
}
