package io.github.ggbnffj.holdfast.springboot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.ggbnffj.holdfast.AdmissionPermissionPolicy;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.TelemetryListener;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.internal.runtime.RunTelemetry;
import io.github.ggbnffj.holdfast.internal.runtime.TelemetryDispatcher;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelPriceTable;
import io.github.ggbnffj.holdfast.springboot.internal.AdapterFactory;
import io.github.ggbnffj.holdfast.springboot.internal.JacksonJsonCodec;
import io.github.ggbnffj.holdfast.springboot.internal.StarterAssembler;
import io.github.ggbnffj.holdfast.springboot.internal.ToolScanner;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.io.ResourceLoader;

import javax.sql.DataSource;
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
@AutoConfiguration
@EnableConfigurationProperties(HoldfastProperties.class)
public class HoldfastAutoConfiguration {

    /** 没有数据源时的说明。 */
    private static final String DATA_SOURCE_MISSING = "没有可用的执行存储：请引入 holdfast-store-jdbc 依赖，"
            + "并配置 DataSource（如 spring.datasource.url）；或提供自己的 ExecutionStore Bean。";

    /** 遥测队列容量。 */
    private static final int TELEMETRY_QUEUE_CAPACITY = 4096;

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
     * JDBC 执行存储；宿主提供 ExecutionStore 或自己的 AgentClient 时退让。
     *
     * @param properties  配置
     * @param codec       JSON 编解码端口
     * @param dataSources 宿主的数据源
     * @return 执行存储
     */
    @Bean
    @ConditionalOnMissingBean({ExecutionStore.class, AgentClient.class})
    public ExecutionStore holdfastExecutionStore(HoldfastProperties properties, JsonCodec codec,
            ObjectProvider<DataSource> dataSources) {
        DataSource dataSource = dataSources.getIfAvailable();
        if (dataSource == null) {
            throw new IllegalStateException(DATA_SOURCE_MISSING);
        }
        return AdapterFactory.jdbcStore(dataSource, codec, properties.jdbc().tablePrefix(),
                properties.jdbc().autoUpgrade());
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
     * 内核门面；宿主提供 AgentClient 时退让。销毁时优雅停机。
     *
     * @param properties     配置
     * @param store          执行存储
     * @param codec          JSON 编解码端口
     * @param admissions     宿主的受理权限策略
     * @param toolPolicies   宿主的工具权限策略
     * @param prices         宿主的单价表
     * @param telemetries    遥测调度器
     * @param beanFactory    Bean 工厂，用来扫描工具
     * @param resourceLoader 资源加载器，用来读系统提示词
     * @return 内核
     */
    @Bean(destroyMethod = "shutdown")
    @ConditionalOnMissingBean(AgentClient.class)
    public Kernel holdfastAgentClient(HoldfastProperties properties, ExecutionStore store, JsonCodec codec,
            ObjectProvider<AdmissionPermissionPolicy> admissions,
            ObjectProvider<ToolPermissionPolicy> toolPolicies, ObjectProvider<ModelPriceTable> prices,
            ObjectProvider<TelemetryDispatcher> telemetries, ConfigurableListableBeanFactory beanFactory,
            ResourceLoader resourceLoader) {
        Objects.requireNonNull(properties, "配置不能为空");
        List<Object> tools = ToolScanner.scan(beanFactory);
        TelemetryDispatcher dispatcher = telemetries.getIfAvailable();
        RunTelemetry telemetry = dispatcher == null ? RunTelemetry.NONE : dispatcher;
        TelemetryEmitter emitter = dispatcher == null ? TelemetryEmitter.NONE : dispatcher;
        return StarterAssembler.assemble(properties, store, codec, tools, resourceLoader,
                admissions.getIfAvailable(), toolPolicies.getIfAvailable(), prices.getIfAvailable(), telemetry,
                emitter);
    }
}
