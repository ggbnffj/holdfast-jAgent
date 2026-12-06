package io.github.ggbnffj.holdfast.springboot.internal;

import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.TelemetryListener;
import io.github.ggbnffj.holdfast.port.ConfigCredentials;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.springboot.HoldfastProperties;
import org.springframework.beans.BeansException;
import org.springframework.context.ApplicationContext;

import javax.sql.DataSource;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 适配器装配：用反射创建 JDBC 存储与 OpenAI 兼容模型，避免 starter 在运行时依赖具体适配器。
 *
 * 职责说明：
 * 宿主引入哪个适配器制品，就装配哪个；没引存储适配器时给出写明依赖与配置项的错误。
 * 模型渠道的治理参数缺省值从适配器的默认策略读取，starter 不重复定义治理规则。
 *
 * 约束说明：
 * 属于 starter 内部，不在公开面上。适配器必须在类路径上，并且保持公开构造签名。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class AdapterFactory {

    /** JDBC 存储装配入口的类名。 */
    public static final String JDBC_STORES = "io.github.ggbnffj.holdfast.store.jdbc.JdbcStores";

    /** JDBC 存储配置的类名。 */
    public static final String JDBC_CONFIG = "io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig";

    /** OpenAI 模型配置的类名。 */
    public static final String OPENAI_CONFIG = "io.github.ggbnffj.holdfast.model.openai.OpenAiModelConfig";

    /** OpenAI 渠道策略的类名。 */
    public static final String OPENAI_POLICY = "io.github.ggbnffj.holdfast.model.openai.OpenAiChannelPolicy";

    /** OpenAI 模型适配器的类名。 */
    public static final String OPENAI_MODEL = "io.github.ggbnffj.holdfast.model.openai.OpenAiCompatibleModel";

    /** OpenAI 诊断事件的类名。 */
    public static final String OPENAI_DIAGNOSTICS = "io.github.ggbnffj.holdfast.model.openai.ModelDiagnostics";

    /** OpenAI 诊断到遥测的适配器类名。 */
    public static final String OPENAI_TELEMETRY_DIAGNOSTICS =
            "io.github.ggbnffj.holdfast.model.openai.OpenAiTelemetryDiagnostics";

    /** Micrometer 遥测适配器类名。 */
    public static final String MICROMETER_TELEMETRY = "io.github.ggbnffj.holdfast.metrics.MicrometerTelemetry";

    /** Micrometer 指标注册表类名。 */
    public static final String METER_REGISTRY = "io.micrometer.core.instrument.MeterRegistry";

    /** 支持的模型协议。 */
    private static final String OPENAI_COMPATIBLE = "openai-compatible";

    /** 默认表前缀。 */
    private static final String DEFAULT_TABLE_PREFIX = "agent";

    /** 缺少存储适配器时的说明。 */
    private static final String STORE_MISSING = "没有可用的执行存储：请引入 holdfast-store-jdbc 依赖，"
            + "并配置 DataSource（如 spring.datasource.url）；或提供自己的 ExecutionStore Bean。";

    /** 缺少模型适配器时的说明。 */
    private static final String MODEL_MISSING = "没有可用的模型适配器：请引入 holdfast-model-openai 依赖，"
            + "或配置自己的 ModelPort。";

    /** 创建适配器失败时的说明前缀。 */
    private static final String CREATE_FAILED = "创建适配器失败：";

    /** 不支持的协议时报告的原因。 */
    private static final String PROVIDER_UNSUPPORTED = "不支持的模型协议：";

    /** 模型名缺失时报告的原因。 */
    private static final String MODEL_REQUIRED = "模型名不能为空白：";

    /** 端点缺失时报告的原因。 */
    private static final String ENDPOINTS_REQUIRED = "模型渠道必须配置 base-url 或 endpoints：";

    /**
     * 工具类，不允许实例化。
     */
    private AdapterFactory() {
    }

    /**
     * 创建 JDBC 执行存储。
     *
     * @param dataSource  数据源
     * @param codec       JSON 编解码端口
     * @param tablePrefix 表前缀，为空时取默认值
     * @param autoUpgrade 是否自动升级模式，为空时关闭
     * @return 执行存储
     */
    public static ExecutionStore jdbcStore(DataSource dataSource, JsonCodec codec, String tablePrefix,
            Boolean autoUpgrade) {
        Objects.requireNonNull(dataSource, "数据源不能为空");
        Class<?> stores;
        try {
            stores = Class.forName(JDBC_STORES);
        } catch (ClassNotFoundException exception) {
            throw new IllegalStateException(STORE_MISSING, exception);
        }
        String prefix = tablePrefix == null || tablePrefix.isBlank() ? DEFAULT_TABLE_PREFIX : tablePrefix;
        boolean upgrade = autoUpgrade != null && autoUpgrade;
        try {
            Class<?> configClass = Class.forName(JDBC_CONFIG);
            Object config = configClass.getConstructor(String.class, boolean.class).newInstance(prefix, upgrade);
            Method create = stores.getMethod("create", DataSource.class, JsonCodec.class, configClass);
            return (ExecutionStore) create.invoke(null, dataSource, codec, config);
        } catch (InvocationTargetException exception) {
            throw new IllegalStateException(CREATE_FAILED + messageOf(exception), exception.getCause());
        } catch (ReflectiveOperationException exception) {
            throw new IllegalStateException(CREATE_FAILED + messageOf(exception), exception);
        }
    }

    /**
     * 创建一个 OpenAI 兼容模型渠道。
     *
     * @param channel            渠道名
     * @param properties         渠道配置
     * @param codec              JSON 编解码端口
     * @param cancelExitDeadline 取消之后等待底层调用退出的时限
     * @param emitter            遥测发射器
     * @return 模型端口
     */
    public static ModelPort openAiModel(String channel, HoldfastProperties.ModelProperties properties,
            JsonCodec codec, Duration cancelExitDeadline, TelemetryEmitter emitter) {
        Objects.requireNonNull(properties, "模型渠道配置不能为空");
        String provider = properties.provider();
        if (provider != null && !provider.isBlank()
                && !OPENAI_COMPATIBLE.equalsIgnoreCase(provider)) {
            throw new IllegalArgumentException(PROVIDER_UNSUPPORTED + provider);
        }
        String model = properties.model();
        if (model == null || model.isBlank()) {
            throw new IllegalArgumentException(MODEL_REQUIRED + channel);
        }
        List<URI> endpoints = endpoints(channel, properties);
        Class<?> configClass;
        Class<?> policyClass;
        Class<?> modelClass;
        Class<?> diagnosticsClass;
        try {
            configClass = Class.forName(OPENAI_CONFIG);
            policyClass = Class.forName(OPENAI_POLICY);
            modelClass = Class.forName(OPENAI_MODEL);
            diagnosticsClass = Class.forName(OPENAI_DIAGNOSTICS);
        } catch (ClassNotFoundException exception) {
            throw new IllegalStateException(MODEL_MISSING, exception);
        }
        try {
            Object config = configClass.getConstructor(String.class, List.class, String.class, String.class)
                    .newInstance(channel, endpoints, model, properties.apiKey());
            Object policy = policy(policyClass, properties);
            Object diagnostics = diagnostics(channel, emitter);
            ConfigCredentials credentials = new ConfigCredentials(Map.of(channel,
                    properties.apiKey() == null ? "" : properties.apiKey()));
            Constructor<?> constructor = modelClass.getConstructor(configClass, JsonCodec.class,
                    diagnosticsClass, io.github.ggbnffj.holdfast.port.CredentialProvider.class, policyClass,
                    Duration.class);
            return (ModelPort) constructor.newInstance(config, codec, diagnostics, credentials, policy,
                    cancelExitDeadline);
        } catch (InvocationTargetException exception) {
            throw new IllegalStateException(CREATE_FAILED + messageOf(exception), exception.getCause());
        } catch (ReflectiveOperationException exception) {
            throw new IllegalStateException(CREATE_FAILED + messageOf(exception), exception);
        }
    }

    /**
     * 创建 OpenAI 诊断到遥测的适配器；适配器不存在时返回空，让模型使用什么也不做的诊断。
     *
     * @param channel 渠道名
     * @param emitter 遥测发射器
     * @return 诊断适配器，没有时为空
     */
    private static Object diagnostics(String channel, TelemetryEmitter emitter) {
        try {
            Class<?> adapter = Class.forName(OPENAI_TELEMETRY_DIAGNOSTICS);
            return adapter.getConstructor(String.class, TelemetryEmitter.class).newInstance(channel, emitter);
        } catch (ReflectiveOperationException exception) {
            return null;
        }
    }

    /**
     * 创建 Micrometer 遥测监听器；指标注册表或适配器不存在时返回一个什么也不做的监听器。
     *
     * @param context Spring 应用上下文
     * @return 遥测监听器
     */
    public static TelemetryListener micrometerTelemetry(ApplicationContext context) {
        try {
            Class<?> registryClass = Class.forName(METER_REGISTRY);
            Object registry = context.getBean(registryClass);
            Class<?> telemetryClass = Class.forName(MICROMETER_TELEMETRY);
            return (TelemetryListener) telemetryClass.getConstructor(registryClass).newInstance(registry);
        } catch (ReflectiveOperationException | BeansException exception) {
            return event -> {
            };
        }
    }

    /**
     * 解析并校验端点列表。
     *
     * @param channel    渠道名
     * @param properties 渠道配置
     * @return 端点列表
     */
    private static List<URI> endpoints(String channel, HoldfastProperties.ModelProperties properties) {
        List<String> configured = new ArrayList<>(properties.endpoints());
        if (configured.isEmpty() && properties.baseUrl() != null && !properties.baseUrl().isBlank()) {
            configured.add(properties.baseUrl());
        }
        if (configured.isEmpty()) {
            throw new IllegalArgumentException(ENDPOINTS_REQUIRED + channel);
        }
        List<URI> endpoints = new ArrayList<>(configured.size());
        for (String value : configured) {
            endpoints.add(URI.create(value));
        }
        return endpoints;
    }

    /**
     * 按配置构造渠道策略，缺省值取适配器的默认策略。
     *
     * @param policyClass 策略类
     * @param properties  渠道配置
     * @return 渠道策略对象
     * @throws ReflectiveOperationException 默认策略或构造签名不可用
     */
    private static Object policy(Class<?> policyClass, HoldfastProperties.ModelProperties properties)
            throws ReflectiveOperationException {
        Object defaults = policyClass.getMethod("defaults").invoke(null);
        int maxConcurrent = integer(properties.maxConcurrentCalls(), "maxConcurrentCalls", policyClass, defaults);
        int maxQueued = integer(properties.maxQueuedCalls(), "maxQueuedCalls", policyClass, defaults);
        Duration queueWait = duration(properties.queueWait(), "queueWaitTimeout", policyClass, defaults);
        int switches = integer(properties.maxEndpointSwitches(), "maxEndpointSwitches", policyClass, defaults);
        int threshold = integer(properties.circuitFailureThreshold(), "circuitFailureThreshold", policyClass,
                defaults);
        Duration circuitOpen = duration(properties.circuitOpen(), "circuitOpenDuration", policyClass, defaults);
        int retries = integer(properties.maxRateLimitRetries(), "maxRateLimitRetries", policyClass, defaults);
        return policyClass.getConstructor(int.class, int.class, Duration.class, int.class, int.class,
                        Duration.class, int.class)
                .newInstance(maxConcurrent, maxQueued, queueWait, switches, threshold, circuitOpen, retries);
    }

    /**
     * 取整数配置，缺失时用适配器默认值。
     *
     * @param value       配置值
     * @param accessor    默认策略的读取方法名
     * @param policyClass 策略类
     * @param defaults    默认策略对象
     * @return 整数值
     * @throws ReflectiveOperationException 读取失败
     */
    private static int integer(Integer value, String accessor, Class<?> policyClass, Object defaults)
            throws ReflectiveOperationException {
        if (value != null) {
            return value;
        }
        return ((Number) policyClass.getMethod(accessor).invoke(defaults)).intValue();
    }

    /**
     * 取时长配置，缺失时用适配器默认值。
     *
     * @param value       配置值
     * @param accessor    默认策略的读取方法名
     * @param policyClass 策略类
     * @param defaults    默认策略对象
     * @return 时长
     * @throws ReflectiveOperationException 读取失败
     */
    private static Duration duration(Duration value, String accessor, Class<?> policyClass, Object defaults)
            throws ReflectiveOperationException {
        if (value != null) {
            return value;
        }
        return (Duration) policyClass.getMethod(accessor).invoke(defaults);
    }

    /**
     * 取反射异常里最有用的说明。
     *
     * @param exception 反射异常
     * @return 说明
     */
    private static String messageOf(ReflectiveOperationException exception) {
        Throwable cause = exception instanceof InvocationTargetException target ? target.getCause() : exception;
        if (cause == null) {
            return "未知原因";
        }
        String message = cause.getMessage();
        return message == null ? cause.getClass().getName() : message;
    }
}
