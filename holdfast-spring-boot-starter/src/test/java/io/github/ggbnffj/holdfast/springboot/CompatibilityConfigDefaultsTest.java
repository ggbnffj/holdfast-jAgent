package io.github.ggbnffj.holdfast.springboot;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.architecture.ContractFiles;
import io.github.ggbnffj.holdfast.port.EventBroadcast;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.springboot.internal.AdapterFactory;
import io.github.ggbnffj.holdfast.springboot.internal.StarterAssembler;
import io.github.ggbnffj.holdfast.store.redis.RedisEventBroadcast;
import io.github.ggbnffj.holdfast.web.HoldfastWebAutoConfiguration;
import io.github.ggbnffj.holdfast.web.internal.SseStreams;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.web.bind.annotation.RequestMapping;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.RecordComponent;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 二期配置键与默认值门禁：当前绑定到的键与生效默认值必须与冻结基线兼容。
 *
 * 测试接缝说明：
 * 键从 HoldfastProperties 的记录结构推导，与公开面清单的对照测试共用同一份键集。
 * 默认值从真实装配代码读取：装配器的常量与私有缺省方法、自动装配的条件注解、适配器的默认策略与常量。
 * 冻结基线里的键值不能删除或改写，新增键必须登记进 compatibility/baseline/increments/config-defaults.txt。
 *
 * @author liushuo
 * @date 2026/12/26
 */
class CompatibilityConfigDefaultsTest {

    /** 配置默认值基线文件。 */
    private static final String CONFIG_DEFAULTS = "config-defaults.txt";

    /** 渠道配置里按 models 映射的通配键登记的字段名：生成参数三项与凭据故障切换两项。 */
    private static final Set<String> MODEL_WILDCARD_FIELDS = Set.of(
            "reasoning-effort", "temperature", "max-output-tokens", "api-keys", "credential-failover");

    @Test
    void configDefaultsShouldKeepThePhaseTwoBaseline() {
        Map<String, String> current = currentDefaults();
        assertEquals(keysOfProperties(), new TreeSet<>(current.keySet()), "配置默认值门禁必须覆盖全部绑定键");
        List<String> lines = new ArrayList<>(current.size());
        for (Map.Entry<String, String> entry : current.entrySet()) {
            lines.add(entry.getKey() + "=" + entry.getValue());
        }
        Path baseline = ContractFiles.baselineDir().resolve(CONFIG_DEFAULTS);
        if (ContractFiles.writeRequested()) {
            ContractFiles.write(baseline, lines);
            return;
        }
        ContractFiles.Comparison comparison = ContractFiles.compare(ContractFiles.lines(baseline), lines,
                ContractFiles.lines(ContractFiles.incrementFile(CONFIG_DEFAULTS)));
        assertTrue(comparison.compatible(), () -> "配置键或默认值与冻结的二期基线不兼容：\n" + comparison.describe());
    }

    /**
     * 当前绑定到的配置键，与 HoldfastConfigKeysTest 使用同一套推导规则。
     *
     * @return 键集合
     */
    private static Set<String> keysOfProperties() {
        Set<String> keys = new TreeSet<>();
        for (RecordComponent component : HoldfastProperties.class.getRecordComponents()) {
            String group = "holdfast." + kebab(component.getName());
            Class<?> type = component.getType();
            boolean mapping = "models".equals(component.getName()) || "agents".equals(component.getName());
            if (type.isRecord() && !mapping) {
                for (RecordComponent nested : type.getRecordComponents()) {
                    keys.add(group + "." + kebab(nested.getName()));
                }
            } else {
                keys.add(group);
                if ("models".equals(component.getName())) {
                    for (RecordComponent nested : HoldfastProperties.ModelProperties.class.getRecordComponents()) {
                        String name = kebab(nested.getName());
                        if (MODEL_WILDCARD_FIELDS.contains(name)) {
                            keys.add(group + ".*." + name);
                        }
                    }
                }
            }
        }
        return keys;
    }

    /**
     * 当前生效的配置键与默认值。
     *
     * @return 按固定顺序排列的键值对
     */
    private static Map<String, String> currentDefaults() {
        HoldfastProperties defaults = bind(Map.of("holdfast.tables-prefix", "agent"));
        QuotaPolicy quota = quotaPolicy(defaults);
        Map<String, String> values = new LinkedHashMap<>();
        values.put("holdfast.models", "<required>");
        values.put("holdfast.models.*.reasoning-effort", "(none)");
        values.put("holdfast.models.*.temperature", "(none)");
        values.put("holdfast.models.*.max-output-tokens", "(none)");
        HoldfastProperties.ModelProperties model = boundModel();
        values.put("holdfast.models.*.api-keys", text(model.apiKeys()));
        values.put("holdfast.models.*.credential-failover", text(invokePrivate(AdapterFactory.class,
                "credentialFailover", new Class<?>[] {HoldfastProperties.ModelProperties.class},
                new Object[] {model})));
        values.put("holdfast.agents", "<required>");
        values.put("holdfast.executor.mode", lower(invokePrivate(StarterAssembler.class, "threadMode",
                new Class<?>[] {String.class}, new Object[] {null})));
        values.put("holdfast.executor.max-concurrent-runs", text(constant(StarterAssembler.class, "DEFAULT_MAX_RUNS")));
        values.put("holdfast.session.queue-limit", text(constant(StarterAssembler.class, "DEFAULT_QUEUE_LIMIT")));
        values.put("holdfast.session.when-busy", lower(invokePrivate(StarterAssembler.class, "busy",
                new Class<?>[] {String.class}, new Object[] {null})).replace('_', '-'));
        values.put("holdfast.lease.ttl", text(constant(StarterAssembler.class, "DEFAULT_LEASE_TTL")));
        values.put("holdfast.lease.heartbeat", text(constant(StarterAssembler.class, "DEFAULT_LEASE_HEARTBEAT")));
        values.put("holdfast.recovery.enabled", text(constant(StarterAssembler.class, "DEFAULT_RECOVERY_ENABLED")));
        values.put("holdfast.recovery.scan-interval", text(constant(StarterAssembler.class, "DEFAULT_SCAN_INTERVAL")));
        values.put("holdfast.recovery.restart-limit", text(constant(StarterAssembler.class, "DEFAULT_RESTART_LIMIT")));
        values.put("holdfast.cancel.grace", text(constant(StarterAssembler.class, "DEFAULT_CANCEL_GRACE")));
        values.put("holdfast.progress.persist-interval",
                text(constant(StarterAssembler.class, "DEFAULT_PROGRESS_INTERVAL")));
        values.put("holdfast.model.first-token-timeout",
                text(constant(StarterAssembler.class, "DEFAULT_FIRST_TOKEN_TIMEOUT")));
        values.put("holdfast.model.idle-timeout", text(constant(StarterAssembler.class, "DEFAULT_IDLE_TIMEOUT")));
        values.put("holdfast.model.total-timeout", text(constant(StarterAssembler.class, "DEFAULT_TOTAL_TIMEOUT")));
        values.put("holdfast.tools.timeout", text(constant(StarterAssembler.class, "DEFAULT_TOOL_TIMEOUT")));
        values.put("holdfast.tools.result-max-bytes",
                text(constant(StarterAssembler.class, "DEFAULT_TOOL_RESULT_MAX_BYTES")));
        values.put("holdfast.tools.parallel-read-only-limit",
                text(constant(StarterAssembler.class, "DEFAULT_TOOL_PARALLELISM")));
        values.put("holdfast.approval.timeout", text(constant(StarterAssembler.class, "DEFAULT_APPROVAL_TIMEOUT")));
        values.put("holdfast.approval.default-policy", enumName(invokePrivate(StarterAssembler.class,
                "approvalTimeoutAction", new Class<?>[] {String.class}, new Object[] {null})));
        values.put("holdfast.replay.retention", text(constant(StarterAssembler.class, "DEFAULT_REPLAY_RETENTION")));
        values.put("holdfast.dag.parallelism", text(constant(StarterAssembler.class, "DEFAULT_TOOL_PARALLELISM")));
        values.put("holdfast.dag.node-budget-enabled", text(invokePrivate(StarterAssembler.class, "bool",
                new Class<?>[] {Boolean.class, boolean.class},
                new Object[] {defaults.dag().nodeBudgetEnabled(), false})));
        values.put("holdfast.skills.sources", text(defaults.skills().sources()));
        values.put("holdfast.skills.required", text(defaults.skills().required()));
        values.put("holdfast.skills.allowed", text(defaults.skills().allowed()));
        values.put("holdfast.skills.explicit-only", text(defaults.skills().explicitOnly()));
        values.put("holdfast.store.connection-pool-size",
                text(constant(HoldfastAutoConfiguration.class, "DEFAULT_POOL_SIZE")));
        values.put("holdfast.store.auto-upgrade", text(constant(AdapterFactory.class, "DEFAULT_AUTO_UPGRADE")));
        values.put("holdfast.events.poll-interval", defaultPollInterval());
        values.put("holdfast.web.enabled",
                String.valueOf(conditionalDefault(HoldfastWebAutoConfiguration.class, null)));
        values.put("holdfast.web.base-path", defaultBasePath());
        values.put("holdfast.tables-prefix", text(constant(AdapterFactory.class, "DEFAULT_TABLE_PREFIX")));
        values.put("holdfast.telemetry.enabled", String.valueOf(conditionalDefault(HoldfastAutoConfiguration.class,
                "holdfastTelemetryDispatcher")));
        values.put("holdfast.quota.enabled", String.valueOf(quota.enabled()));
        values.put("holdfast.quota.period", text(quota.period()));
        values.put("holdfast.quota.default-tokens", String.valueOf(quota.maxTokens()));
        values.put("holdfast.quota.default-runs", String.valueOf(quota.maxRuns()));
        values.put("holdfast.quota.default-concurrency", String.valueOf(quota.maxConcurrency()));
        values.put("holdfast.quota.estimate-tokens", String.valueOf(quota.estimatedTokens()));
        values.put("holdfast.quota.retention", text(quota.retention()));
        values.put("holdfast.quota.fail-open", String.valueOf(quota.failOpen()));
        values.put("holdfast.quota.temporary-ttl", text(quota.temporaryTtl()));
        values.put("holdfast.quota.scan-interval", text(quota.expiryScanInterval()));
        values.put("holdfast.redis.enabled", String.valueOf(conditionalDefault(HoldfastAutoConfiguration.class,
                "holdfastEventBroadcast")));
        values.put("holdfast.redis.address", defaultRedisAddress());
        values.put("holdfast.redis.password",
                defaults.redis().password() == null ? "(none)" : defaults.redis().password());
        values.put("holdfast.redis.ssl", String.valueOf(Boolean.TRUE.equals(defaults.redis().ssl())));
        values.put("holdfast.redis.timeout", text(constant(RedisEventBroadcast.class, "DEFAULT_TIMEOUT")));
        values.put("holdfast.redis.reconnect-interval", text(constant(RedisEventBroadcast.class, "DEFAULT_RECONNECT")));
        values.put("holdfast.redis.channel", text(constant(RedisEventBroadcast.class, "DEFAULT_CHANNEL")));
        values.put("holdfast.tracing.enabled", text(constant(HoldfastAutoConfiguration.class,
                "DEFAULT_TRACING_ENABLED")));
        values.put("holdfast.blob.enabled", String.valueOf(conditionalDefault(HoldfastAutoConfiguration.class,
                "holdfastBlobStore")));
        values.put("holdfast.blob.threshold-bytes", text(constant(HoldfastAutoConfiguration.class,
                "DEFAULT_RESULT_MAX_BYTES")));
        values.put("holdfast.sink.enabled", String.valueOf(conditionalDefault(HoldfastAutoConfiguration.class,
                "holdfastTelemetrySink")));
        values.put("holdfast.sink.retention", text(constant(HoldfastAutoConfiguration.class,
                "DEFAULT_SINK_RETENTION")));
        return values;
    }

    /**
     * 从装配器读取配额默认策略。
     *
     * @param properties 默认配置
     * @return 配额策略
     */
    private static QuotaPolicy quotaPolicy(HoldfastProperties properties) {
        return (QuotaPolicy) invokePrivate(StarterAssembler.class, "quotaPolicy",
                new Class<?>[] {HoldfastProperties.class}, new Object[] {properties});
    }

    /**
     * 只配置了地址的一个模型渠道，其余字段都不写，用来读取渠道字段的绑定默认值。
     *
     * @return 绑定后的渠道配置
     */
    private static HoldfastProperties.ModelProperties boundModel() {
        HoldfastProperties properties = bind(Map.of("holdfast.tables-prefix", "agent",
                "holdfast.models.default.base-url", "http://127.0.0.1:1/v1"));
        return properties.models().get("default");
    }

    /**
     * 自动装配条件注解表达的有效默认开关。
     *
     * @param type       类或方法所属的类
     * @param methodName 方法名；为空时读类上的注解
     * @return 属性缺省时该 Bean 是否生效
     */
    private static boolean conditionalDefault(Class<?> type, String methodName) {
        ConditionalOnProperty annotation;
        if (methodName == null) {
            annotation = type.getAnnotation(ConditionalOnProperty.class);
        } else {
            try {
                Method method = findMethod(type, methodName);
                annotation = method.getAnnotation(ConditionalOnProperty.class);
            } catch (NoSuchMethodException exception) {
                throw new IllegalStateException("找不到自动装配方法：" + methodName, exception);
            }
        }
        assertNotNull(annotation, "缺少条件注解：" + type.getName() + "#" + methodName);
        if (!annotation.matchIfMissing()) {
            return false;
        }
        String havingValue = annotation.havingValue();
        return havingValue.isEmpty() || Boolean.parseBoolean(havingValue);
    }

    private static Method findMethod(Class<?> type, String methodName) throws NoSuchMethodException {
        for (Method method : type.getDeclaredMethods()) {
            if (method.getName().equals(methodName)) {
                return method;
            }
        }
        throw new NoSuchMethodException(methodName);
    }

    /**
     * 内置端点默认基础路径，从控制器上的 RequestMapping 注解读取。
     *
     * @return 默认基础路径
     */
    private static String defaultBasePath() {
        try {
            Class<?> endpoints = Class.forName("io.github.ggbnffj.holdfast.web.internal.AgentEndpoints");
            RequestMapping mapping = endpoints.getAnnotation(RequestMapping.class);
            assertNotNull(mapping, "端点控制器缺少 RequestMapping");
            String raw = mapping.value()[0];
            int colon = raw.indexOf(':');
            int close = raw.lastIndexOf('}');
            return colon >= 0 && close > colon ? raw.substring(colon + 1, close) : raw;
        } catch (ClassNotFoundException exception) {
            throw new IllegalStateException("找不到内置端点控制器", exception);
        }
    }

    /**
     * 内置 SSE 轮询间隔默认值，从自动装配创建出的 SSE 入口读取。
     *
     * @return 轮询间隔文本
     */
    private static String defaultPollInterval() {
        StaticListableBeanFactory factory = new StaticListableBeanFactory();
        ObjectProvider<ObjectMapper> mappers = factory.getBeanProvider(ObjectMapper.class);
        ObjectProvider<TelemetryEmitter> telemetry = factory.getBeanProvider(TelemetryEmitter.class);
        ObjectProvider<EventBroadcast> broadcasts = factory.getBeanProvider(EventBroadcast.class);
        SseStreams streams = new HoldfastWebAutoConfiguration().holdfastSseStreams(mappers, new MockEnvironment(),
                telemetry, broadcasts);
        try {
            return text(constant(SseStreams.class, "pollInterval", streams));
        } finally {
            streams.close();
        }
    }

    /**
     * Redis 默认地址，从自动装配创建出的广播适配器读取。
     *
     * @return 默认地址
     */
    private static String defaultRedisAddress() {
        HoldfastProperties properties = bind(Map.of("holdfast.redis.enabled", "true"));
        RedisEventBroadcast broadcast = (RedisEventBroadcast) new HoldfastAutoConfiguration()
                .holdfastEventBroadcast(properties);
        try {
            Object commands = constant(RedisEventBroadcast.class, "commands", broadcast);
            Object address = constant(commands.getClass(), "address", commands);
            return address.toString();
        } finally {
            broadcast.close();
        }
    }

    /**
     * 用 Spring Boot 绑定器绑定一组属性。
     *
     * @param properties 属性键值
     * @return 绑定后的配置
     */
    private static HoldfastProperties bind(Map<String, Object> properties) {
        Binder binder = new Binder(new MapConfigurationPropertySource(properties));
        return binder.bind("holdfast", Bindable.of(HoldfastProperties.class))
                .orElseThrow(() -> new IllegalStateException("无法绑定 HoldfastProperties"));
    }

    /**
     * 读取私有静态常量。
     *
     * @param type 类型
     * @param name 字段名
     * @return 字段值
     */
    private static Object constant(Class<?> type, String name) {
        try {
            Field field = type.getDeclaredField(name);
            field.setAccessible(true);
            return field.get(null);
        } catch (ReflectiveOperationException exception) {
            throw new IllegalStateException("读取常量失败：" + type.getName() + "#" + name, exception);
        }
    }

    /**
     * 读取实例的私有字段。
     *
     * @param type   类型
     * @param name   字段名
     * @param target 实例
     * @return 字段值
     */
    private static Object constant(Class<?> type, String name, Object target) {
        try {
            Field field = type.getDeclaredField(name);
            field.setAccessible(true);
            return field.get(target);
        } catch (ReflectiveOperationException exception) {
            throw new IllegalStateException("读取字段失败：" + type.getName() + "#" + name, exception);
        }
    }

    /**
     * 调用私有静态方法。
     *
     * @param type   类型
     * @param name   方法名
     * @param types  参数类型
     * @param args   参数值
     * @return 返回值
     */
    private static Object invokePrivate(Class<?> type, String name, Class<?>[] types, Object[] args) {
        try {
            Method method = type.getDeclaredMethod(name, types);
            method.setAccessible(true);
            return method.invoke(null, args);
        } catch (ReflectiveOperationException exception) {
            throw new IllegalStateException("调用私有方法失败：" + type.getName() + "#" + name, exception);
        }
    }

    private static String text(Object value) {
        if (value instanceof Duration duration) {
            return duration.toString();
        }
        return String.valueOf(value);
    }

    private static String enumName(Object value) {
        return value instanceof Enum<?> constant ? constant.name() : String.valueOf(value);
    }

    private static String lower(Object value) {
        return enumName(value).toLowerCase(Locale.ROOT);
    }

    private static String kebab(String camel) {
        StringBuilder name = new StringBuilder(camel.length() + 8);
        for (char character : camel.toCharArray()) {
            if (Character.isUpperCase(character)) {
                name.append('-').append(Character.toLowerCase(character));
            } else {
                name.append(character);
            }
        }
        return name.toString();
    }
}
