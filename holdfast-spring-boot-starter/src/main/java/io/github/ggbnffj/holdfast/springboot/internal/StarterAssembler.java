package io.github.ggbnffj.holdfast.springboot.internal;

import io.github.ggbnffj.holdfast.AdmissionPermissionPolicy;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.internal.runtime.RunTelemetry;
import io.github.ggbnffj.holdfast.internal.runtime.ThreadMode;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelPriceTable;
import io.github.ggbnffj.holdfast.springboot.HoldfastProperties;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.util.StreamUtils;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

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
    private static final String MODE_UNKNOWN = "一期只支持 react 编排模式，实际是：";

    /** 不认识的繁忙策略。 */
    private static final String BUSY_UNKNOWN = "不认识的繁忙策略：";

    /** 提示词资源不存在。 */
    private static final String PROMPT_MISSING = "系统提示词资源不存在：";

    /** 提示词读取失败。 */
    private static final String PROMPT_FAILED = "读取系统提示词失败：";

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
        Objects.requireNonNull(properties, "配置不能为空");
        if (properties.models().isEmpty()) {
            throw new IllegalArgumentException(MODELS_REQUIRED);
        }
        if (properties.agents().isEmpty()) {
            throw new IllegalArgumentException(AGENTS_REQUIRED);
        }
        Duration cancelGrace = duration(properties.cancel().grace(), DEFAULT_CANCEL_GRACE);
        Kernel.Builder builder = Kernel.builder()
                .telemetry(telemetry == null ? RunTelemetry.NONE : telemetry)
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
                .recoveryEnabled(bool(properties.recovery().enabled(), true))
                .restartLimit(integer(properties.recovery().restartLimit(), DEFAULT_RESTART_LIMIT))
                .toolTimeout(duration(properties.tools().timeout(), DEFAULT_TOOL_TIMEOUT))
                .toolResultMaxBytes(integer(properties.tools().resultMaxBytes(), DEFAULT_TOOL_RESULT_MAX_BYTES))
                .modelFirstTokenTimeout(duration(properties.model().firstTokenTimeout(),
                        DEFAULT_FIRST_TOKEN_TIMEOUT))
                .modelIdleTimeout(duration(properties.model().idleTimeout(), DEFAULT_IDLE_TIMEOUT))
                .modelTotalTimeout(duration(properties.model().totalTimeout(), DEFAULT_TOTAL_TIMEOUT));
        if (admission != null) {
            builder.admissionPermissionPolicy(admission);
        }
        if (toolPermission != null) {
            builder.toolPermissionPolicy(toolPermission);
        }
        if (prices != null) {
            builder.modelPriceTable(prices);
        }
        if (!toolBeans.isEmpty()) {
            builder.tools(toolBeans.toArray());
        }
        for (Map.Entry<String, HoldfastProperties.ModelProperties> entry : properties.models().entrySet()) {
            ModelPort port = AdapterFactory.openAiModel(entry.getKey(), entry.getValue(), codec, cancelGrace,
                    emitter == null ? TelemetryEmitter.NONE : emitter);
            builder.model(entry.getKey(), port);
            Integer window = entry.getValue().contextWindow();
            if (window != null && window > 0) {
                builder.contextWindow(entry.getKey(), window);
            }
        }
        for (Map.Entry<String, HoldfastProperties.AgentProperties> entry : properties.agents().entrySet()) {
            builder.agent(agent(entry.getKey(), entry.getValue(), properties, resources));
        }
        return builder.build();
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
        return AgentDefinition.builder()
                .key(key)
                .systemPrompt(prompt(properties.systemPrompt(), resources))
                .modelChannel(channel)
                .tools(properties.tools().toArray(new String[0]))
                .mode(mode(properties.mode()))
                .budget(budget)
                .whenBusy(busy(busy))
                .noProgressTurns(integer(properties.noProgressTurns(),
                        AgentDefinition.DEFAULT_NO_PROGRESS_TURNS))
                .build();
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
}
