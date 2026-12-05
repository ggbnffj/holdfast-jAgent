package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 工具注册表与执行入口：按注解登记工具，按白名单给出模型描述，按名调用并把结果规范化。
 *
 * 职责说明：
 * 注册时扫描 @AgentTool 方法并生成参数结构；调用时解析参数 JSON、校验结构、按白名单与宿主权限策略裁定，
 * 在带超时的工具线程上执行，最后把结果截断成落库上限之内的文本。参数不合法、权限拒绝、超时、工具抛异常
 * 与序列化失败都变成失败的调用结论，由运行层写成工具结果条目回传模型，运行本身继续。
 *
 * 约束说明：
 * 名称在注册表里唯一；白名单里的工具必须在注册表里。工具线程数上限由每实例并发运行上限决定。
 * 属于内核内部，不在公开面上。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class ToolCatalog {

    /** 工具注册表的日志记录器，记录执行失败。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(ToolCatalog.class);

    /** 工具名重复注册。 */
    private static final String DUPLICATED = "工具名重复注册：";

    /** 白名单里的工具没有注册。 */
    private static final String NOT_REGISTERED = "智能体白名单里的工具没有注册：";

    /** 参数不是 JSON 对象。 */
    private static final String ARGUMENTS_OBJECT = "工具参数必须是 JSON 对象：";

    /** 没有 JSON 编解码器。 */
    private static final String NO_CODEC = "没有 JSON 编解码器，无法解析工具参数或序列化工具结果";

    /** 工具结果无法序列化。 */
    private static final String SERIALIZE_FAILED = "工具结果无法序列化：";

    /** 工具调用超时的说明。 */
    private static final String TIMEOUT = "工具调用超时，超过 ";

    /** 超时说明里的毫秒后缀。 */
    private static final String MILLIS = " 毫秒";

    /** 工具执行器忙的说明。 */
    private static final String EXECUTOR_BUSY = "工具执行器忙，本次调用没有执行";

    /** 模型输出被长度截断时整批工具调用不执行的说明。 */
    private static final String TRUNCATED_CALLS = "模型输出被长度截断，整批工具调用未执行";

    /** 模型调用了不在智能体白名单里的工具。 */
    private static final String OUTSIDE_ALLOWED = "工具不在智能体的白名单里：";

    /** 一期默认拒绝写与敏感工具。 */
    private static final String RISK_REJECTED = "一期默认拒绝写与敏感工具：";

    /** 宿主权限策略拒绝了一次调用。 */
    private static final String POLICY_REJECTED = "权限策略拒绝了这个工具调用：";

    /** 宿主权限策略执行失败，失败关闭。 */
    private static final String POLICY_FAILED = "权限策略执行失败，按拒绝处理：";

    /** 等待工具结果时线程被中断。 */
    private static final String INTERRUPTED = "等待工具结果时线程被中断";

    /** 注册表，按登记顺序。 */
    private final Map<String, RegisteredTool> tools = new LinkedHashMap<>();

    /** JSON 编解码端口，没有工具时可以没有。 */
    private final JsonCodec codec;

    /** 工具方法的执行器。 */
    private final ToolExecutor executor;

    /** 全局单次调用超时。 */
    private final Duration defaultTimeout;

    /** 工具结果落库的字节上限。 */
    private final int maxResultBytes;

    /** 宿主权限策略，默认白名单内允许。 */
    private final ToolPermissionPolicy policy;

    /**
     * 用 JSON 编解码端口、执行器、全局超时、结果上限与权限策略构造。
     *
     * @param codec           JSON 编解码端口
     * @param executor        工具执行器
     * @param defaultTimeout  全局单次调用超时
     * @param maxResultBytes  工具结果落库的字节上限
     * @param policy          宿主权限策略
     */
    public ToolCatalog(JsonCodec codec, ToolExecutor executor, Duration defaultTimeout, int maxResultBytes,
            ToolPermissionPolicy policy) {
        this.codec = codec;
        this.executor = Objects.requireNonNull(executor, "工具执行器不能为空");
        this.defaultTimeout = Objects.requireNonNull(defaultTimeout, "工具超时不能为空");
        this.policy = Objects.requireNonNull(policy, "权限策略不能为空");
        if (defaultTimeout.isZero() || defaultTimeout.isNegative()) {
            throw new IllegalArgumentException("工具超时不能为空");
        }
        if (maxResultBytes < 1) {
            throw new IllegalArgumentException("工具结果上限必须为正数");
        }
        this.maxResultBytes = maxResultBytes;
    }

    /**
     * 登记一个对象上的全部工具注解方法。
     *
     * @param bean 注解方法所属的对象
     * @throws IllegalArgumentException 名称重复，或某个方法不合法
     */
    public void register(Object bean) {
        for (RegisteredTool tool : RegisteredTool.scan(bean)) {
            if (tools.putIfAbsent(tool.name(), tool) != null) {
                throw new IllegalArgumentException(DUPLICATED + tool.name());
            }
        }
    }

    /**
     * 注册表是否为空。
     *
     * @return 没有登记任何工具时为 true
     */
    public boolean isEmpty() {
        return tools.isEmpty();
    }

    /**
     * 按名取风险等级。
     *
     * @param name 工具名
     * @return 风险等级，没有登记时为空
     */
    public Optional<RiskLevel> riskOf(String name) {
        RegisteredTool tool = tools.get(name);
        return tool == null ? Optional.empty() : Optional.of(tool.riskLevel());
    }

    /**
     * 按智能体白名单给出模型可见的工具描述，按工具名排序。
     *
     * @param allowedNames 智能体的工具白名单
     * @return 工具描述
     * @throws IllegalArgumentException 白名单里的工具没有注册
     */
    public List<ToolSpec> specs(Set<String> allowedNames) {
        List<ToolSpec> specs = new ArrayList<>(allowedNames.size());
        for (String name : new TreeSet<>(allowedNames)) {
            RegisteredTool tool = tools.get(name);
            if (tool == null) {
                throw new IllegalArgumentException(NOT_REGISTERED + name);
            }
            specs.add(tool.spec());
        }
        return specs;
    }

    /**
     * 按名执行一次工具调用：先过截断、白名单与参数结构校验，再问宿主权限策略与风险等级，最后执行。
     *
     * 权限是交集：白名单由内核检查，宿主策略由本类询问，任何一边拒绝都不执行工具，
     * 拒绝原因作为这次调用的结果回传模型。
     *
     * @param context       这次调用的上下文，携带调用者身份与幂等键
     * @param toolName      工具名
     * @param argumentsJson 参数 JSON 文本
     * @param allowedNames  智能体的工具白名单
     * @param truncated     模型输出是否被长度截断，截断时整批调用不执行
     * @return 调用结论，失败时也是正常返回
     */
    public ToolInvocation invoke(ToolContext context, String toolName, String argumentsJson,
            Set<String> allowedNames, boolean truncated) {
        Objects.requireNonNull(context, "工具上下文不能为空");
        RegisteredTool tool = tools.get(toolName);
        if (tool == null) {
            return ToolInvocation.failed("没有注册这个工具：" + toolName);
        }
        if (truncated) {
            return ToolInvocation.failed(TRUNCATED_CALLS);
        }
        if (!allowedNames.contains(toolName)) {
            return ToolInvocation.failed(OUTSIDE_ALLOWED + toolName);
        }
        if (codec == null) {
            return ToolInvocation.invalid(NO_CODEC);
        }
        Optional<Map<String, Object>> arguments = arguments(argumentsJson);
        if (arguments.isEmpty()) {
            return ToolInvocation.invalid(ARGUMENTS_OBJECT + argumentsJson);
        }
        Object[] bound;
        try {
            bound = tool.bind(arguments.get(), context);
        } catch (RegisteredTool.ToolArgumentException exception) {
            return ToolInvocation.invalid(exception.getMessage());
        }
        Optional<ToolInvocation> denial = denyIfNotPermitted(context, tool, argumentsJson);
        if (denial.isPresent()) {
            return denial.get();
        }
        if (tool.riskLevel() != RiskLevel.READ_ONLY) {
            return ToolInvocation.failed(RISK_REJECTED + toolName);
        }
        return execute(tool, bound);
    }

    /**
     * 询问宿主权限策略；放行时返回空，拒绝或策略自身出错时返回对应的失败结论。
     *
     * @param context       这次调用的上下文
     * @param tool          工具
     * @param argumentsJson 参数 JSON 文本
     * @return 拒绝结论，放行时为空
     */
    private Optional<ToolInvocation> denyIfNotPermitted(ToolContext context, RegisteredTool tool,
            String argumentsJson) {
        try {
            if (policy.permits(context, tool.spec(), argumentsJson)) {
                return Optional.empty();
            }
            return Optional.of(ToolInvocation.failed(POLICY_REJECTED + tool.name()));
        } catch (RuntimeException exception) {
            LOGGER.warn("权限策略执行失败，按拒绝处理：" + tool.name(), exception);
            return Optional.of(ToolInvocation.failed(POLICY_FAILED + exception.getMessage()));
        }
    }

    /**
     * 解析参数 JSON 成键值对。
     *
     * @param argumentsJson 参数 JSON 文本
     * @return 键值对，解析失败或不是对象时为空
     */
    private Optional<Map<String, Object>> arguments(String argumentsJson) {
        try {
            Object decoded = codec.decode(argumentsJson, Map.class);
            if (!(decoded instanceof Map<?, ?> values)) {
                return Optional.empty();
            }
            Map<String, Object> arguments = new LinkedHashMap<>(values.size());
            for (Map.Entry<?, ?> entry : values.entrySet()) {
                if (!(entry.getKey() instanceof String key)) {
                    return Optional.empty();
                }
                arguments.put(key, entry.getValue());
            }
            return Optional.of(arguments);
        } catch (RuntimeException exception) {
            LOGGER.warn("工具参数不是合法的 JSON 对象", exception);
            return Optional.empty();
        }
    }

    /**
     * 在工具线程上执行方法并规范化结果。
     *
     * @param tool  工具
     * @param bound 方法实参
     * @return 调用结论
     */
    private ToolInvocation execute(RegisteredTool tool, Object[] bound) {
        Future<Object> future;
        try {
            future = executor.submit(() -> tool.invoke(bound));
        } catch (RejectedExecutionException exception) {
            return ToolInvocation.failed(EXECUTOR_BUSY);
        }
        long timeoutMillis = tool.timeoutMillis() > 0
                ? tool.timeoutMillis() : Math.max(1L, defaultTimeout.toMillis());
        try {
            return normalize(future.get(timeoutMillis, TimeUnit.MILLISECONDS));
        } catch (TimeoutException exception) {
            future.cancel(true);
            return ToolInvocation.timedOut(TIMEOUT + timeoutMillis + MILLIS);
        } catch (ExecutionException exception) {
            LOGGER.warn("工具执行失败：" + tool.name(), exception.getCause());
            return ToolInvocation.failed(RegisteredTool.failureDescription(exception.getCause()));
        } catch (InterruptedException exception) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException(INTERRUPTED, exception);
        }
    }

    /**
     * 把工具返回值规范成文本并截断。
     *
     * @param result 工具返回值
     * @return 调用结论
     */
    private ToolInvocation normalize(Object result) {
        String content;
        if (result == null) {
            content = "null";
        } else if (result instanceof String text) {
            content = text;
        } else if (codec == null) {
            return ToolInvocation.failed(NO_CODEC);
        } else {
            try {
                content = codec.encode(result);
            } catch (RuntimeException exception) {
                LOGGER.warn("工具结果无法序列化：" + result.getClass().getName(), exception);
                return ToolInvocation.failed(SERIALIZE_FAILED + exception.getMessage());
            }
        }
        ToolResults.Result truncated = ToolResults.truncate(content, maxResultBytes);
        return ToolInvocation.succeeded(truncated.content(), truncated.truncated());
    }
}
