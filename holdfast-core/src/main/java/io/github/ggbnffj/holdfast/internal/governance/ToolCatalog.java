package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.UnknownOutcome;
import io.github.ggbnffj.holdfast.port.CancellationToken;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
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
 * 再按确认策略决定拒绝还是执行。写工具通过检查后只标记为需要放行，由运行层先做放行提交；
 * 执行在带超时的工具线程上完成，最后把结果截断成落库上限之内的文本。参数不合法、权限拒绝、需要确认、
 * 超时、工具抛异常与序列化失败都变成失败的调用结论，由运行层写成工具结果条目回传模型，运行本身继续。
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

    /** 写与敏感工具需要人工确认，一期没有确认机制。 */
    private static final String APPROVAL_REQUIRED = "写与敏感工具需要人工确认，一期没有确认机制，已拒绝：";

    /** 宿主权限策略拒绝了一次调用。 */
    private static final String POLICY_REJECTED = "权限策略拒绝了这个工具调用：";

    /** 宿主权限策略执行失败，失败关闭。 */
    private static final String POLICY_FAILED = "权限策略执行失败，按拒绝处理：";

    /** 等待工具结果时线程被中断。 */
    private static final String INTERRUPTED = "等待工具结果时线程被中断";

    /** 运行取消后工具结果被丢弃的说明。 */
    private static final String CANCELLED_RESULT = "运行已取消，本次调用的结果已丢弃";

    /** 检查取消令牌的间隔，纳秒。 */
    private static final long CANCEL_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(100L);

    /** 工具从未启动时使用的已完成退出信号。 */
    private static final CompletionStage<Void> EXITED = CompletableFuture.completedFuture(null);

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
     * 按名取重放安全属性。
     *
     * @param name 工具名
     * @return 是否可重放，没有登记时为空
     */
    public Optional<Boolean> replaySafeOf(String name) {
        RegisteredTool tool = tools.get(name);
        return tool == null ? Optional.empty() : Optional.of(tool.replaySafe());
    }

    /**
     * 按名取不可重放写调用结果未知时的处理方式。
     *
     * @param name 工具名
     * @return 处理方式，没有登记时为空
     */
    public Optional<UnknownOutcome> unknownOutcomeOf(String name) {
        RegisteredTool tool = tools.get(name);
        return tool == null ? Optional.empty() : Optional.of(tool.onUnknownOutcome());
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
     * 准备一次工具调用：过截断、白名单、参数结构、宿主权限策略与确认策略，给出可以执行或已被拒绝的计划。
     *
     * 准备阶段不碰工具线程，也不写存储。写工具通过全部检查后只标记为「需要放行」，由调用方先做放行提交，
     * 再调用 execute(ToolCallPlan)。权限是交集：白名单由内核检查，宿主策略由本类询问，
     * 任何一边拒绝都不执行工具，拒绝原因作为这次调用的结果回传模型。
     *
     * @param context       这次调用的上下文，携带调用者身份与幂等键
     * @param toolName      工具名
     * @param argumentsJson 参数 JSON 文本
     * @param allowedNames  智能体的工具白名单
     * @param truncated     模型输出是否被长度截断，截断时整批调用不执行
     * @return 调用计划
     */
    public ToolCallPlan prepare(ToolContext context, String toolName, String argumentsJson,
            Set<String> allowedNames, boolean truncated) {
        Objects.requireNonNull(context, "工具上下文不能为空");
        RegisteredTool tool = tools.get(toolName);
        if (tool == null) {
            return rejected(toolName, ToolInvocation.failed("没有注册这个工具：" + toolName));
        }
        if (truncated) {
            return rejected(toolName, ToolInvocation.failed(TRUNCATED_CALLS));
        }
        if (!allowedNames.contains(toolName)) {
            return rejected(toolName, ToolInvocation.failed(OUTSIDE_ALLOWED + toolName));
        }
        if (codec == null) {
            return rejected(toolName, ToolInvocation.invalid(NO_CODEC));
        }
        Optional<Map<String, Object>> arguments = arguments(argumentsJson);
        if (arguments.isEmpty()) {
            return rejected(toolName, ToolInvocation.invalid(ARGUMENTS_OBJECT + argumentsJson));
        }
        Object[] bound;
        try {
            bound = tool.bind(arguments.get(), context);
        } catch (RegisteredTool.ToolArgumentException exception) {
            return rejected(toolName, ToolInvocation.invalid(exception.getMessage()));
        }
        Optional<ToolInvocation> denial = denyIfNotPermitted(context, tool, argumentsJson);
        if (denial.isPresent()) {
            return rejected(toolName, denial.get());
        }
        if (tool.requiresApproval()) {
            return ToolCallPlan.rejected(toolName, ToolInvocation.failed(APPROVAL_REQUIRED + toolName), true);
        }
        return ToolCallPlan.ready(tool, bound, tool.riskLevel() != RiskLevel.READ_ONLY);
    }

    /**
     * 构造一个不是因确认策略而拒绝的计划。
     *
     * @param toolName  工具名
     * @param rejection 拒绝结论
     * @return 被拒绝的计划
     */
    private static ToolCallPlan rejected(String toolName, ToolInvocation rejection) {
        return ToolCallPlan.rejected(toolName, rejection, false);
    }

    /**
     * 执行一个已经准备好的调用，不检查取消。被拒绝的计划不能执行。
     *
     * @param plan 准备好且没有被拒绝的计划
     * @return 调用结论
     * @throws IllegalStateException 计划已经被拒绝
     */
    public ToolInvocation execute(ToolCallPlan plan) {
        return execute(plan, CancellationToken.none()).invocation();
    }

    /**
     * 执行一个已经准备好的调用，等待结果期间轮询取消令牌。取消之后中断工具线程并立即返回，
     * 结果丢弃；返回的退出信号供运行层判断工具是否在宽限时间内真正退出。
     *
     * @param plan 准备好且没有被拒绝的计划
     * @param cancellation 取消令牌
     * @return 调用结论与退出信号
     * @throws IllegalStateException 计划已经被拒绝
     */
    public ToolExecution execute(ToolCallPlan plan, CancellationToken cancellation) {
        Objects.requireNonNull(plan, "工具调用计划不能为空");
        Objects.requireNonNull(cancellation, "取消令牌不能为空");
        if (plan.rejection().isPresent()) {
            throw new IllegalStateException("被拒绝的调用不能执行：" + plan.toolName());
        }
        return execute(plan.tool, plan.bound, plan.toolName(), cancellation);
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
     * 在工具线程上执行方法并规范化结果。等待期间按短间隔轮询取消令牌，取消后中断工具线程并立即返回。
     *
     * @param tool         工具
     * @param bound        方法实参
     * @param callId       调用标识
     * @param cancellation 取消令牌
     * @return 调用结论与退出信号
     */
    private ToolExecution execute(RegisteredTool tool, Object[] bound, String callId,
            CancellationToken cancellation) {
        if (cancellation.isCancelled()) {
            return new ToolExecution(ToolInvocation.cancelled(CANCELLED_RESULT), callId, EXITED);
        }
        StartGate gate = new StartGate();
        CompletableFuture<Void> exit = new CompletableFuture<>();
        Future<Object> future;
        try {
            future = executor.submit(() -> {
                if (!gate.start()) {
                    return null;
                }
                try {
                    return tool.invoke(bound);
                } finally {
                    exit.complete(null);
                }
            });
        } catch (RejectedExecutionException exception) {
            return new ToolExecution(ToolInvocation.failed(EXECUTOR_BUSY), callId, EXITED);
        }
        long timeoutMs = tool.timeoutMs() > 0
                ? tool.timeoutMs() : Math.max(1L, defaultTimeout.toMillis());
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        try {
            while (true) {
                if (cancellation.isCancelled()) {
                    return cancel(future, gate, exit, callId);
                }
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0L) {
                    future.cancel(true);
                    return new ToolExecution(ToolInvocation.timedOut(TIMEOUT + timeoutMs + MILLIS), callId, exit);
                }
                try {
                    Object result = future.get(Math.min(remaining, CANCEL_POLL_NANOS), TimeUnit.NANOSECONDS);
                    if (cancellation.isCancelled()) {
                        return cancel(future, gate, exit, callId);
                    }
                    return new ToolExecution(normalize(result), callId, EXITED);
                } catch (TimeoutException exception) {
                    // 还没到总超时，回去检查取消令牌。
                }
            }
        } catch (ExecutionException exception) {
            if (cancellation.isCancelled()) {
                return cancel(future, gate, exit, callId);
            }
            LOGGER.warn("工具执行失败：" + tool.name(), exception.getCause());
            return new ToolExecution(ToolInvocation.failed(RegisteredTool.failureDescription(exception.getCause())),
                    callId, EXITED);
        } catch (InterruptedException exception) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException(INTERRUPTED, exception);
        }
    }

    /**
     * 取消一次正在执行的调用：中断工具线程，把结论改为已取消并丢弃真实结果。
     * 工具还没开始执行时，它在启动闸门上看到取消，不会调用工具方法，退出信号立即完成。
     *
     * @param future 工具线程的凭据
     * @param gate   启动闸门
     * @param exit   工具方法真正退出时完成的信号
     * @param callId 调用标识
     * @return 已取消的执行结果
     */
    private static ToolExecution cancel(Future<Object> future, StartGate gate, CompletableFuture<Void> exit,
            String callId) {
        boolean skipped = gate.cancelBeforeStart();
        future.cancel(true);
        if (skipped) {
            exit.complete(null);
        }
        return new ToolExecution(ToolInvocation.cancelled(CANCELLED_RESULT), callId, exit);
    }

    /**
     * 工具线程的启动闸门：要么工具方法开始执行，要么取消先到、工具方法不再执行，两者互斥。
     */
    private static final class StartGate {

        /** 工具方法是否已经开始执行。 */
        private boolean started;

        /** 取消是否在启动之前到达。 */
        private boolean cancelledBeforeStart;

        /**
         * 尝试启动工具体。取消先到时返回 false，调用方不得再执行工具方法。
         *
         * @return 可以执行工具方法时为 true
         */
        synchronized boolean start() {
            if (cancelledBeforeStart) {
                return false;
            }
            started = true;
            return true;
        }

        /**
         * 在启动之前登记取消。工具已经开始执行时返回 false，由执行方自己完成退出信号。
         *
         * @return 取消先到、退出信号可以立即完成时为 true
         */
        synchronized boolean cancelBeforeStart() {
            if (started) {
                return false;
            }
            cancelledBeforeStart = true;
            return true;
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

    /**
     * 一次工具调用的准备结果：可以执行并说明是否需要放行，或者已经被拒绝并带上结果。
     *
     * 约束说明：
     * 被拒绝的计划不能执行；需要放行的计划必须先由运行层完成放行提交。属于内核内部，不在公开面上。
     *
     * @author liushuo
     * @date 2026/12/06
     */
    public static final class ToolCallPlan {

        /** 工具名。 */
        private final String toolName;

        /** 可以执行的工具，被拒绝时为空。 */
        private final RegisteredTool tool;

        /** 绑定好的方法实参，被拒绝时为空。 */
        private final Object[] bound;

        /** 拒绝结论，可以执行时为空。 */
        private final ToolInvocation rejection;

        /** 拒绝是否来自确认策略。 */
        private final boolean approvalRejected;

        /** 执行前是否必须先放行。 */
        private final boolean requiresPermit;

        /**
         * 用工具名、可执行的工具或拒绝结论构造一个计划。
         *
         * @param toolName         工具名
         * @param tool             可以执行的工具，被拒绝时为空
         * @param bound            方法实参，被拒绝时为空
         * @param rejection        拒绝结论，可以执行时为空
         * @param approvalRejected 拒绝是否来自确认策略
         * @param requiresPermit   执行前是否必须先放行
         */
        private ToolCallPlan(String toolName, RegisteredTool tool, Object[] bound, ToolInvocation rejection,
                boolean approvalRejected, boolean requiresPermit) {
            this.toolName = toolName;
            this.tool = tool;
            this.bound = bound;
            this.rejection = rejection;
            this.approvalRejected = approvalRejected;
            this.requiresPermit = requiresPermit;
        }

        /**
         * 一个被拒绝的计划。
         *
         * @param toolName        工具名
         * @param rejection       拒绝结论
         * @param approvalRejected 是否因为需要确认而拒绝
         * @return 计划
         */
        static ToolCallPlan rejected(String toolName, ToolInvocation rejection, boolean approvalRejected) {
            return new ToolCallPlan(toolName, null, null, rejection, approvalRejected, false);
        }

        /**
         * 一个可以执行的计划。
         *
         * @param tool           工具
         * @param bound          方法实参
         * @param requiresPermit 执行前是否必须先放行
         * @return 计划
         */
        static ToolCallPlan ready(RegisteredTool tool, Object[] bound, boolean requiresPermit) {
            return new ToolCallPlan(tool.name(), tool, bound, null, false, requiresPermit);
        }

        /**
         * 工具名。
         *
         * @return 工具名
         */
        public String toolName() {
            return toolName;
        }

        /**
         * 拒绝结论。
         *
         * @return 被拒绝时为拒绝结论，可以执行时为空
         */
        public Optional<ToolInvocation> rejection() {
            return Optional.ofNullable(rejection);
        }

        /**
         * 拒绝是否来自确认策略：写与敏感工具没有显式声明免确认。
         *
         * @return 因为需要确认而拒绝时为 true
         */
        public boolean rejectedByApproval() {
            return approvalRejected;
        }

        /**
         * 执行前是否必须先完成放行提交。
         *
         * @return 需要放行时为 true
         */
        public boolean requiresPermit() {
            return requiresPermit;
        }
    }
}
