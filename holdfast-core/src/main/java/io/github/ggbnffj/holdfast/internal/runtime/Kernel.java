package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.internal.governance.ToolCatalog;
import io.github.ggbnffj.holdfast.internal.governance.ToolExecutor;
import io.github.ggbnffj.holdfast.internal.orchestration.RunStrategy;
import io.github.ggbnffj.holdfast.internal.orchestration.ReActStrategy;
import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;

/**
 * 运行内核：门面的实现，把受理、调度与接力串起来。
 *
 * 职责说明：
 * 打开会话与发起一次性运行直接走存储。发消息是受理：算出配置快照哈希，让存储登记一个排队中的运行，
 * 为它建好信号，再交给实例级执行器去跑，立即返回句柄。执行器用信号量限制本实例的并发运行数，
 * 取不到许可时运行保持排队中，不在这里等待。某次运行让出执行权、归还许可之后，内核接力，
 * 去找这个会话下一个排队中的运行并调度它。
 *
 * 约束说明：
 * 只在内存里为还没结束的运行保留信号，运行状态本身只存在于持有执行权的运行尝试里，不跨尝试保留。
 * 配置快照按内容哈希登记：运行钉住的哈希能在本实例里找回定义，找回不了说明定义没有在本实例注册过。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class Kernel implements AgentClient {

    /** 内核的日志记录器，只记接力失败这类诊断信息。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(Kernel.class);

    /** 持有者每次提交顺带续租的默认时长。 */
    private static final Duration DEFAULT_LEASE = Duration.ofSeconds(30);

    /** 生成中文本的默认落库间隔。 */
    private static final Duration DEFAULT_PROGRESS_PERSIST_INTERVAL = Duration.ofSeconds(1);

    /** 工具调用的默认超时。 */
    private static final Duration DEFAULT_TOOL_TIMEOUT = Duration.ofSeconds(30);

    /** 取消之后等待在途工具退出的默认宽限时间。 */
    private static final Duration DEFAULT_CANCEL_GRACE = Duration.ofSeconds(5);

    /** 工具结果落库的默认字节上限，256 KB。 */
    private static final int DEFAULT_TOOL_RESULT_MAX_BYTES = 256 * 1024;

    /** 内存映射的初始容量，避免按默认值反复扩容。 */
    private static final int INITIAL_CAPACITY = 16;

    /** 内置的编排策略，按编排模式取用。 */
    private static final Map<OrchestrationMode, RunStrategy> STRATEGIES =
            Map.of(OrchestrationMode.REACT, new ReActStrategy());

    /** 构造内核时缺少执行存储。 */
    private static final String STORE_REQUIRED = "必须提供执行存储";

    /** 构造内核时一个智能体都没有注册。 */
    private static final String AGENT_REQUIRED = "至少要注册一个智能体";

    /** 智能体键重复注册。 */
    private static final String AGENT_DUPLICATED = "智能体键重复注册：";

    /** 模型渠道重复注册。 */
    private static final String CHANNEL_DUPLICATED = "模型渠道重复注册：";

    /** 智能体引用的模型渠道没有注册模型端口。 */
    private static final String CHANNEL_UNBOUND = "智能体引用的模型渠道没有注册模型端口：";

    /** 租约时长不是正数。 */
    private static final String LEASE_INVALID = "租约时长必须为正数";

    /** 增量落库间隔为负数。 */
    private static final String PROGRESS_INTERVAL_INVALID = "增量落库间隔不能为负数";

    /** 注册了工具却没有 JSON 编解码器。 */
    private static final String CODEC_REQUIRED = "注册了工具就必须提供 JSON 编解码器";

    /** 工具超时不是正数。 */
    private static final String TOOL_TIMEOUT_INVALID = "工具超时必须是正数";

    /** 工具结果上限不是正数。 */
    private static final String TOOL_RESULT_MAX_INVALID = "工具结果上限必须是正数";

    /** 取消宽限时间为负数。 */
    private static final String CANCEL_GRACE_INVALID = "取消宽限时间不能为负数";

    /** 要取消的运行不存在。 */
    private static final String RUN_ABSENT = "运行不存在：";

    /** 要打开的会话引用了没有注册的智能体。 */
    private static final String AGENT_UNKNOWN = "没有注册这个智能体：";

    /** 要恢复的会话不存在。 */
    private static final String SESSION_ABSENT = "会话不存在：";

    /** 运行钉住的配置快照在本实例里找不回定义。 */
    private static final String SNAPSHOT_ABSENT = "本实例没有这个配置快照对应的智能体定义：";

    /** 让出执行权之后接力出错时记录的说明。 */
    private static final String RELAY_FAILED = "让出执行权之后查找或调度下一个排队中的运行时出错";

    /** 没有这种编排模式的策略。 */
    private static final String STRATEGY_ABSENT = "没有这种编排模式的策略：";

    /** 执行存储。 */
    private final ExecutionStore store;

    /** 受理时间与结束时间的来源。 */
    private final Clock clock;

    /** 实例级运行执行器，限制本实例同时执行的运行数。 */
    private final RunExecutor runs;

    /** 持有者每次提交顺带续租的时长。 */
    private final Duration lease;

    /** 生成中文本的落库间隔，零表示只推不存。 */
    private final Duration progressPersistInterval;

    /** 取消之后等待在途工具退出的宽限时间。 */
    private final Duration cancelGrace;

    /** 运行遥测。 */
    private final RunTelemetry telemetry;

    /** 工具注册表与执行入口。 */
    private final ToolCatalog tools;

    /** 模型渠道到模型端口的映射。 */
    private final Map<String, ModelPort> channels;

    /** 智能体键到定义的映射。 */
    private final Map<String, AgentDefinition> agents;

    /** 智能体键到配置快照哈希的映射，构造时算好。 */
    private final Map<String, ConfigSnapshotHash> hashes;

    /** 配置快照哈希到定义的映射，受理时登记。 */
    private final Map<ConfigSnapshotHash, AgentDefinition> snapshots =
            new ConcurrentHashMap<>(INITIAL_CAPACITY);

    /** 还没结束的运行持有的信号，按运行标识索引。 */
    private final Map<RunId, RunSignals> pending = new ConcurrentHashMap<>(INITIAL_CAPACITY);

    /**
     * 用装配好的部件构造，由构建器调用。
     *
     * @param store 执行存储
     * @param clock 时钟
     * @param runs  实例级运行执行器
     * @param lease 租约时长
     * @param progressPersistInterval 生成中文本的落库间隔
     * @param cancelGrace 取消之后等待在途工具退出的宽限时间
     * @param telemetry 运行遥测
     * @param tools 工具注册表
     * @param channels 模型渠道到模型端口的映射
     * @param agents   智能体键到定义的映射
     */
    private Kernel(ExecutionStore store, Clock clock, RunExecutor runs, Duration lease,
            Duration progressPersistInterval, Duration cancelGrace, RunTelemetry telemetry, ToolCatalog tools,
            Map<String, ModelPort> channels, Map<String, AgentDefinition> agents) {
        this.store = store;
        this.clock = clock;
        this.runs = runs;
        this.lease = lease;
        this.progressPersistInterval = progressPersistInterval;
        this.cancelGrace = cancelGrace;
        this.telemetry = telemetry;
        this.tools = tools;
        this.channels = channels;
        this.agents = agents;
        Map<String, ConfigSnapshotHash> computed = new HashMap<>(agents.size());
        for (AgentDefinition definition : agents.values()) {
            computed.put(definition.key(), ConfigSnapshots.hash(definition));
        }
        this.hashes = Map.copyOf(computed);
    }

    /**
     * 创建一个构建器。
     *
     * @return 构建器
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 打开或创建会话：带会话标识就恢复已有的会话，否则按智能体键建一个新会话。
     *
     * @param spec 会话规格
     * @return 会话
     * @throws IllegalArgumentException 新会话引用了没有注册的智能体
     * @throws NoSuchElementException    要恢复的会话不存在
     */
    @Override
    public AgentSession open(SessionSpec spec) {
        Objects.requireNonNull(spec, "会话规格不能为空");
        if (spec.sessionId() != null) {
            SessionRecord record = store.session(spec.sessionId())
                    .orElseThrow(() -> new NoSuchElementException(SESSION_ABSENT + spec.sessionId().value()));
            return new DefaultAgentSession(this, record);
        }
        AgentDefinition definition = definition(spec.agentKey());
        return new DefaultAgentSession(this, store.createSession(definition.key(), spec.callerRef(), clock.now()));
    }

    /**
     * 发起没有会话的一次性运行：各建一个私有会话，之后与发消息走同一条路径。
     *
     * @param spec 运行规格
     * @return 运行句柄
     * @throws IllegalArgumentException 运行规格引用了没有注册的智能体
     */
    @Override
    public RunHandle start(RunSpec spec) {
        Objects.requireNonNull(spec, "运行规格不能为空");
        AgentDefinition definition = definition(spec.agentKey());
        SessionRecord session = store.createSession(definition.key(), spec.callerRef(), clock.now());
        return admit(session, spec.input(), spec.requestId());
    }

    /**
     * 受理一次运行：登记排队中的运行，建好信号，把一次运行尝试交给执行器。
     *
     * @param session   会话记录，智能体键与归属引用取自这里
     * @param input     用户输入
     * @param requestId 请求标识，不去重时为空
     * @return 运行句柄，在运行开始之前就返回
     * @throws IllegalArgumentException 会话的智能体没有注册
     */
    RunHandle admit(SessionRecord session, String input, String requestId) {
        AgentDefinition definition = definition(session.agentKey());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(session.ownerRef(), requestId,
                hashes.get(definition.key()), input, clock.now());
        RunRecord record = store.admitRun(session.sessionId(), draft);
        snapshots.putIfAbsent(record.configHash(), definition);
        RunSignals created = new RunSignals();
        RunSignals raced = pending.putIfAbsent(record.runId(), created);
        RunSignals signals = raced == null ? created : raced;
        try {
            schedule(record.runId());
        } catch (RuntimeException exception) {
            pending.remove(record.runId(), signals);
            throw exception;
        }
        return new DefaultRunHandle(record.runId(), signals, reason -> cancel(record.runId(), reason));
    }

    /**
     * 取消一次运行：先在运行行上登记取消事实，再按状态决定直接取消排队中的运行，还是把内存令牌交给持有者。
     *
     * 登记是一次带条件更新，首次写入生效，重复调用是空操作。排队中的运行如果没有持有者握着执行权，
     * 直接进入已取消并写终态；运行中的运行在下一个安全点停止输出与派发，由运行尝试完成收尾。
     * 运行标识不存在时报告异常；已经结束时原样返回终态。
     *
     * @param runId  运行标识
     * @param reason 取消原因
     * @return 调用返回时的运行状态
     * @throws NoSuchElementException 运行记录不存在
     */
    RunStatus cancel(RunId runId, String reason) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(reason, "取消原因不能为空");
        RunRecord record = store.run(runId)
                .orElseThrow(() -> new NoSuchElementException(RUN_ABSENT + runId.value()));
        if (record.status().terminal()) {
            return record.status();
        }
        Instant now = clock.now();
        if (store.requestCancel(runId, now)) {
            telemetry.cancelAccepted(runId, now, reason);
        }
        RunRecord current = store.run(runId).orElse(record);
        if (current.status() == RunStatus.QUEUED && store.cancelQueued(runId, now)) {
            telemetry.outputStopped(runId, now);
            telemetry.cleanupCompleted(runId, now, 0);
            RunOutcome outcome = new RunOutcome(runId, current.sessionId(), RunStatus.CANCELLED,
                    FinishCause.CANCELLED, "", current.usage());
            RunSignals signals = pending.remove(runId);
            if (signals != null) {
                signals.cancellation().cancel(reason, now);
                if (!signals.terminal()) {
                    signals.publish(new AgentEvent.RunFinishing(current.sessionId(), runId, FinishCause.CANCELLED));
                    signals.publish(new AgentEvent.RunCancelled(current.sessionId(), runId, outcome));
                    signals.complete(outcome);
                }
            }
            relay(current.sessionId());
            return RunStatus.CANCELLED;
        }
        RunSignals signals = pending.get(runId);
        if (signals != null) {
            signals.cancellation().cancel(reason, now);
        }
        return store.run(runId).map(RunRecord::status).orElse(current.status());
    }

    /**
     * 跑一次运行尝试：运行已经不在排队中就什么都不做，跑完后清理已经结束的信号并归还并发许可。
     *
     * @param runId 运行标识
     */
    private void attempt(RunId runId) {
        RunAttempt attempt = null;
        try {
            RunRecord record = store.run(runId).orElse(null);
            if (record == null || record.status() != RunStatus.QUEUED) {
                return;
            }
            RunSignals signals = pending.computeIfAbsent(runId, ignored -> new RunSignals());
            attempt = new RunAttempt(this, record, signals);
            attempt.execute();
            if (signals.terminal()) {
                pending.remove(runId, signals);
            }
        } finally {
            // 收尾在运行尝试内同步完成，许可一直占到那时；遗留工具超过宽限时，许可交给它退出时再归还。
            if (attempt == null || !attempt.permitDeferred()) {
                runs.release(runId);
            }
        }
    }

    /**
     * 把并发许可交给超过宽限仍未退出的工具：工具真正退出后归还许可，并接力调度下一个排队中的运行。
     *
     * @param runId     运行标识
     * @param sessionId 执行权所属的会话
     * @param exit      工具方法退出时完成的信号
     */
    void deferRunPermit(RunId runId, SessionId sessionId, CompletionStage<Void> exit) {
        exit.whenComplete((ignored, failure) -> {
            runs.release(runId);
            relay(sessionId);
        });
    }

    /**
     * 把一次运行尝试交给实例级执行器。取不到并发许可时任务不执行，运行留在排队中。
     *
     * @param runId 运行标识
     */
    private void schedule(RunId runId) {
        runs.execute(runId, () -> attempt(runId));
    }

    /**
     * 归还运行占用的并发许可，重复归还无副作用。
     *
     * @param runId 运行标识
     */
    void releaseRun(RunId runId) {
        runs.release(runId);
    }

    /**
     * 接力：某个运行刚刚让出执行权，去找这个会话下一个排队中的运行并调度它。出错只记日志，不影响让出方。
     *
     * @param sessionId 执行权所属的会话
     */
    void relay(SessionId sessionId) {
        try {
            store.nextQueuedRun(sessionId).ifPresent(next -> schedule(next.runId()));
        } catch (RuntimeException exception) {
            LOGGER.error(RELAY_FAILED, exception);
        }
    }

    /**
     * 按智能体键取定义。
     *
     * @param agentKey 智能体键
     * @return 定义
     * @throws IllegalArgumentException 没有注册这个智能体
     */
    private AgentDefinition definition(String agentKey) {
        AgentDefinition definition = agents.get(agentKey);
        if (definition == null) {
            throw new IllegalArgumentException(AGENT_UNKNOWN + agentKey);
        }
        return definition;
    }

    /**
     * 按配置快照哈希取运行钉住的定义。
     *
     * @param hash 运行记录上的配置快照哈希
     * @return 定义
     * @throws IllegalStateException 本实例找不回这个快照对应的定义
     */
    AgentDefinition definition(ConfigSnapshotHash hash) {
        AgentDefinition definition = snapshots.get(hash);
        if (definition == null) {
            throw new IllegalStateException(SNAPSHOT_ABSENT + hash.value());
        }
        return definition;
    }

    /**
     * 按模型渠道取模型端口。
     *
     * @param channel 模型渠道
     * @return 模型端口
     */
    ModelPort model(String channel) {
        ModelPort port = channels.get(channel);
        return Objects.requireNonNull(port, CHANNEL_UNBOUND + channel);
    }

    /**
     * 按编排模式取策略。
     *
     * @param mode 编排模式
     * @return 编排策略
     */
    RunStrategy strategy(OrchestrationMode mode) {
        RunStrategy strategy = STRATEGIES.get(mode);
        return Objects.requireNonNull(strategy, STRATEGY_ABSENT + mode);
    }

    /**
     * 执行存储。
     *
     * @return 执行存储
     */
    ExecutionStore store() {
        return store;
    }

    /**
     * 时钟。
     *
     * @return 时钟
     */
    Clock clock() {
        return clock;
    }

    /**
     * 实例级运行执行器。
     *
     * @return 运行执行器
     */
    RunExecutor runs() {
        return runs;
    }

    /**
     * 租约时长。
     *
     * @return 持有者每次提交顺带续租的时长
     */
    Duration lease() {
        return lease;
    }

    /**
     * 生成中文本的落库间隔。
     *
     * @return 落库间隔，零表示只推不存
     */
    Duration progressPersistInterval() {
        return progressPersistInterval;
    }

    /**
     * 取消之后等待在途工具退出的宽限时间。
     *
     * @return 宽限时间
     */
    Duration cancelGrace() {
        return cancelGrace;
    }

    /**
     * 运行遥测。
     *
     * @return 运行遥测
     */
    RunTelemetry telemetry() {
        return telemetry;
    }

    /**
     * 工具注册表与执行入口。
     *
     * @return 工具注册表
     */
    ToolCatalog tools() {
        return tools;
    }

    /**
     * 一个智能体可见的工具描述。
     *
     * @param definition 智能体定义
     * @return 工具描述，按工具名排序
     */
    List<ToolSpec> toolSpecs(AgentDefinition definition) {
        return tools.specs(definition.tools());
    }

    /**
     * 内核的构建器：登记部件与智能体定义，构建时校验它们凑得齐。
     */
    public static final class Builder {

        /** 模型渠道到模型端口的映射，按登记顺序。 */
        private final Map<String, ModelPort> channels = new LinkedHashMap<>(INITIAL_CAPACITY);

        /** 智能体键到定义的映射，按登记顺序。 */
        private final Map<String, AgentDefinition> agents = new LinkedHashMap<>(INITIAL_CAPACITY);

        /** 执行存储。 */
        private ExecutionStore executionStore;

        /** 时钟，默认读系统时钟。 */
        private Clock clock = new SystemClock();

        /** 真实的执行者，为空时按线程模式创建。 */
        private Executor executor;

        /** 线程模式，默认平台线程。 */
        private ThreadMode executorMode = ThreadMode.PLATFORM;

        /** 每实例并发运行上限，默认 500。 */
        private int maxConcurrentRuns = RunExecutor.DEFAULT_CAPACITY;

        /** 租约时长。 */
        private Duration leaseTtl = DEFAULT_LEASE;

        /** 生成中文本的落库间隔，零表示只推不存。 */
        private Duration progressPersistInterval = DEFAULT_PROGRESS_PERSIST_INTERVAL;

        /** 取消之后等待在途工具退出的宽限时间。 */
        private Duration cancelGrace = DEFAULT_CANCEL_GRACE;

        /** 运行遥测，默认写日志。 */
        private RunTelemetry telemetry = new LoggingRunTelemetry();

        /** 注解方法所属的工具对象。 */
        private final List<Object> toolBeans = new ArrayList<>();

        /** JSON 编解码端口，注册了工具时必须提供。 */
        private JsonCodec jsonCodec;

        /** 工具调用的全局超时。 */
        private Duration toolTimeout = DEFAULT_TOOL_TIMEOUT;

        /** 工具结果落库的字节上限。 */
        private int toolResultMaxBytes = DEFAULT_TOOL_RESULT_MAX_BYTES;

        /** 宿主权限策略，默认白名单内允许。 */
        private ToolPermissionPolicy toolPermissionPolicy = ToolPermissionPolicy.allowAll();

        /**
         * 由内核创建构建器。
         */
        private Builder() {
        }

        /**
         * 指定执行存储。
         *
         * @param store 执行存储
         * @return 自身，便于链式调用
         */
        public Builder executionStore(ExecutionStore store) {
            this.executionStore = Objects.requireNonNull(store, STORE_REQUIRED);
            return this;
        }

        /**
         * 指定时钟，不指定就读系统时钟。
         *
         * @param clock 时钟
         * @return 自身，便于链式调用
         */
        public Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "时钟不能为空");
            return this;
        }

        /**
         * 指定真实的执行者，不指定时按线程模式创建。测试可注入手动执行器掌握执行时机。
         *
         * @param executor 执行者
         * @return 自身，便于链式调用
         */
        public Builder executor(Executor executor) {
            this.executor = Objects.requireNonNull(executor, "执行者不能为空");
            return this;
        }

        /**
         * 指定线程模式，不指定就用平台线程。
         *
         * @param mode 线程模式
         * @return 自身，便于链式调用
         */
        public Builder executorMode(ThreadMode mode) {
            this.executorMode = Objects.requireNonNull(mode, "线程模式不能为空");
            return this;
        }

        /**
         * 指定每实例并发运行上限，不指定就用 500。不是正数时在构建时拒绝。
         *
         * @param maxConcurrentRuns 并发上限
         * @return 自身，便于链式调用
         */
        public Builder maxConcurrentRuns(int maxConcurrentRuns) {
            this.maxConcurrentRuns = maxConcurrentRuns;
            return this;
        }

        /**
         * 登记一个模型渠道。
         *
         * @param channel 渠道名
         * @param port    模型端口
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 渠道名重复
         */
        public Builder model(String channel, ModelPort port) {
            Objects.requireNonNull(channel, "渠道名不能为空");
            Objects.requireNonNull(port, "模型端口不能为空");
            if (channels.putIfAbsent(channel, port) != null) {
                throw new IllegalArgumentException(CHANNEL_DUPLICATED + channel);
            }
            return this;
        }

        /**
         * 登记一个智能体定义。
         *
         * @param definition 智能体定义
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 智能体键重复
         */
        public Builder agent(AgentDefinition definition) {
            Objects.requireNonNull(definition, "智能体定义不能为空");
            if (agents.putIfAbsent(definition.key(), definition) != null) {
                throw new IllegalArgumentException(AGENT_DUPLICATED + definition.key());
            }
            return this;
        }

        /**
         * 指定租约时长，不指定取默认值。
         *
         * @param ttl 租约时长
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 租约时长不是正数
         */
        public Builder leaseTtl(Duration ttl) {
            Objects.requireNonNull(ttl, LEASE_INVALID);
            if (ttl.isZero() || ttl.isNegative()) {
                throw new IllegalArgumentException(LEASE_INVALID);
            }
            this.leaseTtl = ttl;
            return this;
        }

        /**
         * 指定生成中文本的落库间隔，不指定就取默认的一秒；零表示只推不存。
         *
         * @param interval 落库间隔
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 间隔为负数
         */
        public Builder progressPersistInterval(Duration interval) {
            Objects.requireNonNull(interval, "增量落库间隔不能为空");
            if (interval.isNegative()) {
                throw new IllegalArgumentException(PROGRESS_INTERVAL_INVALID);
            }
            this.progressPersistInterval = interval;
            return this;
        }

        /**
         * 指定取消之后等待在途工具退出的宽限时间，不指定就用 5 秒。零表示不等待，直接记为遗留。
         *
         * @param grace 宽限时间
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 宽限时间是负数
         */
        public Builder cancelGrace(Duration grace) {
            Objects.requireNonNull(grace, CANCEL_GRACE_INVALID);
            if (grace.isNegative()) {
                throw new IllegalArgumentException(CANCEL_GRACE_INVALID);
            }
            this.cancelGrace = grace;
            return this;
        }

        /**
         * 指定运行遥测，不指定就把三个时刻与遗留写进日志。
         *
         * @param sink 运行遥测
         * @return 自身，便于链式调用
         */
        Builder telemetry(RunTelemetry sink) {
            this.telemetry = Objects.requireNonNull(sink, "运行遥测不能为空");
            return this;
        }

        /**
         * 登记注解了工具方法的对象，构建时扫描。
         *
         * @param beans 工具对象
         * @return 自身，便于链式调用
         */
        public Builder tools(Object... beans) {
            for (Object bean : beans) {
                toolBeans.add(Objects.requireNonNull(bean, "工具对象不能为空"));
            }
            return this;
        }

        /**
         * 指定 JSON 编解码端口。注册了工具时必须提供。
         *
         * @param codec JSON 编解码端口
         * @return 自身，便于链式调用
         */
        public Builder jsonCodec(JsonCodec codec) {
            this.jsonCodec = Objects.requireNonNull(codec, "JSON 编解码器不能为空");
            return this;
        }

        /**
         * 指定工具调用的全局超时，不指定就用 30 秒。
         *
         * @param timeout 超时
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 超时不是正数
         */
        public Builder toolTimeout(Duration timeout) {
            Objects.requireNonNull(timeout, TOOL_TIMEOUT_INVALID);
            if (timeout.isZero() || timeout.isNegative()) {
                throw new IllegalArgumentException(TOOL_TIMEOUT_INVALID);
            }
            this.toolTimeout = timeout;
            return this;
        }

        /**
         * 指定工具结果落库的字节上限，不指定就用 256 KB。
         *
         * @param maxBytes 字节上限
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 上限不是正数
         */
        public Builder toolResultMaxBytes(int maxBytes) {
            if (maxBytes < 1) {
                throw new IllegalArgumentException(TOOL_RESULT_MAX_INVALID);
            }
            this.toolResultMaxBytes = maxBytes;
            return this;
        }

        /**
         * 指定宿主权限策略，不指定就在白名单内允许。
         *
         * @param policy 权限策略
         * @return 自身，便于链式调用
         */
        public Builder toolPermissionPolicy(ToolPermissionPolicy policy) {
            this.toolPermissionPolicy = Objects.requireNonNull(policy, "权限策略不能为空");
            return this;
        }

        /**
         * 构建内核：校验必须的部件都在，每个智能体引用的模型渠道都登记过。
         *
         * @return 内核
         * @throws IllegalStateException 缺少必须的部件，或有智能体引用了没有登记的模型渠道
         */
        public Kernel build() {
            if (executionStore == null) {
                throw new IllegalStateException(STORE_REQUIRED);
            }
            if (agents.isEmpty()) {
                throw new IllegalStateException(AGENT_REQUIRED);
            }
            for (AgentDefinition definition : agents.values()) {
                if (!channels.containsKey(definition.modelChannel())) {
                    throw new IllegalStateException(CHANNEL_UNBOUND + definition.key() + " 引用了 "
                            + definition.modelChannel());
                }
            }
            RunExecutor runs = new RunExecutor(executorMode, maxConcurrentRuns, executor);
            ToolCatalog tools = new ToolCatalog(jsonCodec, new ToolExecutor(maxConcurrentRuns), toolTimeout,
                    toolResultMaxBytes, toolPermissionPolicy);
            for (Object bean : toolBeans) {
                tools.register(bean);
            }
            if (!tools.isEmpty() && jsonCodec == null) {
                throw new IllegalStateException(CODEC_REQUIRED);
            }
            for (AgentDefinition definition : agents.values()) {
                tools.specs(definition.tools());
            }
            return new Kernel(executionStore, clock, runs, leaseTtl, progressPersistInterval, cancelGrace, telemetry,
                    tools, Map.copyOf(channels), Map.copyOf(agents));
        }
    }
}
