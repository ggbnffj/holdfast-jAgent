package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AdmissionPermissionPolicy;
import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.internal.governance.ToolCatalog;
import io.github.ggbnffj.holdfast.internal.governance.ToolExecutor;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallLimits;
import io.github.ggbnffj.holdfast.internal.orchestration.RunStrategy;
import io.github.ggbnffj.holdfast.internal.orchestration.ReActStrategy;
import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelPriceTable;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.StorageException;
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
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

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
public final class Kernel implements AgentClient {

    /** 内核的日志记录器，只记接力失败这类诊断信息。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(Kernel.class);

    /** 持有者每次提交顺带续租的默认时长。 */
    private static final Duration DEFAULT_LEASE = Duration.ofSeconds(30);

    /** 心跳巡检的默认周期。 */
    private static final Duration DEFAULT_LEASE_RENEW_INTERVAL = Duration.ofSeconds(10);

    /** 停机时等待在途运行写回排队的额外余量。 */
    private static final Duration SHUTDOWN_WAIT_MARGIN = Duration.ofSeconds(1);

    /** 停机等待期间的轮询间隔，毫秒。 */
    private static final long SHUTDOWN_POLL_MILLIS = 5L;

    /** 生成中文本的默认落库间隔。 */
    private static final Duration DEFAULT_PROGRESS_PERSIST_INTERVAL = Duration.ofSeconds(1);

    /** 工具调用的默认超时。 */
    private static final Duration DEFAULT_TOOL_TIMEOUT = Duration.ofSeconds(30);

    /** 取消之后等待在途工具退出的默认宽限时间。 */
    private static final Duration DEFAULT_CANCEL_GRACE = Duration.ofSeconds(5);

    /** 模型调用首字超时的默认值。 */
    private static final Duration DEFAULT_MODEL_FIRST_TOKEN_TIMEOUT = ModelCallLimits.DEFAULT_FIRST_TOKEN;

    /** 模型调用空闲超时的默认值。 */
    private static final Duration DEFAULT_MODEL_IDLE_TIMEOUT = ModelCallLimits.DEFAULT_IDLE;

    /** 模型调用总超时的默认值。 */
    private static final Duration DEFAULT_MODEL_TOTAL_TIMEOUT = ModelCallLimits.DEFAULT_TOTAL;

    /** 每会话排队运行数的默认上限。 */
    private static final int DEFAULT_QUEUE_LIMIT = 8;

    /** 排队巡检的默认周期。 */
    private static final Duration DEFAULT_SCAN_INTERVAL = Duration.ofSeconds(1);

    /** 被打断次数的默认上限。 */
    private static final int DEFAULT_RESTART_LIMIT = 5;

    /** 巡检线程名。 */
    private static final String SWEEP_THREAD_NAME = "holdfast-sweep";

    /** 构造巡检线程的方法引用，线程命名统一交给下面的工厂，不在别处自行创建线程。 */
    private static final Function<Runnable, Thread> SWEEP_THREAD_CREATOR = Thread::new;

    /** 巡检线程工厂：守护线程，带可回溯的名字。 */
    private static final ThreadFactory SWEEP_THREAD_FACTORY = runnable -> {
        Thread thread = SWEEP_THREAD_CREATOR.apply(runnable);
        thread.setName(SWEEP_THREAD_NAME);
        thread.setDaemon(true);
        return thread;
    };

    /** 工具结果落库的默认字节上限，256 KB。 */
    private static final int DEFAULT_TOOL_RESULT_MAX_BYTES = 256 * 1024;

    /** 模型渠道默认的上下文窗口，按 token 计。 */
    private static final int DEFAULT_CONTEXT_WINDOW_TOKENS = 16_000;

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

    /** 上下文窗口配置引用了没有注册的模型渠道。 */
    private static final String CHANNEL_WINDOW_UNKNOWN = "上下文窗口配置引用了没有注册的模型渠道：";

    /** 上下文窗口不是正数。 */
    private static final String CONTEXT_WINDOW_INVALID = "上下文窗口必须是正数";

    /** 租约时长不是正数。 */
    private static final String LEASE_INVALID = "租约时长必须为正数";

    /** 续租周期为负数。 */
    private static final String LEASE_RENEW_INTERVAL_INVALID = "续租周期不能为负数";

    /** 续租周期缺失。 */
    private static final String LEASE_RENEW_INTERVAL_REQUIRED = "续租周期不能为空";

    /** 停机时通知运行写回排队的原因。 */
    private static final String SHUTDOWN_REASON = "实例正在优雅停机";

    /** 优雅停机期间拒绝新受理的说明。 */
    private static final String SHUTTING_DOWN_MESSAGE = "实例正在优雅停机，不再接收新的受理";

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

    /** 模型调用超时不是正数。 */
    private static final String MODEL_TIMEOUT_INVALID = "模型调用的超时必须是正数";

    /** 每会话排队上限为负数。 */
    private static final String QUEUE_LIMIT_INVALID = "每会话排队运行数上限不能为负数";

    /** 巡检周期为负数。 */
    private static final String SCAN_INTERVAL_INVALID = "巡检周期不能为负数";

    /** 巡检周期缺失。 */
    private static final String SCAN_INTERVAL_REQUIRED = "巡检周期不能为空";

    /** 被打断次数上限不是正数。 */
    private static final String RESTART_LIMIT_INVALID = "被打断次数上限必须为正数";

    /** 要取消的运行不存在。 */
    private static final String RUN_ABSENT = "运行不存在：";

    /** 调用者匿名或无效。 */
    private static final String CALLER_INVALID = "调用者标识不能为空";

    /** 权限策略拒绝了受理。 */
    private static final String PERMISSION_DENIED = "权限策略拒绝了这个调用者或这个会话";

    /** 权限策略执行失败，按拒绝处理。 */
    private static final String ADMISSION_POLICY_FAILED = "受理权限策略执行失败，按拒绝处理";

    /** 幂等键冲突的说明。 */
    private static final String ADMISSION_CONFLICT = "幂等键相同但受理内容不一致：";

    /** 会话队列已满的说明。 */
    private static final String QUEUE_FULL = "会话排队运行数达到上限：";

    /** 会话正忙的说明。 */
    private static final String SESSION_BUSY = "会话正在忙，策略拒绝受理：";

    /** 会话空闲的说明。 */
    private static final String SESSION_IDLE = "会话空闲，仅忙时接受的策略拒绝受理：";

    /** 排队巡检出错时记录的说明。 */
    private static final String SWEEP_FAILED = "排队巡检出错，下一轮重试";

    /** 接管尝试出错时记录的说明。 */
    private static final String TAKEOVER_FAILED = "接管尝试出错，下一轮重试";

    /** 运行尝试开始之前遇到存储错误时记录的说明。 */
    private static final String ATTEMPT_STORAGE_FAILED = "运行尝试之前遇到存储错误，运行留在排队中，下一轮巡检重试";

    /** 要打开的会话引用了没有注册的智能体。 */
    private static final String AGENT_UNKNOWN = "没有注册这个智能体：";

    /** 要恢复的会话不存在。 */
    private static final String SESSION_ABSENT = "会话不存在：";

    /** 本实例与存储里都找不到配置快照对应的智能体定义。 */
    private static final String SNAPSHOT_ABSENT = "找不到配置快照对应的智能体定义：";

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

    /** 模型调用的三种超时。 */
    private final ModelCallLimits modelCallLimits;

    /** 模型调用的单价表。 */
    private final ModelPriceTable modelPriceTable;

    /** 运行遥测。 */
    private final RunTelemetry telemetry;

    /** 受理权限策略。 */
    private final AdmissionPermissionPolicy admissionPolicy;

    /** 每会话排队运行数上限。 */
    private final int queueLimit;

    /** 排队巡检调度器，周期为零时为空。 */
    private final ScheduledExecutorService sweeper;

    /** 租约心跳，周期为零时只提供显式巡检。 */
    private final LeaseHeartbeat heartbeat;

    /** 是否已经进入优雅停机。 */
    private final AtomicBoolean shuttingDown = new AtomicBoolean();

    /** 是否自动接管租约过期的运行。 */
    private final boolean recoveryEnabled;

    /** 被崩溃打断次数达到这个上限后，运行以重试超限结束。 */
    private final int restartLimit;

    /** 工具注册表与执行入口。 */
    private final ToolCatalog tools;

    /** 模型渠道到模型端口的映射。 */
    private final Map<String, ModelPort> channels;

    /** 模型渠道到上下文窗口的映射，按 token 计；没有配置的渠道取默认值。 */
    private final Map<String, Integer> contextWindows;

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
     * @param leaseRenewInterval 续租巡检周期，零表示不自动巡检
     * @param progressPersistInterval 生成中文本的落库间隔
     * @param cancelGrace 取消之后等待在途工具退出的宽限时间
     * @param modelCallLimits 模型调用的三种超时
     * @param modelPriceTable 模型调用的单价表
     * @param telemetry 运行遥测
     * @param admissionPolicy 受理权限策略
     * @param queueLimit 每会话排队运行数上限
     * @param scanInterval 巡检周期，零表示不巡检
     * @param recoveryEnabled 是否自动接管租约过期的运行
     * @param restartLimit 被打断次数上限
     * @param tools 工具注册表
     * @param channels 模型渠道到模型端口的映射
     * @param contextWindows 模型渠道到上下文窗口的映射
     * @param agents   智能体键到定义的映射
     */
    private Kernel(ExecutionStore store, Clock clock, RunExecutor runs, Duration lease,
            Duration leaseRenewInterval, Duration progressPersistInterval, Duration cancelGrace,
            ModelCallLimits modelCallLimits, ModelPriceTable modelPriceTable, RunTelemetry telemetry,
            AdmissionPermissionPolicy admissionPolicy, int queueLimit, Duration scanInterval, boolean recoveryEnabled,
            int restartLimit, ToolCatalog tools, Map<String, ModelPort> channels, Map<String, Integer> contextWindows,
            Map<String, AgentDefinition> agents) {
        this.store = store;
        this.clock = clock;
        this.runs = runs;
        this.lease = lease;
        this.progressPersistInterval = progressPersistInterval;
        this.cancelGrace = cancelGrace;
        this.modelCallLimits = modelCallLimits;
        this.modelPriceTable = modelPriceTable;
        this.telemetry = telemetry;
        this.admissionPolicy = admissionPolicy;
        this.queueLimit = queueLimit;
        this.recoveryEnabled = recoveryEnabled;
        this.restartLimit = restartLimit;
        this.tools = tools;
        this.channels = channels;
        this.contextWindows = contextWindows;
        this.agents = agents;
        Map<String, ConfigSnapshotHash> computed = new HashMap<>(agents.size());
        for (AgentDefinition definition : agents.values()) {
            ConfigSnapshot snapshot = ConfigSnapshots.snapshot(definition, tools.specs(definition.tools()));
            computed.put(definition.key(), snapshot.hash());
            storeSnapshot(snapshot);
            snapshots.put(snapshot.hash(), definition);
        }
        this.hashes = Map.copyOf(computed);
        this.sweeper = scanInterval.isZero() ? null : startSweeper(scanInterval);
        this.heartbeat = new LeaseHeartbeat(store, clock, lease, leaseRenewInterval, telemetry);
    }

    /**
     * 启动时登记配置快照：没见过的写一份，已经见过的复用；配置不变时不写库。
     *
     * @param snapshot 配置快照
     */
    private void storeSnapshot(ConfigSnapshot snapshot) {
        if (store.configSnapshot(snapshot.hash()).isEmpty()) {
            store.saveConfigSnapshot(snapshot);
        }
    }

    /**
     * 启动排队巡检：每过一个周期取一批排队中的运行，交给执行器尝试推进。取不到并发许可时留在存储里。
     *
     * @param interval 巡检周期
     * @return 调度器
     */
    private ScheduledExecutorService startSweeper(Duration interval) {
        ScheduledExecutorService scheduler = new ScheduledThreadPoolExecutor(1, SWEEP_THREAD_FACTORY);
        long millis = Math.max(1L, interval.toMillis());
        scheduler.scheduleWithFixedDelay(this::sweepQueuedRuns, millis, millis, TimeUnit.MILLISECONDS);
        return scheduler;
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
        requireAccepting();
        Objects.requireNonNull(spec, "会话规格不能为空");
        String callerRef = requireCaller(spec.callerRef());
        if (spec.sessionId() != null) {
            SessionRecord record = store.session(spec.sessionId())
                    .orElseThrow(() -> new NoSuchElementException(SESSION_ABSENT + spec.sessionId().value()));
            requirePermitted(callerRef, record.agentKey(), record.sessionId());
            return new DefaultAgentSession(this, record);
        }
        AgentDefinition definition = definition(spec.agentKey());
        requirePermitted(callerRef, definition.key(), null);
        return new DefaultAgentSession(this, store.createSession(definition.key(), callerRef, clock.now()));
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
        requireAccepting();
        Objects.requireNonNull(spec, "运行规格不能为空");
        String callerRef = requireCaller(spec.callerRef());
        AgentDefinition definition = definition(spec.agentKey());
        requirePermitted(callerRef, definition.key(), null);
        if (spec.requestId() != null) {
            Optional<RunRecord> existing = store.findRun(IdempotencyKey.of(callerRef, spec.requestId()));
            if (existing.isPresent()) {
                RunRecord record = existing.get();
                if (!record.input().equals(spec.input())) {
                    throw new AdmissionRejectedException(AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT,
                            ADMISSION_CONFLICT + "已对应运行 " + record.runId().value());
                }
                requirePermitted(callerRef, definition.key(), record.sessionId());
                return duplicateHandle(record);
            }
        }
        SessionRecord session = store.createSession(definition.key(), callerRef, clock.now());
        // 一次性运行的私有会话总是空闲的，繁忙策略对它不适用；显式用跟进，避免智能体的默认策略影响它。
        return admit(session, spec.input(), spec.requestId(), BusyPolicy.FOLLOW_UP);
    }

    /**
     * 查看一个会话的元数据。只读，不占执行权，也不改变会话状态。
     *
     * @param sessionId 会话标识
     * @return 会话记录
     * @throws NoSuchElementException 会话不存在
     */
    @Override
    public SessionRecord session(SessionId sessionId) {
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        return store.session(sessionId)
                .orElseThrow(() -> new NoSuchElementException(SESSION_ABSENT + sessionId.value()));
    }

    /**
     * 查看一个运行的状态与计数。只读，不占执行权；排队中的运行也能查到。
     *
     * @param runId 运行标识
     * @return 运行记录
     * @throws NoSuchElementException 运行不存在
     */
    @Override
    public RunRecord run(RunId runId) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        return store.run(runId)
                .orElseThrow(() -> new NoSuchElementException(RUN_ABSENT + runId.value()));
    }

    /**
     * 订阅一个运行的事件流。本实例还在跟踪这个运行时返回实时事件流，否则返回立即结束的空流。
     *
     * @param runId 运行标识
     * @return 事件流
     */
    @Override
    public Flow.Publisher<AgentEvent> events(RunId runId) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        RunSignals signals = pending.get(runId);
        return signals == null ? CompletedAgentEvents.INSTANCE : signals.events();
    }

    /**
     * 受理一次运行：校验调用者与权限，先按幂等键查重，再按繁忙策略与队列上限裁定，
     * 建好信号，把一次运行尝试交给执行器。命中幂等键时直接返回已有的运行，不再调度；
     * 排队的运行只留给接力与巡检推进。
     *
     * @param session   会话记录，智能体键与归属引用取自这里
     * @param input     用户输入
     * @param requestId 请求标识，不去重时为空
     * @param whenBusy  繁忙策略，为空时取智能体的默认值
     * @return 运行句柄，在运行开始之前就返回；插话与仅忙时接受返回当前运行的句柄
     * @throws IllegalArgumentException 会话的智能体没有注册
     * @throws AdmissionRejectedException 调用者无效、权限拒绝、幂等冲突、队列已满、会话忙或空闲
     */
    RunHandle admit(SessionRecord session, String input, String requestId, BusyPolicy whenBusy) {
        requireAccepting();
        Objects.requireNonNull(session, "会话记录不能为空");
        String callerRef = requireCaller(session.ownerRef());
        AgentDefinition definition = definition(session.agentKey());
        requirePermitted(callerRef, definition.key(), session.sessionId());
        RunHandle existing = existingRunHandle(callerRef, definition, input, requestId);
        if (existing != null) {
            return existing;
        }
        BusyPolicy policy = whenBusy == null ? definition.defaultBusyPolicy() : whenBusy;
        Optional<RunRecord> active = store.activeRun(session.sessionId());
        if (active.isPresent()) {
            RunRecord running = active.get();
            if (policy == BusyPolicy.REJECT) {
                throw new AdmissionRejectedException(AdmissionRejectedException.Reason.SESSION_BUSY,
                        SESSION_BUSY + session.sessionId().value());
            }
            if (policy == BusyPolicy.STEER || policy == BusyPolicy.BUSY_ONLY) {
                if (store.appendRunInput(running.runId(), input, clock.now())) {
                    return steerHandle(running);
                }
                if (policy == BusyPolicy.BUSY_ONLY) {
                    throw new AdmissionRejectedException(AdmissionRejectedException.Reason.SESSION_BUSY,
                            SESSION_BUSY + "已进入收尾，不能再并入：" + session.sessionId().value());
                }
            }
        } else if (policy == BusyPolicy.BUSY_ONLY) {
            throw new AdmissionRejectedException(AdmissionRejectedException.Reason.SESSION_IDLE,
                    SESSION_IDLE + session.sessionId().value());
        }
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(callerRef, requestId,
                hashes.get(definition.key()), input, clock.now());
        AdmissionResult result = store.admitRun(session.sessionId(), draft, queueLimit);
        if (result.status() == AdmissionResult.Status.QUEUE_FULL) {
            throw new AdmissionRejectedException(AdmissionRejectedException.Reason.QUEUE_FULL,
                    QUEUE_FULL + queueLimit + "，会话 " + session.sessionId().value());
        }
        if (result.status() == AdmissionResult.Status.CONFLICT) {
            throw new AdmissionRejectedException(AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT,
                    ADMISSION_CONFLICT + "已对应运行 " + result.run().runId().value());
        }
        RunRecord record = result.run();
        RunSignals signals = pending.computeIfAbsent(record.runId(), ignored -> new RunSignals());
        boolean duplicate = result.status() == AdmissionResult.Status.EXISTING;
        if (!duplicate) {
            telemetry.runQueued(record.runId(), record.configHash());
        }
        if (duplicate) {
            completeIfTerminal(signals, record);
        } else {
            try {
                schedule(record.runId());
            } catch (RuntimeException exception) {
                pending.remove(record.runId(), signals);
                throw exception;
            }
        }
        return new DefaultRunHandle(record.runId(), signals, reason -> cancel(record.runId(), reason),
                result.queuePosition(), duplicate);
    }

    /**
     * 幂等查重：带请求标识且已经受理过时返回已有的运行。查重排在繁忙策略之前，重复受理不受会话忙闲影响。
     *
     * @param callerRef  调用者标识
     * @param definition 会话对应的智能体定义
     * @param input      本次的输入
     * @param requestId  请求标识，不去重时为空
     * @return 已有的运行句柄，没有命中的幂等键时为空
     * @throws AdmissionRejectedException 键相同但内容不同，或调用者无权访问已有运行的会话
     */
    private RunHandle existingRunHandle(String callerRef, AgentDefinition definition, String input, String requestId) {
        if (requestId == null) {
            return null;
        }
        Optional<RunRecord> existing = store.findRun(IdempotencyKey.of(callerRef, requestId));
        if (existing.isEmpty()) {
            return null;
        }
        RunRecord record = existing.get();
        if (!record.input().equals(input)) {
            throw new AdmissionRejectedException(AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT,
                    ADMISSION_CONFLICT + "已对应运行 " + record.runId().value());
        }
        requirePermitted(callerRef, definition.key(), record.sessionId());
        return duplicateHandle(record);
    }

    /**
     * 为插话的当前运行建句柄：沿用或新建信号，不排队，也不标记为重复受理。
     *
     * @param running 当前握有执行权的运行
     * @return 运行句柄
     */
    private RunHandle steerHandle(RunRecord running) {
        RunSignals signals = pending.computeIfAbsent(running.runId(), ignored -> new RunSignals());
        return new DefaultRunHandle(running.runId(), signals, reason -> cancel(running.runId(), reason), 0, false);
    }

    /**
     * 为一个已有的运行建句柄：沿用或新建信号，已经结束的运行直接用落库的终态完成。
     *
     * @param record 已有的运行记录
     * @return 标记为重复受理的运行句柄
     */
    private RunHandle duplicateHandle(RunRecord record) {
        RunSignals signals = pending.computeIfAbsent(record.runId(), ignored -> new RunSignals());
        completeIfTerminal(signals, record);
        return new DefaultRunHandle(record.runId(), signals, reason -> cancel(record.runId(), reason),
                store.queuedPosition(record.runId()), true);
    }

    /**
     * 命中幂等键的运行若已经结束，用它落库的终态与最后一条助手回复完成句柄；运行中或排队中的留给运行尝试。
     *
     * @param signals 运行句柄持有的信号
     * @param record  已有的运行记录
     */
    private void completeIfTerminal(RunSignals signals, RunRecord record) {
        if (!record.status().terminal() || signals.terminal()) {
            return;
        }
        signals.complete(new RunOutcome(record.runId(), record.sessionId(), record.status(),
                record.finishCause(), lastAssistantText(record), record.usage()));
    }

    /**
     * 从这个运行的条目里找最后一条助手回复的文本，供重复受理的最终结果使用。
     *
     * @param record 运行记录
     * @return 最后一条助手回复的文本，没有时为空串
     */
    private String lastAssistantText(RunRecord record) {
        String text = "";
        for (Entry entry : store.entries(record.sessionId(), 0L)) {
            if (entry.runId().equals(record.runId())
                    && entry.payload() instanceof EntryPayload.AssistantMessage message) {
                text = message.text();
            }
        }
        return text;
    }

    /**
     * 校验实例仍在接收受理。优雅停机开始之后，打开会话、发起运行与发消息一律拒绝。
     *
     * @throws AdmissionRejectedException 实例正在优雅停机
     */
    private void requireAccepting() {
        if (shuttingDown.get()) {
            throw new AdmissionRejectedException(AdmissionRejectedException.Reason.SHUTTING_DOWN,
                    SHUTTING_DOWN_MESSAGE);
        }
    }

    /**
     * 受控入口的调用者校验：匿名或空白身份拒绝受理。
     *
     * @param callerRef 调用者标识
     * @return 原样的调用者标识
     * @throws AdmissionRejectedException 调用者缺失或为空白
     */
    private static String requireCaller(String callerRef) {
        if (callerRef == null || callerRef.isBlank()) {
            throw new AdmissionRejectedException(AdmissionRejectedException.Reason.INVALID_CALLER, CALLER_INVALID);
        }
        return callerRef;
    }

    /**
     * 受控入口的权限校验：策略拒绝或自身出错都不放行，失败关闭。
     *
     * @param callerRef 调用者标识
     * @param agentKey  智能体键
     * @param sessionId 会话标识，新建会话时为空
     * @throws AdmissionRejectedException 权限策略拒绝或执行失败
     */
    private void requirePermitted(String callerRef, String agentKey, SessionId sessionId) {
        try {
            if (!admissionPolicy.permits(callerRef, agentKey, sessionId)) {
                throw new AdmissionRejectedException(AdmissionRejectedException.Reason.PERMISSION_DENIED,
                        PERMISSION_DENIED + "：" + agentKey);
            }
        } catch (AdmissionRejectedException rejected) {
            throw rejected;
        } catch (RuntimeException exception) {
            LOGGER.warn(ADMISSION_POLICY_FAILED, exception);
            throw new AdmissionRejectedException(AdmissionRejectedException.Reason.PERMISSION_DENIED,
                    PERMISSION_DENIED + "：" + exception.getMessage());
        }
    }

    /**
     * 巡检：取一批排队中的运行交给执行器尝试推进；自动接管打开时，再取一批租约过期的会话尝试抢占。
     * 取不到并发许可或已经被本实例持有都留在存储里，下一轮再试。释放方的接力是主路径，这里是兜底。
     */
    void sweepQueuedRuns() {
        if (shuttingDown.get()) {
            return;
        }
        try {
            for (RunRecord queued : store.queuedRuns(runs.capacity())) {
                runs.execute(queued.runId(), () -> attempt(queued.runId()));
            }
            if (recoveryEnabled) {
                for (ExecutionStore.ExpiredLease expired : store.expiredLeases(runs.capacity())) {
                    runs.execute(expired.runId(), () -> takeover(expired.runId()));
                }
            }
        } catch (RuntimeException exception) {
            LOGGER.error(SWEEP_FAILED, exception);
        }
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
    @Override
    public RunStatus cancel(RunId runId, String reason) {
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
            telemetry.cleanupCompleted(runId, now, 0, 0L);
            telemetry.runFinished(runId, RunStatus.CANCELLED, FinishCause.CANCELLED, current.usage(), 0L);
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
     * 优雅停机：停止接收新受理；通知本实例持有的运行在安全点停下，把运行写回排队并在同一事务里释放执行权；
     * 协调在途工具清理，最多等到取消宽限时间；然后停止巡检、心跳与执行器。
     *
     * 执行权是主动交出的，别的实例在下一个巡检周期就能接手，不需要等租约过期。重复调用无副作用。
     */
    public void shutdown() {
        if (!shuttingDown.compareAndSet(false, true)) {
            return;
        }
        Instant now = clock.now();
        for (RunId heldRun : heartbeat.held()) {
            RunSignals signals = pending.get(heldRun);
            if (signals != null) {
                signals.requestShutdown();
                signals.cancellation().cancel(SHUTDOWN_REASON, now);
            }
        }
        long deadline = System.nanoTime() + cancelGrace.plus(SHUTDOWN_WAIT_MARGIN).toNanos();
        while (!heartbeat.held().isEmpty() && System.nanoTime() < deadline) {
            try {
                Thread.sleep(SHUTDOWN_POLL_MILLIS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        if (sweeper != null) {
            sweeper.shutdownNow();
        }
        heartbeat.stop();
        runs.shutdown();
    }

    /**
     * 放弃一个已经写回排队的运行在本实例里的信号，由别的实例接手。不完成句柄，结果由新持有者决定。
     *
     * @param runId 运行标识
     */
    void abandonRun(RunId runId) {
        pending.remove(runId);
    }

    /**
     * 是否已经进入优雅停机。
     *
     * @return 已经进入停机时为 true
     */
    boolean shuttingDown() {
        return shuttingDown.get();
    }

    /**
     * 跑一次运行尝试：运行已经不在排队中就什么都不做，跑完后清理已经结束的信号并归还并发许可。
     *
     * @param runId 运行标识
     */
    private void attempt(RunId runId) {
        RunAttempt attempt = null;
        try {
            if (shuttingDown.get()) {
                return;
            }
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
        } catch (StorageException exception) {
            LOGGER.warn(ATTEMPT_STORAGE_FAILED, exception);
            RunSignals signals = pending.computeIfAbsent(runId, ignored -> new RunSignals());
            signals.fail(exception);
            pending.remove(runId, signals);
        } finally {
            // 收尾在运行尝试内同步完成，许可一直占到那时；遗留工具超过宽限时，许可交给它退出时再归还。
            if (attempt == null || !attempt.permitDeferred()) {
                runs.release(runId);
            }
        }
    }

    /**
     * 尝试接管一个租约过期的会话：用与正常获取相同的一条条件更新抢占，抢到之后交给运行尝试重建续跑。
     * 影响行数为 0 说明别的实例已经抢到，直接放弃；无论结果如何都归还本次任务占用的并发许可。
     *
     * @param runId 过期时握有执行权的运行
     */
    private void takeover(RunId runId) {
        RunAttempt attempt = null;
        try {
            if (shuttingDown.get()) {
                return;
            }
            RunRecord record = store.run(runId).orElse(null);
            if (record == null || record.status().terminal()) {
                return;
            }
            HolderToken token = HolderToken.issue();
            if (!store.acquire(record.sessionId(), runId, token, lease)) {
                return;
            }
            attempt = new RunAttempt(this, record, signalsFor(runId));
            attempt.takeover(token);
        } catch (RuntimeException exception) {
            LOGGER.error(TAKEOVER_FAILED, exception);
        } finally {
            if (attempt == null || !attempt.permitDeferred()) {
                runs.release(runId);
            }
        }
    }

    /**
     * 接管时使用的信号：本实例还有活动的句柄就复用，否则用一个不入册的临时信号承接事件。
     *
     * @param runId 运行标识
     * @return 运行信号
     */
    private RunSignals signalsFor(RunId runId) {
        RunSignals existing = pending.get(runId);
        return existing == null || existing.terminal() ? new RunSignals() : existing;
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
        if (shuttingDown.get()) {
            return;
        }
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
     * 按配置快照哈希取运行钉住的定义。本实例登记过就直接用；否则按哈希从存储取回快照并重建，供接管与回放使用。
     *
     * @param hash 运行记录上的配置快照哈希
     * @return 定义
     * @throws IllegalStateException 存储里也找不到这个快照对应的定义，或快照内容不合法
     */
    AgentDefinition definition(ConfigSnapshotHash hash) {
        AgentDefinition definition = snapshots.get(hash);
        if (definition != null) {
            return definition;
        }
        AgentDefinition restored = store.configSnapshot(hash).map(ConfigSnapshots::definition)
                .orElseThrow(() -> new IllegalStateException(SNAPSHOT_ABSENT + hash.value()));
        snapshots.putIfAbsent(hash, restored);
        return restored;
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
     * 按模型渠道取上下文窗口，没有配置的渠道取默认值。
     *
     * @param channel 模型渠道
     * @return 上下文窗口，按 token 计
     */
    int contextWindow(String channel) {
        Integer tokens = contextWindows.get(channel);
        return tokens == null ? DEFAULT_CONTEXT_WINDOW_TOKENS : tokens;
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
     * 租约心跳。
     *
     * @return 心跳调度器
     */
    LeaseHeartbeat heartbeat() {
        return heartbeat;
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
     * 模型调用的三种超时。
     *
     * @return 超时配置
     */
    ModelCallLimits modelCallLimits() {
        return modelCallLimits;
    }

    /**
     * 模型调用的单价表。
     *
     * @return 单价表
     */
    ModelPriceTable modelPriceTable() {
        return modelPriceTable;
    }

    /**
     * 被崩溃打断次数的上限。
     *
     * @return 次数上限
     */
    int restartLimit() {
        return restartLimit;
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

        /** 模型渠道到上下文窗口的映射，按登记顺序。 */
        private final Map<String, Integer> contextWindows = new LinkedHashMap<>(INITIAL_CAPACITY);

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

        /** 心跳巡检周期，零表示不自动巡检。 */
        private Duration leaseRenewInterval = DEFAULT_LEASE_RENEW_INTERVAL;

        /** 生成中文本的落库间隔，零表示只推不存。 */
        private Duration progressPersistInterval = DEFAULT_PROGRESS_PERSIST_INTERVAL;

        /** 取消之后等待在途工具退出的宽限时间。 */
        private Duration cancelGrace = DEFAULT_CANCEL_GRACE;

        /** 模型调用首字超时。 */
        private Duration modelFirstTokenTimeout = DEFAULT_MODEL_FIRST_TOKEN_TIMEOUT;

        /** 模型调用空闲超时。 */
        private Duration modelIdleTimeout = DEFAULT_MODEL_IDLE_TIMEOUT;

        /** 模型调用总超时。 */
        private Duration modelTotalTimeout = DEFAULT_MODEL_TOTAL_TIMEOUT;

        /** 模型调用的单价表。 */
        private ModelPriceTable modelPriceTable = ModelPriceTable.NONE;

        /** 运行遥测，默认写日志。 */
        private RunTelemetry telemetry = new LoggingRunTelemetry();

        /** 受理权限策略，默认允许全部。 */
        private AdmissionPermissionPolicy admissionPolicy = AdmissionPermissionPolicy.allowAll();

        /** 每会话排队运行数上限，默认 8。 */
        private int sessionQueueLimit = DEFAULT_QUEUE_LIMIT;

        /** 巡检周期，默认 1 秒；零表示不巡检，只靠释放方接力。 */
        private Duration scanInterval = DEFAULT_SCAN_INTERVAL;

        /** 是否自动接管租约过期的运行，默认开启。 */
        private boolean recoveryEnabled = true;

        /** 被打断次数上限，默认 5。 */
        private int restartLimit = DEFAULT_RESTART_LIMIT;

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
         * 指定一个模型渠道的上下文窗口，不指定就用默认的 16000 个 token。窗口用于回合末判断是否需要压缩。
         *
         * @param channel 渠道名
         * @param tokens  上下文窗口的 token 数
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 渠道名为空或 token 数不是正数
         */
        public Builder contextWindow(String channel, int tokens) {
            Objects.requireNonNull(channel, "渠道名不能为空");
            if (tokens <= 0) {
                throw new IllegalArgumentException(CONTEXT_WINDOW_INVALID);
            }
            contextWindows.put(channel, tokens);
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
         * 指定心跳巡检周期，不指定就取默认的十秒；零表示不自动巡检，只靠每次提交顺带续租。
         * 续租调用放在心跳自己的少量工作线程上，并在周期内摊开。
         *
         * @param interval 巡检周期
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 周期为负数
         */
        public Builder leaseRenewInterval(Duration interval) {
            Objects.requireNonNull(interval, LEASE_RENEW_INTERVAL_REQUIRED);
            if (interval.isNegative()) {
                throw new IllegalArgumentException(LEASE_RENEW_INTERVAL_INVALID);
            }
            this.leaseRenewInterval = interval;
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
         * 指定模型调用的首字超时，不指定就用 30 秒。内核用单调时钟计量，HTTP 客户端自带的超时只作兜底。
         *
         * @param timeout 超时
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 超时不是正数
         */
        public Builder modelFirstTokenTimeout(Duration timeout) {
            this.modelFirstTokenTimeout = requireModelTimeout(timeout);
            return this;
        }

        /**
         * 指定模型调用的空闲超时，不指定就用 60 秒。收到一个片段之后重新计时。
         *
         * @param timeout 超时
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 超时不是正数
         */
        public Builder modelIdleTimeout(Duration timeout) {
            this.modelIdleTimeout = requireModelTimeout(timeout);
            return this;
        }

        /**
         * 指定模型调用的总超时，不指定就用 300 秒。
         *
         * @param timeout 超时
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 超时不是正数
         */
        public Builder modelTotalTimeout(Duration timeout) {
            this.modelTotalTimeout = requireModelTimeout(timeout);
            return this;
        }

        /**
         * 指定模型调用的单价表，不指定就按零成本计算。单价表随适配器提供，宿主可以覆盖。
         *
         * @param table 单价表
         * @return 自身，便于链式调用
         */
        public Builder modelPriceTable(ModelPriceTable table) {
            this.modelPriceTable = Objects.requireNonNull(table, "单价表不能为空");
            return this;
        }

        /**
         * 校验模型调用的超时是正数。
         *
         * @param timeout 超时
         * @return 原值
         */
        private static Duration requireModelTimeout(Duration timeout) {
            Objects.requireNonNull(timeout, MODEL_TIMEOUT_INVALID);
            if (timeout.isZero() || timeout.isNegative()) {
                throw new IllegalArgumentException(MODEL_TIMEOUT_INVALID);
            }
            return timeout;
        }

        /**
         * 指定运行遥测，不指定就把生命周期与治理事件写进日志。
         *
         * @param sink 运行遥测
         * @return 自身，便于链式调用
         */
        public Builder telemetry(RunTelemetry sink) {
            this.telemetry = Objects.requireNonNull(sink, "运行遥测不能为空");
            return this;
        }

        /**
         * 指定受理权限策略，不指定就允许全部受理。
         *
         * @param policy 受理权限策略
         * @return 自身，便于链式调用
         */
        public Builder admissionPermissionPolicy(AdmissionPermissionPolicy policy) {
            this.admissionPolicy = Objects.requireNonNull(policy, "受理权限策略不能为空");
            return this;
        }

        /**
         * 指定每会话排队运行数上限，不指定就用 8。零表示会话忙时不再接受排队。
         *
         * @param limit 排队上限
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 上限为负数
         */
        public Builder sessionQueueLimit(int limit) {
            if (limit < 0) {
                throw new IllegalArgumentException(QUEUE_LIMIT_INVALID);
            }
            this.sessionQueueLimit = limit;
            return this;
        }

        /**
         * 指定巡检周期，不指定就用 1 秒；零表示不巡检，只靠释放方接力推进。巡检同时推进排队运行与过期租约。
         *
         * @param interval 巡检周期
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 周期为负数
         */
        public Builder scanInterval(Duration interval) {
            Objects.requireNonNull(interval, SCAN_INTERVAL_REQUIRED);
            if (interval.isNegative()) {
                throw new IllegalArgumentException(SCAN_INTERVAL_INVALID);
            }
            this.scanInterval = interval;
            return this;
        }

        /**
         * 指定是否自动接管租约过期的运行，不指定就开启。
         *
         * @param enabled 是否自动接管
         * @return 自身，便于链式调用
         */
        public Builder recoveryEnabled(boolean enabled) {
            this.recoveryEnabled = enabled;
            return this;
        }

        /**
         * 指定被崩溃打断次数的上限，不指定就用 5。达到上限的运行以重试超限结束。
         *
         * @param limit 次数上限
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 上限不是正数
         */
        public Builder restartLimit(int limit) {
            if (limit < 1) {
                throw new IllegalArgumentException(RESTART_LIMIT_INVALID);
            }
            this.restartLimit = limit;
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
            for (String channel : contextWindows.keySet()) {
                if (!channels.containsKey(channel)) {
                    throw new IllegalStateException(CHANNEL_WINDOW_UNKNOWN + channel);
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
            ModelCallLimits callLimits = new ModelCallLimits(modelFirstTokenTimeout, modelIdleTimeout,
                    modelTotalTimeout);
            return new Kernel(executionStore, clock, runs, leaseTtl, leaseRenewInterval, progressPersistInterval,
                    cancelGrace, callLimits, modelPriceTable, telemetry, admissionPolicy, sessionQueueLimit,
                    scanInterval, recoveryEnabled, restartLimit, tools, Map.copyOf(channels),
                    Map.copyOf(contextWindows), Map.copyOf(agents));
        }
    }
}
