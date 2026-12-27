package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AdmissionPermissionPolicy;
import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.DagPredicateInput;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.PlanSpec;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.RoutedRunSpec;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalNotifier;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.internal.governance.ApprovalService;
import io.github.ggbnffj.holdfast.internal.governance.CommitObserver;
import io.github.ggbnffj.holdfast.internal.governance.DefaultApprovalPolicy;
import io.github.ggbnffj.holdfast.internal.governance.LoggingApprovalNotifier;
import io.github.ggbnffj.holdfast.internal.governance.ReconciliationService;
import io.github.ggbnffj.holdfast.internal.governance.ToolCatalog;
import io.github.ggbnffj.holdfast.internal.governance.ToolExecutor;
import io.github.ggbnffj.holdfast.internal.orchestration.ChainedPlan;
import io.github.ggbnffj.holdfast.internal.orchestration.DagPlan;
import io.github.ggbnffj.holdfast.internal.orchestration.DefinitionReferences;
import io.github.ggbnffj.holdfast.internal.orchestration.ExecutionPlanCompiler;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallLimits;
import io.github.ggbnffj.holdfast.internal.orchestration.RunStrategy;
import io.github.ggbnffj.holdfast.internal.orchestration.ReActStrategy;
import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.internal.skill.SkillCatalog;
import io.github.ggbnffj.holdfast.internal.skill.SkillLoadTool;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.routing.ConfigVersion;
import io.github.ggbnffj.holdfast.routing.RequestRouter;
import io.github.ggbnffj.holdfast.routing.RouteDecision;
import io.github.ggbnffj.holdfast.skill.SkillPolicy;
import io.github.ggbnffj.holdfast.skill.SkillSource;
import io.github.ggbnffj.holdfast.skill.SkillTools;
import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.BlobStore;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EventBroadcast;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ModelChannelFactory;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelPriceTable;
import io.github.ggbnffj.holdfast.port.QuotaBindingState;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.TraceContextSource;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.RunWaitRecord;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.replay.ReplayReportStore;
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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Flow;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Predicate;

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

    /** 审批的默认超时：五分钟。 */
    private static final Duration DEFAULT_APPROVAL_TIMEOUT = Duration.ofMinutes(5);

    /** 取消之后等待在途工具退出的默认宽限时间。 */
    private static final Duration DEFAULT_CANCEL_GRACE = Duration.ofSeconds(5);

    /** 同一批只读工具的默认并行上限。 */
    static final int DEFAULT_TOOL_PARALLELISM = 4;

    /** DAG 只读节点默认并行上限。 */
    static final int DEFAULT_DAG_PARALLELISM = 4;

    /** 工具批次线程空闲保留时长，秒。 */
    private static final long TOOL_BATCH_KEEP_ALIVE_SECONDS = 60L;

    /** 工具批次线程名的前缀。 */
    private static final String TOOL_BATCH_THREAD_PREFIX = "holdfast-tool-batch-";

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

    /** 内置的单回合编排策略，按编排模式取用。链式在阶段内复用它，整段推进由运行层调度。 */
    private static final Map<OrchestrationMode, RunStrategy> STRATEGIES =
            Map.of(OrchestrationMode.REACT, new ReActStrategy());

    /** 已经可以受理并执行的编排模式。 */
    private static final Set<OrchestrationMode> IMPLEMENTED_MODES =
            Set.of(OrchestrationMode.REACT, OrchestrationMode.CHAINED, OrchestrationMode.DAG);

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

    /** 回放材料清理出错时记录的说明。 */
    private static final String SWEEP_REPLAY_FAILED = "回放材料清理出错，下一次再试：{}";

    /** 接管尝试出错时记录的说明。 */
    private static final String TAKEOVER_FAILED = "接管尝试出错，下一轮重试";

    /** 唤醒尝试出错时记录的说明。 */
    private static final String WAKE_FAILED = "唤醒挂起运输出错，下一轮重试";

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

    /** 编排模式已经有定义与校验，但执行策略还没落地。 */
    private static final String MODE_NOT_IMPLEMENTED = "编排模式尚未实现：";

    /** 链式编排模式缺少链式定义。 */
    private static final String CHAINED_DEFINITION_REQUIRED = "链式编排模式缺少链式定义：";

    /** DAG 编排模式缺少 DAG 定义。 */
    private static final String DAG_DEFINITION_REQUIRED = "DAG 编排模式缺少 DAG 定义：";

    /** DAG 工具节点需要 JSON 编解码器来构造调用参数。 */
    private static final String DAG_CODEC_REQUIRED = "DAG 工具节点需要 JSON 编解码器：";

    /** 请求级执行计划与智能体的编排模式不一致。 */
    private static final String PLAN_MODE_MISMATCH = "请求级执行计划的编排模式与智能体不一致：";

    /** 规则谓词重复注册。 */
    private static final String PREDICATE_DUPLICATED = "规则谓词重复注册：";

    /** 没有注册请求路由器却收到了场景信号。 */
    private static final String ROUTER_ABSENT = "没有注册请求路由器，不能按场景信号选择智能体";

    /** 路由器没有给出智能体。 */
    private static final String ROUTE_AGENT_MISSING = "路由器没有给出智能体键，拒绝猜测";

    /** 路由决策引用了没有注册的配置版本。 */
    private static final String CONFIG_VERSION_ABSENT = "路由决策引用了没有注册的配置版本：";

    /** 配置版本与选中的智能体不一致。 */
    private static final String CONFIG_VERSION_AGENT_MISMATCH = "配置版本的智能体与路由决策不一致：";

    /** 配置版本名重复注册。 */
    private static final String CONFIG_VERSION_DUPLICATED = "配置版本重复注册：";

    /** 技能策略引用了没有扫描到的技能。 */
    private static final String SKILL_ABSENT = "技能策略引用了没有扫描到的技能：";

    /** 阶段门槛没有 JSON 编解码器。 */
    private static final String GATE_CODEC_REQUIRED = "阶段门槛需要 JSON 编解码器：";

    /** 配额并发数超过上限的说明。 */
    private static final String QUOTA_RATE_LIMITED = "配额并发数超过上限，拒绝受理";

    /** 配额运行次数或 token 耗尽的说明。 */
    private static final String QUOTA_BUDGET_EXHAUSTED = "配额运行次数或 token 已耗尽，拒绝受理";

    /** 配额存储不可用时按失败关闭拒绝的说明。 */
    private static final String QUOTA_UNAVAILABLE = "配额存储不可用，按失败关闭拒绝受理";

    /** 临时预占凭据已被过期回收或释放，拒绝受理的说明；与存储故障不同，失败放行也不放行。 */
    private static final String QUOTA_RESERVATION_EXPIRED = "临时配额预占已失效，拒绝受理";

    /** 执行存储不具备配额绑定确认能力、配额又启用时拒绝受理的说明。 */
    private static final String QUOTA_BINDING_UNSUPPORTED = "启用了配额，但执行存储不具备配额绑定确认能力，拒绝受理";

    /** 配额存储不具备临时预占过期回收能力、配额又启用时拒绝受理的说明。 */
    private static final String QUOTA_EXPIRY_UNSUPPORTED = "启用了配额，但配额存储不具备临时预占过期回收能力，拒绝受理";

    /** 结算配额用量失败时记录的说明。 */
    private static final String QUOTA_SETTLE_FAILED = "结算配额用量失败，已记录的运行不受影响";

    /** 过期配额预占扫描的批大小，有界，积压时分多批排空。 */
    static final int QUOTA_EXPIRY_BATCH = 100;

    /** 扫描过期临时预占列表失败时记录的说明；只附异常类别，不打印凭据。 */
    private static final String QUOTA_EXPIRY_SCAN_FAILED = "扫描过期配额预占失败，保留待核对：";

    /** 核对过期临时预占关联失败时记录的说明；只附异常类别，不打印凭据。 */
    private static final String QUOTA_EXPIRY_CHECK_FAILED = "核对过期配额预占关联失败，保留待核对：";

    /** 释放过期临时预占失败时记录的说明；只附异常类别，不打印凭据。 */
    private static final String QUOTA_EXPIRY_RELEASE_FAILED = "释放过期配额预占失败，保留待核对：";

    /** 还没有扫描过过期配额预占的标记。 */
    private static final long NEVER_SCANNED = -1L;

    /** 等待配额绑定的运行扫描批大小，有界，积压时分多批排空。 */
    static final int QUOTA_RECOVERY_BATCH = 100;

    /** 扫描等待配额绑定的运行失败时记录的说明；只附异常类别，不打印正文或凭据。 */
    private static final String QUOTA_RECOVERY_SCAN_FAILED = "扫描等待配额绑定的运行失败，保留待核对：";

    /** 补绑或收口等待绑定运行失败时记录的说明；只附异常类别，不打印正文或凭据。 */
    private static final String QUOTA_RECOVERY_FAILED = "补绑或收口等待配额绑定的运行失败，保留待核对：";

    /** 等待绑定运行的证据与状态矛盾时记录的说明；不打印正文或凭据。 */
    private static final String QUOTA_RECOVERY_CONTRADICTION = "等待配额绑定的运行证据矛盾，保留待核对";

    /** 终态补结扫描的批大小，有界，积压时分多批排空。 */
    static final int QUOTA_SETTLE_BATCH = 100;

    /** 扫描待结算配额凭据失败时记录的说明；只附异常类别，不打印正文或凭据。 */
    private static final String QUOTA_SETTLE_SCAN_FAILED = "扫描待补结配额凭据失败，保留待核对：";

    /** 核对终态运行配额用量失败时记录的说明；只附异常类别，不打印正文或凭据。 */
    private static final String QUOTA_SETTLE_LOOKUP_FAILED = "核对终态运行配额用量失败，保留待核对：";

    /** 终态运行的配额凭据找不到对应运行时记录的说明；不打印正文或凭据。 */
    private static final String QUOTA_SETTLE_CONTRADICTION = "终态运行的配额凭据找不到对应运行，保留待核对";

    /** 终态运行已执行回合但用量缺失时记录的说明；不擅自记零，不打印正文或凭据。 */
    private static final String QUOTA_SETTLE_USAGE_MISSING = "终态运行已执行回合但用量缺失，保留待核对";

    /** 终态补结或退还失败时记录的说明；只附异常类别，不打印正文或凭据。 */
    private static final String QUOTA_SETTLE_RECONCILE_FAILED = "终态补结配额失败，保留待核对：";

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

    /** 配额策略，没有启用时为空。 */
    private final QuotaPolicy quotaPolicy;

    /** 配额存储，没有启用时为空。 */
    private final QuotaStore quotaStore;

    /** 大对象存储，没有启用时为空。 */
    private final BlobStore blobStore;

    /** 跨实例唤醒广播，没有启用时为空。 */
    private final EventBroadcast eventBroadcast;

    /** 回放报告存储，没有启用时为空；为空时报告只在本实例内存里有效。 */
    private final ReplayReportStore replayReportStore;

    /** 追踪上下文来源。 */
    private final TraceContextSource traceSource;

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

    /** 上次清理旧配额数据的单调时钟读数，零表示还没清理过。 */
    private final AtomicLong lastQuotaSweep = new AtomicLong();

    /** 上次扫描过期配额预占的单调时钟读数，负数表示还没扫描过。 */
    private final AtomicLong lastQuotaExpiryScan = new AtomicLong(NEVER_SCANNED);

    /** 是否自动接管租约过期的运行。 */
    private final boolean recoveryEnabled;

    /** 被崩溃打断次数达到这个上限后，运行以重试超限结束。 */
    private final int restartLimit;

    /** 工具注册表与执行入口。 */
    private final ToolCatalog tools;

    /** JSON 编解码端口，阶段门槛解析与工具参数共用；没有登记工具或门槛时可以为空。 */
    private final JsonCodec jsonCodec;

    /** 同一批只读工具的并行上限。 */
    private final int toolParallelism;

    /** DAG 只读节点的并行上限。 */
    private final int dagParallelism;

    /** 是否启用 DAG 节点预算；默认关闭，关闭时节点预算字段不生效，行为与按 Run 计一致。 */
    private final boolean dagNodeBudgetEnabled;

    /** 工具批次等待线程的执行器。 */
    private final Executor toolBatchExecutor;

    /** 内核自己创建的工具批次池，宿主注入执行器时为空。 */
    private final ExecutorService ownedToolBatchPool;

    /** 审批域服务。 */
    private final ApprovalService approvals;

    /** 对账域服务。 */
    private final ReconciliationService reconciliations;

    /** 审批等待的默认超时。 */
    private final Duration approvalTimeout;

    /** 回放材料保留期清理。 */
    private final ReplayRetention replayRetention;

    /** 模型渠道到模型端口的映射。 */
    private final Map<String, ModelPort> channels;

    /** 模型渠道到当前有效配置描述符的映射，用于生成新配置快照与比对是否可复用当前端口。 */
    private final Map<String, ModelChannelConfig> channelConfigs;

    /** 按钉住的渠道配置还原模型端口的工厂，没有登记时为空。 */
    private final ModelChannelFactory modelChannelFactory;

    /** 模型渠道到上下文窗口的映射，按 token 计；没有配置的渠道取默认值。 */
    private final Map<String, Integer> contextWindows;

    /** 智能体键到定义的映射。 */
    private final Map<String, AgentDefinition> agents;

    /** 宿主登记的命名规则谓词，按名称索引。 */
    private final Map<String, Predicate<DagPredicateInput>> predicates;

    /** 请求路由器，没有登记时为空。 */
    private final RequestRouter requestRouter;

    /** 配置版本名到版本的映射。 */
    private final Map<String, ConfigVersion> configVersions;

    /** 配置版本名到配置快照哈希的映射。 */
    private final Map<String, ConfigSnapshotHash> versionHashes;

    /** 启动时扫描到的技能目录。 */
    private final SkillCatalog skillCatalog;

    /** 技能策略。 */
    private final SkillPolicy skillPolicy;

    /** 策略引用到的技能哈希，按名称排序。 */
    private final Map<String, String> skillHashes;

    /** 技能哈希的单一摘要，供运行尝试记录与回放清单使用；没有技能时为空。 */
    private final String skillHash;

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
     * @param toolParallelism 同一批只读工具的并行上限
     * @param dagParallelism DAG 只读节点的并行上限
     * @param dagNodeBudgetEnabled 是否启用 DAG 节点预算
     * @param toolBatchExecutor 工具批次等待线程的执行器，为空时由内核创建
     * @param jsonCodec JSON 编解码端口，阶段门槛解析与工具参数共用
     * @param maxConcurrentRuns 并发运行上限，用来给工具批次池定上界
     * @param approvals 审批域服务
     * @param approvalPolicy 审批与对账共用的授权策略
     * @param approvalTimeout 审批等待的默认超时
     * @param replayRetention 回放材料保留期
     * @param channels 模型渠道到模型端口的映射
     * @param channelConfigs 模型渠道到有效配置描述符的映射
     * @param modelChannelFactory 按钉住的渠道配置还原模型端口的工厂，可以为空
     * @param contextWindows 模型渠道到上下文窗口的映射
     * @param agents   智能体键到定义的映射
     * @param predicates 宿主登记的命名规则谓词
     * @param requestRouter 请求路由器，没有时为空
     * @param configVersions 配置版本名到版本的映射
     * @param skillCatalog 启动时扫描到的技能目录
     * @param skillPolicy 技能策略
     * @param skillHashes 策略引用到的技能哈希
     * @param quotaPolicy 配额策略，没有启用时为空
     * @param quotaStore 配额存储，没有启用时为空
     * @param blobStore 大对象存储，没有启用时为空
     * @param eventBroadcast 跨实例唤醒广播，没有启用时为空
     * @param replayReportStore 回放报告存储，没有启用时为空
     * @param traceSource 追踪上下文来源
     */
    private Kernel(ExecutionStore store, Clock clock, RunExecutor runs, Duration lease,
            Duration leaseRenewInterval, Duration progressPersistInterval, Duration cancelGrace,
            ModelCallLimits modelCallLimits, ModelPriceTable modelPriceTable, RunTelemetry telemetry,
            AdmissionPermissionPolicy admissionPolicy, int queueLimit, Duration scanInterval, boolean recoveryEnabled,
            int restartLimit, ToolCatalog tools, int toolParallelism, int dagParallelism,
            boolean dagNodeBudgetEnabled, Executor toolBatchExecutor,
            JsonCodec jsonCodec, int maxConcurrentRuns, ApprovalService approvals, ApprovalPolicy approvalPolicy,
            Duration approvalTimeout, Duration replayRetention, Map<String, ModelPort> channels,
            Map<String, ModelChannelConfig> channelConfigs, ModelChannelFactory modelChannelFactory,
            Map<String, Integer> contextWindows, Map<String, AgentDefinition> agents,
            Map<String, Predicate<DagPredicateInput>> predicates, RequestRouter requestRouter,
            Map<String, ConfigVersion> configVersions, SkillCatalog skillCatalog, SkillPolicy skillPolicy,
            Map<String, String> skillHashes, QuotaPolicy quotaPolicy, QuotaStore quotaStore, BlobStore blobStore,
            EventBroadcast eventBroadcast, ReplayReportStore replayReportStore, TraceContextSource traceSource) {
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
        this.jsonCodec = jsonCodec;
        this.toolParallelism = toolParallelism;
        this.dagParallelism = dagParallelism;
        this.dagNodeBudgetEnabled = dagNodeBudgetEnabled;
        if (toolBatchExecutor == null) {
            long capacity = (long) maxConcurrentRuns * toolParallelism;
            int bound = (int) Math.min(Integer.MAX_VALUE, Math.max(toolParallelism, capacity));
            this.ownedToolBatchPool = new ThreadPoolExecutor(0, bound, TOOL_BATCH_KEEP_ALIVE_SECONDS,
                    TimeUnit.SECONDS, new SynchronousQueue<>(), toolBatchThreads());
            this.toolBatchExecutor = ownedToolBatchPool;
        } else {
            this.ownedToolBatchPool = null;
            this.toolBatchExecutor = toolBatchExecutor;
        }
        this.approvals = approvals;
        this.reconciliations = new ReconciliationService(store, approvalPolicy, clock, this::startSuccessor);
        this.approvalTimeout = approvalTimeout;
        this.replayRetention = new ReplayRetention(store, clock, replayRetention);
        this.channels = channels;
        this.channelConfigs = channelConfigs;
        this.modelChannelFactory = modelChannelFactory;
        this.contextWindows = contextWindows;
        this.agents = agents;
        this.predicates = predicates;
        this.requestRouter = requestRouter;
        this.configVersions = configVersions;
        this.skillCatalog = skillCatalog;
        this.skillPolicy = skillPolicy;
        this.skillHashes = Map.copyOf(skillHashes);
        this.quotaPolicy = quotaPolicy == null ? QuotaPolicy.disabled() : quotaPolicy;
        this.quotaStore = quotaStore;
        this.blobStore = blobStore;
        this.eventBroadcast = eventBroadcast;
        this.replayReportStore = replayReportStore;
        this.traceSource = traceSource == null ? TraceContextSource.NONE : traceSource;
        this.skillHash = skillHashes.isEmpty() ? null : ConfigSnapshots.hashSkills(skillHashes).value();
        Map<String, ConfigSnapshotHash> computed = new HashMap<>(agents.size());
        for (AgentDefinition definition : agents.values()) {
            ConfigSnapshot snapshot = snapshotFor(definition);
            computed.put(definition.key(), snapshot.hash());
            storeSnapshot(snapshot);
            snapshots.put(snapshot.hash(), definition);
        }
        Map<String, ConfigSnapshotHash> versions = new HashMap<>(configVersions.size());
        for (Map.Entry<String, ConfigVersion> entry : configVersions.entrySet()) {
            AgentDefinition versionDefinition = entry.getValue().definition();
            ConfigSnapshot snapshot = snapshotFor(versionDefinition);
            versions.put(entry.getKey(), snapshot.hash());
            storeSnapshot(snapshot);
            snapshots.put(snapshot.hash(), versionDefinition);
        }
        this.versionHashes = Map.copyOf(versions);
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
        ConfigSnapshotHash pinned = pinRequestPlan(definition, spec.plan());
        AgentDefinition effective = pinned == null ? definition : definition(pinned);
        ConfigSnapshotHash expected = pinned == null ? hashes.get(definition.key()) : pinned;
        if (spec.requestId() != null) {
            Optional<RunRecord> existing = store.findRun(IdempotencyKey.of(callerRef, spec.requestId()));
            if (existing.isPresent()) {
                RunRecord record = existing.get();
                if (!record.input().equals(spec.input()) || !expected.equals(record.configHash())) {
                    throw new AdmissionRejectedException(AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT,
                            ADMISSION_CONFLICT + "已对应运行 " + record.runId().value());
                }
                requirePermitted(callerRef, definition.key(), record.sessionId());
                return duplicateHandle(record);
            }
        }
        SessionRecord session = store.createSession(definition.key(), callerRef, clock.now());
        // 一次性运行的私有会话总是空闲的，繁忙策略对它不适用；显式用跟进，避免智能体的默认策略影响它。
        return admitInternal(session, spec.input(), spec.requestId(), BusyPolicy.FOLLOW_UP, spec.scopeRef(),
                effective, pinned, null);
    }

    /**
     * 按场景信号路由后发起一次性运行：场景信号交给宿主路由器，路由器给出智能体与配置版本；
     * 没有路由器或没有给出智能体时拒绝受理，不猜。
     *
     * @param spec 带场景信号的运行请求
     * @return 运行句柄
     * @throws IllegalArgumentException 没有路由器、路由结果缺失、配置版本不存在或请求不合法
     */
    @Override
    public RunHandle start(RoutedRunSpec spec) {
        requireAccepting();
        Objects.requireNonNull(spec, "运行规格不能为空");
        String callerRef = requireCaller(spec.callerRef());
        if (requestRouter == null) {
            throw new IllegalArgumentException(ROUTER_ABSENT);
        }
        RouteDecision decision = requestRouter.route(spec.signal(), callerRef, spec.scopeRef());
        if (decision == null || decision.agentKey() == null || decision.agentKey().isBlank()) {
            throw new IllegalArgumentException(ROUTE_AGENT_MISSING);
        }
        AgentDefinition base = definition(decision.agentKey());
        AgentDefinition effective = base;
        ConfigSnapshotHash selected = hashes.get(base.key());
        if (decision.configVersion() != null) {
            ConfigVersion version = configVersions.get(decision.configVersion());
            if (version == null) {
                throw new IllegalArgumentException(CONFIG_VERSION_ABSENT + decision.configVersion());
            }
            if (!version.definition().key().equals(base.key())) {
                throw new IllegalArgumentException(CONFIG_VERSION_AGENT_MISMATCH + decision.configVersion()
                        + " 是 " + version.definition().key() + "，路由是 " + base.key());
            }
            effective = version.definition();
            selected = versionHashes.get(decision.configVersion());
        }
        requirePermitted(callerRef, effective.key(), null);
        ConfigSnapshotHash pinned = pinRequestPlan(effective, spec.plan());
        AgentDefinition runDefinition = pinned == null ? effective : definition(pinned);
        if (pinned == null) {
            requireImplementedMode(runDefinition);
        }
        ConfigSnapshotHash expected = pinned == null ? selected : pinned;
        if (spec.requestId() != null) {
            Optional<RunRecord> existing = store.findRun(IdempotencyKey.of(callerRef, spec.requestId()));
            if (existing.isPresent()) {
                RunRecord record = existing.get();
                if (!record.input().equals(spec.input()) || !expected.equals(record.configHash())) {
                    throw new AdmissionRejectedException(AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT,
                            ADMISSION_CONFLICT + "已对应运行 " + record.runId().value());
                }
                requirePermitted(callerRef, runDefinition.key(), record.sessionId());
                return duplicateHandle(record);
            }
        }
        SessionRecord session = store.createSession(runDefinition.key(), callerRef, clock.now());
        return admitInternal(session, spec.input(), spec.requestId(), BusyPolicy.FOLLOW_UP, spec.scopeRef(),
                runDefinition, pinned == null ? expected : pinned, decision);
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
     * 回放一次已经结束的运行：生成隔离的临时会话并按模式重放。回放器同步执行，不经过排队巡检，
     * 回放运行的作用域带标记，普通运行路径看到它时直接跳过。
     *
     * @param runId 原运行标识
     * @param mode  回放模式
     * @return 回放报告
     */
    ReplayReport replay(RunId runId, ReplayMode mode) {
        return new ReplayEngine(this).replay(runId, mode);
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
     * 受理一次运行：校验调用者与权限，先按幂等键查重，再按繁忙策略与队列上限裁定，随后在写库前预占配额，
     * 建好信号，把一次运行尝试交给执行器。命中幂等键时直接返回已有的运行，不再调度；配额不足时不写任何运行行；
     * 排队的运行只留给接力与巡检推进。
     *
     * @param session   会话记录，智能体键与归属引用取自这里
     * @param input     用户输入
     * @param requestId 请求标识，不去重时为空
     * @param whenBusy  繁忙策略，为空时取智能体的默认值
     * @param scopeRef  宿主传入的作用域引用，可空
     * @return 运行句柄，在运行开始之前就返回；插话与仅忙时接受返回当前运行的句柄
     * @throws IllegalArgumentException 会话的智能体没有注册
     * @throws AdmissionRejectedException 调用者无效、权限拒绝、幂等冲突、队列已满、会话忙或空闲
     */
    RunHandle admit(SessionRecord session, String input, String requestId, BusyPolicy whenBusy, String scopeRef) {
        return admitInternal(session, input, requestId, whenBusy, scopeRef, null, null, null);
    }

    /**
     * 不带作用域的一次受理，供会话发消息路径使用；作用域由 Task 或一次性运行显式传入时走带作用域的重载。
     *
     * @param session   会话记录
     * @param input     用户输入
     * @param requestId 请求标识
     * @param whenBusy  繁忙策略
     * @return 运行句柄
     */
    RunHandle admit(SessionRecord session, String input, String requestId, BusyPolicy whenBusy) {
        return admit(session, input, requestId, whenBusy, null);
    }

    /**
     * 受理的实现：校验之后按幂等、繁忙与队列裁定。
     *
     * @param session   会话记录
     * @param input     用户输入
     * @param requestId 请求标识
     * @param whenBusy  繁忙策略
     * @param scopeRef   作用域引用
     * @param effective  本次受理使用的定义，请求级计划已经钉住时是派生定义
     * @param pinned     钉住的配置快照哈希，没有请求级计划时为空
     * @param route      路由决策，没有场景信号时为空
     * @return 运行句柄
     */
    private RunHandle admitInternal(SessionRecord session, String input, String requestId, BusyPolicy whenBusy,
            String scopeRef, AgentDefinition effective, ConfigSnapshotHash pinned, RouteDecision route) {
        requireAccepting();
        Objects.requireNonNull(session, "会话记录不能为空");
        String callerRef = requireCaller(session.ownerRef());
        AgentDefinition definition = effective == null ? definition(session.agentKey()) : effective;
        requirePermitted(callerRef, definition.key(), session.sessionId());
        if (effective == null) {
            requireImplementedMode(definition);
        }
        RunHandle existing = existingRunHandle(callerRef, definition, input, requestId, pinned);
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
        ConfigSnapshotHash configHash = pinned == null ? hashes.get(definition.key()) : pinned;
        Instant now = clock.now();
        String reservationId = reserveQuotaBeforeAdmission(callerRef, scopeRef, now);
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(callerRef, requestId,
                configHash, input, now, scopeRef, null, 0L, reservationId);
        AdmissionResult result;
        try {
            result = store.admitRun(session.sessionId(), draft, queueLimit);
        } catch (RuntimeException exception) {
            releaseQuotaReservation(reservationId, callerRef, scopeRef, now);
            throw exception;
        }
        if (result.status() == AdmissionResult.Status.QUEUE_FULL) {
            releaseQuotaReservation(reservationId, callerRef, scopeRef, now);
            throw new AdmissionRejectedException(AdmissionRejectedException.Reason.QUEUE_FULL,
                    QUEUE_FULL + queueLimit + "，会话 " + session.sessionId().value());
        }
        if (result.status() == AdmissionResult.Status.CONFLICT) {
            releaseQuotaReservation(reservationId, callerRef, scopeRef, now);
            throw new AdmissionRejectedException(AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT,
                    ADMISSION_CONFLICT + "已对应运行 " + result.run().runId().value());
        }
        RunRecord record = result.run();
        boolean duplicate = result.status() == AdmissionResult.Status.EXISTING;
        if (duplicate) {
            releaseQuotaReservation(reservationId, callerRef, scopeRef, now);
        } else {
            bindQuotaReservation(reservationId, record);
        }
        RunSignals signals = pending.computeIfAbsent(record.runId(), ignored -> new RunSignals());
        if (route != null) {
            signals.routeDecision(route);
        }
        if (!duplicate) {
            telemetry.runQueued(record.runId(), record.configHash());
            if (route != null) {
                telemetry.requestRouted(record.runId(), route.agentKey(), route.configVersion(), route.variant());
            }
        }
        if (duplicate) {
            completeIfTerminal(signals, record);
        } else {
            try {
                schedule(record.runId());
            } catch (RuntimeException exception) {
                pending.remove(record.runId(), signals);
                discardOrCancel(record);
                releaseQuota(record);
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
     * @param pinned     本次钉住的配置快照哈希，没有请求级计划时为空
     * @return 已有的运行句柄，没有命中的幂等键时为空
     * @throws AdmissionRejectedException 键相同但内容不同，或调用者无权访问已有运行的会话
     */
    private RunHandle existingRunHandle(String callerRef, AgentDefinition definition, String input, String requestId,
            ConfigSnapshotHash pinned) {
        if (requestId == null) {
            return null;
        }
        Optional<RunRecord> existing = store.findRun(IdempotencyKey.of(callerRef, requestId));
        if (existing.isEmpty()) {
            return null;
        }
        RunRecord record = existing.get();
        if (!record.input().equals(input) || pinned != null && !pinned.equals(record.configHash())) {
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
     * 受理写库前原子预占配额：先用临时凭据占住运行次数、估算 token 与并发名额，写库后再绑定到运行标识。
     * 超限或存储不可用且不允许放行时直接拒绝，不写任何运行行；存储故障允许放行时退回无预占。
     * 两个存储不具备配额恢复要求的能力时同样在写库前拒绝并说明差距，不退回到没有绑定确认或临时预占永不回收的旧行为。
     *
     * @param callerRef 调用者标识
     * @param scopeRef  作用域引用
     * @param now       本次受理时刻，同时作为运行受理时间与周期折算依据
     * @return 临时预占凭据，没有预占时为空
     * @throws AdmissionRejectedException 配额超限、存储不可用且不允许放行，或存储不具备配额能力
     */
    private String reserveQuotaBeforeAdmission(String callerRef, String scopeRef, Instant now) {
        if (!quotaPolicy.enabled() || ReplayEngine.isReplayMarked(scopeRef)) {
            return null;
        }
        if (quotaStore == null) {
            rejectQuota(AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE, QUOTA_UNAVAILABLE);
            return null;
        }
        if (!store.supportsQuotaBinding()) {
            rejectQuota(AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE, QUOTA_BINDING_UNSUPPORTED);
            return null;
        }
        if (!quotaStore.supportsTemporaryExpiry()) {
            rejectQuota(AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE, QUOTA_EXPIRY_UNSUPPORTED);
            return null;
        }
        String reservationId = "quota-" + UUID.randomUUID();
        QuotaStore.Request request = new QuotaStore.Request(reservationId, quotaKey(scopeRef, callerRef),
                callerRef, quotaPolicy.periodStart(now), quotaPolicy.estimatedTokens(), quotaPolicy.maxRuns(),
                quotaPolicy.maxTokens(), quotaPolicy.maxConcurrency(), now.plus(quotaPolicy.temporaryTtl()));
        QuotaStore.Decision decision;
        try {
            decision = quotaStore.reserve(request);
        } catch (RuntimeException exception) {
            if (quotaPolicy.failOpen()) {
                LOGGER.warn(QUOTA_UNAVAILABLE + "，按放行继续：" + exception.getMessage());
                return null;
            }
            rejectQuota(AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE, QUOTA_UNAVAILABLE);
            return null;
        }
        if (!decision.granted()) {
            AdmissionRejectedException.Reason reason = decision.rejection() == QuotaStore.Rejection.RATE_LIMITED
                    ? AdmissionRejectedException.Reason.RATE_LIMITED
                    : AdmissionRejectedException.Reason.BUDGET_EXHAUSTED;
            String message = reason == AdmissionRejectedException.Reason.RATE_LIMITED
                    ? QUOTA_RATE_LIMITED : QUOTA_BUDGET_EXHAUSTED;
            rejectQuota(reason, message);
        }
        return decision.reservation() == null ? reservationId : decision.reservation().reservationId();
    }

    /**
     * 把临时预占凭据绑定到刚写入的运行标识，并把运行的配额绑定态从等待绑定改为已绑定。
     *
     * 语义说明：
     * 凭据已经被过期回收或释放时，不论失败关闭还是显式放行都拒绝受理并丢弃刚写入的排队运行：已失效的凭据
     * 不得使运行获得派发资格，这不是存储故障，显式放行只针对存储故障。只有配额存储读写失败才按故障姿态处理：
     * 失败放行记日志并把运行标记为无配额可执行；失败关闭丢弃刚写入的排队运行并拒绝受理。
     * 绑定成功但确认绑定态失败时，失败关闭按已绑定的运行标识释放预占后丢弃并拒绝，失败放行则尝试清掉等待绑定态。
     *
     * @param reservationId 临时预占凭据，没有预占时为空
     * @param record        刚写入的运行记录
     * @throws AdmissionRejectedException 凭据已失效，或存储故障且不允许放行
     */
    private void bindQuotaReservation(String reservationId, RunRecord record) {
        if (reservationId == null || quotaStore == null) {
            return;
        }
        boolean bound;
        try {
            bound = quotaStore.bindIfPresent(reservationId, record.runId().value());
        } catch (RuntimeException exception) {
            if (bindingSettledElsewhere(record)) {
                return;
            }
            releaseQuotaReservation(reservationId, record.callerRef(), record.scopeRef(), record.createdAt());
            releaseQuota(record);
            if (quotaPolicy.failOpen()) {
                LOGGER.warn(QUOTA_UNAVAILABLE + "，绑定预占到运行失败，按放行继续："
                        + exception.getClass().getSimpleName());
                markQuotaExecutableWithoutQuota(record);
                return;
            }
            rejectQuota(record, AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE, QUOTA_UNAVAILABLE);
            return;
        }
        if (!bound) {
            LOGGER.warn(QUOTA_RESERVATION_EXPIRED + "：" + record.runId().value());
            rejectQuota(record, AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE, QUOTA_RESERVATION_EXPIRED);
            return;
        }
        try {
            if (!store.markQuotaBound(record.runId())) {
                throw new StorageException("确认配额绑定失败：运行不在等待绑定态");
            }
        } catch (RuntimeException exception) {
            if (bindingSettledElsewhere(record)) {
                return;
            }
            releaseQuota(record);
            if (quotaPolicy.failOpen()) {
                LOGGER.warn(QUOTA_UNAVAILABLE + "，确认配额绑定失败，按放行继续："
                        + exception.getClass().getSimpleName());
                markQuotaExecutableWithoutQuota(record);
                return;
            }
            rejectQuota(record, AdmissionRejectedException.Reason.QUOTA_UNAVAILABLE, QUOTA_UNAVAILABLE);
        }
    }

    /**
     * 绑定调用出错之后核对运行行：另一个实例可能已经按持久关联补绑并确认，或已经按显式放行清掉等待绑定。
     * 读取失败时按仍待处理对待，交给故障姿态收口。
     *
     * @param record 刚写入的运行记录
     * @return 运行已经离开等待绑定态时为 true
     */
    private boolean bindingSettledElsewhere(RunRecord record) {
        try {
            RunRecord current = store.run(record.runId()).orElse(null);
            return current != null && current.quotaBinding() != QuotaBindingState.PENDING;
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_UNAVAILABLE + "，核对运行绑定态失败，按故障姿态处理："
                    + exception.getClass().getSimpleName());
            return false;
        }
    }

    /**
     * 显式放行时把运行从等待绑定改为无配额可执行，避免等待绑定的运行被调度保护挡在队列里。
     * 只在配额存储故障且策略为显式放行时调用；凭据已失效的运行在调用前已经被拒绝，不会走到这里。
     *
     * @param record 运行记录
     */
    private void markQuotaExecutableWithoutQuota(RunRecord record) {
        try {
            if (!store.clearQuotaBinding(record.runId())) {
                LOGGER.warn(QUOTA_UNAVAILABLE + "，清除等待绑定态未生效，运行不会被调度");
            }
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_UNAVAILABLE + "，清除等待绑定态失败，运行不会被调度："
                    + exception.getClass().getSimpleName());
        }
    }

    /**
     * 按临时凭据释放一次预占，用于受理未成功或命中已有运行的场景。释放失败只记日志。
     *
     * @param reservationId 临时预占凭据，没有预占时为空
     * @param callerRef     调用者标识
     * @param scopeRef      作用域引用
     * @param now           受理时刻
     */
    private void releaseQuotaReservation(String reservationId, String callerRef, String scopeRef, Instant now) {
        if (reservationId == null || quotaStore == null) {
            return;
        }
        try {
            quotaStore.release(reservationId, quotaKey(scopeRef, callerRef), quotaPolicy.periodStart(now));
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_SETTLE_FAILED + "，释放预占失败：" + exception.getMessage());
        }
    }

    /**
     * 在还没有写入运行行时拒绝受理：只记遥测并抛出，不触碰任何运行事实。
     *
     * @param reason  拒绝原因
     * @param message 说明
     */
    private void rejectQuota(AdmissionRejectedException.Reason reason, String message) {
        telemetry.quotaRejected(reason.name());
        throw new AdmissionRejectedException(reason, message);
    }

    /**
     * 取消刚受理但配额不足的运行，并抛出受理拒绝。优先丢弃这条还没有调度、也没有条目的排队运行，
     * 让同一个 requestId 的重试重新走受理与配额判定；丢弃不可行时退回取消排队运行，保证不留下可被巡检调度的运行。
     *
     * @param record  运行记录
     * @param reason  拒绝原因
     * @param message 说明
     */
    private void rejectQuota(RunRecord record, AdmissionRejectedException.Reason reason, String message) {
        discardOrCancel(record);
        pending.remove(record.runId());
        telemetry.quotaRejected(reason.name());
        throw new AdmissionRejectedException(reason, message + "：" + record.runId().value());
    }

    /**
     * 丢弃一次刚受理、还没有真正开始的运行。丢弃返回 false 或抛出异常时退回取消：先登记取消请求，再取消排队运行，
     * 保证不留下可被巡检调度的运行。不抛异常，只记日志。
     *
     * @param record 运行记录
     */
    private void discardOrCancel(RunRecord record) {
        try {
            if (store.discardQueued(record.runId())) {
                return;
            }
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_UNAVAILABLE + "，丢弃刚受理的排队运行时出错，退回取消："
                    + exception.getMessage());
        }
        try {
            Instant now = clock.now();
            store.requestCancel(record.runId(), now);
            store.cancelQueued(record.runId(), now);
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_UNAVAILABLE + "，取消排队运行时出错：" + exception.getMessage());
        }
    }

    /**
     * 释放一次已经预占、但运行没有真正开始的配额：归还运行次数、估算 token 与并发名额。
     * 释放失败只记日志，不改变已经写下的运行事实。
     *
     * @param record 运行记录
     */
    private void releaseQuota(RunRecord record) {
        if (!quotaPolicy.enabled() || quotaStore == null || ReplayEngine.isReplayMarked(record.scopeRef())) {
            return;
        }
        try {
            quotaStore.release(record.runId().value(), quotaKey(record.scopeRef(), record.callerRef()),
                    quotaPolicy.periodStart(record.createdAt()));
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_SETTLE_FAILED + "，释放预占失败：" + exception.getMessage());
        }
    }

    /**
     * 运行进入终态后按实际用量结算配额。结算失败只记日志，不改变已经写下的运行事实；
     * 已执行回合但物化用量为零时视为用量缺失，不擅自记零，保留预占待终态对账与人工处置。
     *
     * @param runId 运行标识
     */
    void settleQuota(RunId runId) {
        if (!quotaPolicy.enabled() || quotaStore == null) {
            return;
        }
        RunRecord record;
        try {
            record = store.run(runId).orElse(null);
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_SETTLE_LOOKUP_FAILED + exception.getClass().getSimpleName());
            return;
        }
        if (record == null || !record.status().terminal() || ReplayEngine.isReplayMarked(record.scopeRef())) {
            return;
        }
        long actualTokens = (long) record.usage().inputTokens() + record.usage().outputTokens();
        if (usageMissing(record, actualTokens)) {
            LOGGER.warn(QUOTA_SETTLE_USAGE_MISSING);
            return;
        }
        try {
            quotaStore.settle(runId.value(), quotaKey(record.scopeRef(), record.callerRef()),
                    quotaPolicy.periodStart(record.createdAt()), actualTokens);
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_SETTLE_FAILED + "：" + exception.getClass().getSimpleName());
        }
    }

    /**
     * 判断终态运行的物化用量是否缺失：已经执行过回合却记到零 token，说明用量事实没有落下来。
     * 从未执行回合的运行零用量是合法的，例如排队中取消按既有约定结算零 token。
     *
     * @param record       终态运行记录
     * @param actualTokens 物化的输入加输出 token
     * @return 用量缺失时为 true
     */
    private static boolean usageMissing(RunRecord record, long actualTokens) {
        return record.turnCount() > 0 && actualTokens == 0L;
    }

    /**
     * 配额键：优先使用宿主传入的作用域引用，没有时退回调用者标识。
     *
     * @param scopeRef  作用域引用
     * @param callerRef 调用者标识
     * @return 配额键
     */
    private static String quotaKey(String scopeRef, String callerRef) {
        return scopeRef == null || scopeRef.isBlank() ? callerRef : scopeRef;
    }

    /**
     * 提交观察者：记录提交耗时，并在提交成功后广播条目顺序号。广播失败只影响实时性。
     *
     * @return 提交观察者
     */
    CommitObserver commitObserver() {
        RunTelemetry sink = telemetry;
        EventBroadcast broadcast = eventBroadcast;
        return new CommitObserver() {

            /**
             * 记录一次提交耗时。
             *
             * @param durationMillis 耗时毫秒数
             * @param committed      是否过闸成功
             */
            @Override
            public void observe(long durationMillis, boolean committed) {
                sink.storeCommit(durationMillis, committed);
            }

            /**
             * 广播一个已经提交的条目顺序号。
             *
             * @param sessionId 会话标识
             * @param seq       条目顺序号
             */
            @Override
            public void appended(SessionId sessionId, long seq) {
                if (broadcast == null) {
                    return;
                }
                try {
                    broadcast.publish(sessionId.value(), seq);
                } catch (RuntimeException exception) {
                    // 唤醒只是加速器，失败由轮询兜底。
                }
            }
        };
    }

    /**
     * 按保留期清理旧配额数据，最多每小时一次。
     */
    private void sweepQuotaUsage() {
        if (!quotaPolicy.enabled() || quotaStore == null) {
            return;
        }
        long now = clock.nanoTime();
        long last = lastQuotaSweep.get();
        long interval = Duration.ofHours(1).toNanos();
        if (last != 0L && now - last < interval) {
            return;
        }
        if (!lastQuotaSweep.compareAndSet(last, now)) {
            return;
        }
        try {
            quotaStore.deleteUsageBefore(clock.now().minus(quotaPolicy.retention()));
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_SETTLE_FAILED + "，清理旧配额数据出错：" + exception.getMessage());
        }
    }

    /**
     * 巡检：先按等待绑定态补绑已受理但绑定未确认的运行，再对账终态补结的配额凭据，再取一批排队中的运行交给
     * 执行器尝试推进；自动接管打开时，再取一批租约过期的会话尝试抢占；最后扫描到期的等待，唤醒挂起中的运行。
     * 取不到并发许可或已经被本实例持有都留在存储里，下一轮再试。释放方的接力是主路径，这里是兜底。
     */
    void sweepQueuedRuns() {
        if (shuttingDown.get()) {
            return;
        }
        try {
            recoverPendingQuotaBindings();
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_RECOVERY_SCAN_FAILED + exception.getClass().getSimpleName());
        }
        try {
            reconcileTerminalQuotaSettlements();
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_SETTLE_RECONCILE_FAILED + exception.getClass().getSimpleName());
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
            for (RunWaitRecord due : store.dueRunWaits(clock.now(), runs.capacity())) {
                runs.execute(due.runId(), () -> wake(due.runId()));
            }
        } catch (RuntimeException exception) {
            LOGGER.error(SWEEP_FAILED, exception);
        }
        sweepReplayMaterials();
        sweepQuotaUsage();
        sweepExpiredQuotaIfDue();
    }

    /**
     * 按扫描间隔 S 触发一次过期临时预占的核对与回收，最多每 S 一次。扫描失败或无法判断的凭据保留待核对，
     * 下一个扫描周期重试。
     */
    private void sweepExpiredQuotaIfDue() {
        if (!quotaPolicy.enabled() || quotaStore == null) {
            return;
        }
        long now = clock.nanoTime();
        long interval = quotaPolicy.expiryScanInterval().toNanos();
        long last = lastQuotaExpiryScan.get();
        if (last != NEVER_SCANNED && now - last < interval) {
            return;
        }
        if (!lastQuotaExpiryScan.compareAndSet(last, now)) {
            return;
        }
        sweepExpiredQuotaReservations();
    }

    /**
     * 扫描一批已经到期的临时预占凭据：先在运行存储按持久关联核对是否已经形成运行，有运行则不回收，留给恢复路径补绑；
     * 确认没有运行后在配额存储按凭据自己保存的作用域与原周期条件释放，重复或并发扫描至多退还一次。
     * 运行存储无法判断或两端存储异常时保留待核对，只记低基数诊断，不打印正文或凭据；单项异常不阻塞其他项。
     *
     * @return 本次实际退还的预占数
     */
    int sweepExpiredQuotaReservations() {
        if (!quotaPolicy.enabled() || quotaStore == null) {
            return 0;
        }
        Instant now = clock.now();
        List<String> expired;
        try {
            expired = quotaStore.expiredTemporaryReservations(now, QUOTA_EXPIRY_BATCH);
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_EXPIRY_SCAN_FAILED + exception.getClass().getSimpleName());
            return 0;
        }
        if (expired == null || expired.isEmpty()) {
            return 0;
        }
        int released = 0;
        for (String reservationId : expired) {
            if (reservationId == null) {
                continue;
            }
            try {
                Optional<RunRecord> linked = store.runByQuotaReservation(reservationId);
                if (linked.isPresent()) {
                    continue;
                }
            } catch (RuntimeException exception) {
                LOGGER.warn(QUOTA_EXPIRY_CHECK_FAILED + exception.getClass().getSimpleName());
                continue;
            }
            try {
                if (quotaStore.releaseExpiredTemporary(reservationId, now)) {
                    released++;
                }
            } catch (RuntimeException exception) {
                LOGGER.warn(QUOTA_EXPIRY_RELEASE_FAILED + exception.getClass().getSimpleName());
            }
        }
        return released;
    }

    /**
     * 恢复一批已经受理、配额绑定未确认的运行：按运行行上的临时预占凭据核对并补绑，绑定前不调度；
     * 凭据已失效且确未执行时安全收口，存储异常或证据矛盾时保留待核对并记低基数诊断，不冒险退还。
     * 两个存储不具备配额绑定确认或临时预占过期能力时什么都不做，不触碰旧行为。
     *
     * @return 本次补绑或安全收口成功的运行数
     */
    int recoverPendingQuotaBindings() {
        if (!quotaPolicy.enabled() || quotaStore == null) {
            return 0;
        }
        if (!store.supportsQuotaBinding() || !quotaStore.supportsTemporaryExpiry()) {
            return 0;
        }
        List<RunRecord> pending;
        try {
            pending = store.runsPendingQuotaBinding(QUOTA_RECOVERY_BATCH);
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_RECOVERY_SCAN_FAILED + exception.getClass().getSimpleName());
            return 0;
        }
        if (pending == null || pending.isEmpty()) {
            return 0;
        }
        int recovered = 0;
        for (RunRecord run : pending) {
            if (run == null) {
                continue;
            }
            try {
                if (recoverPendingQuotaBinding(run)) {
                    recovered++;
                }
            } catch (RuntimeException exception) {
                LOGGER.warn(QUOTA_RECOVERY_FAILED + exception.getClass().getSimpleName());
            }
        }
        return recovered;
    }

    /**
     * 核对并处理一个等待绑定的运行：终态运行按从未执行释放预占并清掉等待绑定；排队中的运行先用持久关联的
     * 临时凭据绑定到运行标识，再确认运行行的绑定态；凭据已经失效时按未执行路径安全收口。
     * 任何存储异常都向上抛出，由调用方保留待核对并在下一轮重试，不冒险退还。
     *
     * @param run 等待绑定的运行
     * @return 本次补绑或安全收口成功时为 true
     */
    private boolean recoverPendingQuotaBinding(RunRecord run) {
        String reservationId = run.quotaReservationId();
        if (reservationId == null || reservationId.isBlank()) {
            LOGGER.warn(QUOTA_RECOVERY_CONTRADICTION);
            return false;
        }
        if (run.status().terminal()) {
            return closeTerminalUnboundRun(run, reservationId);
        }
        boolean bound = quotaStore.bindIfPresent(reservationId, run.runId().value());
        if (!bound) {
            return safelyExitUnboundRun(run);
        }
        if (!store.markQuotaBound(run.runId())) {
            if (store.run(run.runId()).isEmpty()) {
                releaseQuota(run);
            }
            return false;
        }
        releaseIfTerminalAfterBinding(run);
        return true;
    }

    /**
     * 补绑确认之后运行可能已经被取消或失败：它从未执行，按释放语义归还预占，不按实际用量结算。
     * 读取失败只记低基数诊断，运行已经是已绑定终态，留给终态对账重试。
     *
     * @param run 等待绑定的运行
     */
    private void releaseIfTerminalAfterBinding(RunRecord run) {
        RunRecord current;
        try {
            current = store.run(run.runId()).orElse(null);
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_RECOVERY_FAILED + exception.getClass().getSimpleName());
            return;
        }
        if (current == null || !current.status().terminal()) {
            return;
        }
        releaseQuota(current);
    }

    /**
     * 凭据已经失效时按未执行路径安全收口：把等待绑定的排队运行结束为失败或已取消并清掉等待绑定，
     * 不退还任何额度，因为凭据已经被过期回收或释放。运行仍为等待绑定且无法收口时记证据矛盾诊断。
     *
     * @param run 等待绑定的运行
     * @return 本次调用把运行安全收口时为 true
     */
    private boolean safelyExitUnboundRun(RunRecord run) {
        Instant now = clock.now();
        boolean closed = store.closeUnboundQuotaRun(run.runId(), now);
        if (!closed) {
            RunRecord current = store.run(run.runId()).orElse(null);
            if (current != null && current.quotaBinding() == QuotaBindingState.PENDING
                    && !current.status().terminal()) {
                LOGGER.warn(QUOTA_RECOVERY_CONTRADICTION);
            }
            return false;
        }
        RunRecord current;
        try {
            current = store.run(run.runId()).orElse(null);
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_RECOVERY_FAILED + exception.getClass().getSimpleName());
            current = null;
        }
        RunRecord outcome = current == null ? run : current;
        RunStatus status = current == null ? RunStatus.FAILED : current.status();
        FinishCause cause = current == null || current.finishCause() == null
                ? FinishCause.QUOTA_BINDING_FAILED : current.finishCause();
        telemetry.runFinished(run.runId(), status, cause, outcome.usage(), 0L);
        RunSignals signals = pending.remove(run.runId());
        if (signals != null && !signals.terminal()) {
            signals.complete(new RunOutcome(run.runId(), run.sessionId(), status, cause, "", outcome.usage()));
        }
        relay(run.sessionId());
        return true;
    }

    /**
     * 收口一个已经结束但绑定仍未确认的运行：运行从未执行，凭据仍然有效时先绑定到运行标识再按释放语义退还一次，
     * 然后清掉等待绑定。任何存储异常都向上抛出，由调用方保留待核对并在下一轮重试；重复调用幂等，不会重复退还。
     *
     * @param run           已经结束的等待绑定运行
     * @param reservationId 临时预占凭据
     * @return 本次调用清掉等待绑定或确认它已经不在了时为 true
     */
    private boolean closeTerminalUnboundRun(RunRecord run, String reservationId) {
        boolean bound = quotaStore.bindIfPresent(reservationId, run.runId().value());
        if (bound) {
            quotaStore.release(run.runId().value(), quotaKey(run.scopeRef(), run.callerRef()),
                    quotaPolicy.periodStart(run.createdAt()));
        }
        if (store.clearQuotaBinding(run.runId())) {
            return true;
        }
        RunRecord current = store.run(run.runId()).orElse(null);
        if (current != null && current.quotaBinding() == QuotaBindingState.PENDING) {
            LOGGER.warn(QUOTA_RECOVERY_CONTRADICTION);
            return false;
        }
        return true;
    }

    /**
     * 对账一批已经绑定、还没有结算或释放的配额凭据：按凭据查运行事实，运行尚未进入终态时不触碰；
     * 已终态且绑定未确认的运行按从未执行的释放语义退还，已绑定的运行按实际用量结算一次。
     * 用量缺失、运行读不到、证据矛盾或存储异常时保留待核对并记低基数诊断，下一轮重试；单项异常不阻塞其他项。
     * 结算按凭据自己保存的原作用域与原周期调整，不重跑模型与工具。
     *
     * @return 本次完成补结或退还的凭据数
     */
    int reconcileTerminalQuotaSettlements() {
        if (!quotaPolicy.enabled() || quotaStore == null) {
            return 0;
        }
        List<String> leases;
        try {
            leases = quotaStore.unsettledBoundLeases(QUOTA_SETTLE_BATCH);
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_SETTLE_SCAN_FAILED + exception.getClass().getSimpleName());
            return 0;
        }
        if (leases == null || leases.isEmpty()) {
            return 0;
        }
        int reconciled = 0;
        for (String leaseId : leases) {
            if (leaseId == null) {
                continue;
            }
            try {
                if (reconcileTerminalQuotaLease(leaseId)) {
                    reconciled++;
                }
            } catch (RuntimeException exception) {
                LOGGER.warn(QUOTA_SETTLE_RECONCILE_FAILED + exception.getClass().getSimpleName());
            }
        }
        return reconciled;
    }

    /**
     * 核对并处理一条已经绑定、还没有结算或释放的配额凭据：运行尚未进入终态时保留不动；
     * 终态且绑定未确认的运行按未执行路径释放一次；终态已绑定的运行按运行事实里的实际用量结算一次。
     * 运行不存在或用量缺失时保留凭据待核对，不擅自记零；存储异常向上抛出，由调用方保留待核对并在下一轮重试。
     *
     * @param leaseId 已经绑定到运行标识的预占凭据
     * @return 本次完成补结或退还时为 true
     */
    private boolean reconcileTerminalQuotaLease(String leaseId) {
        RunRecord record;
        try {
            record = store.run(new RunId(leaseId)).orElse(null);
        } catch (RuntimeException exception) {
            LOGGER.warn(QUOTA_SETTLE_LOOKUP_FAILED + exception.getClass().getSimpleName());
            return false;
        }
        if (record == null) {
            LOGGER.warn(QUOTA_SETTLE_CONTRADICTION);
            return false;
        }
        if (!record.status().terminal() || ReplayEngine.isReplayMarked(record.scopeRef())) {
            return false;
        }
        if (record.quotaBinding() == QuotaBindingState.PENDING) {
            quotaStore.release(leaseId, quotaKey(record.scopeRef(), record.callerRef()),
                    quotaPolicy.periodStart(record.createdAt()));
            return true;
        }
        long actualTokens = (long) record.usage().inputTokens() + record.usage().outputTokens();
        if (usageMissing(record, actualTokens)) {
            LOGGER.warn(QUOTA_SETTLE_USAGE_MISSING);
            return false;
        }
        quotaStore.settle(leaseId, quotaKey(record.scopeRef(), record.callerRef()),
                quotaPolicy.periodStart(record.createdAt()), actualTokens);
        return true;
    }

    /**
     * 按保留期清理回放材料：最多每小时一次，失败只记日志，不影响排队推进与接管。
     */
    private void sweepReplayMaterials() {
        try {
            replayRetention.sweep();
        } catch (RuntimeException exception) {
            LOGGER.warn(SWEEP_REPLAY_FAILED, exception.getMessage());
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
            settleQuota(runId);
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
            settleQuota(runId);
            return RunStatus.CANCELLED;
        }
        if (current.status() == RunStatus.WAITING) {
            HolderToken token = HolderToken.issue();
            if (store.acquire(current.sessionId(), runId, token, lease)) {
                RunSignals signals = signalsFor(runId);
                new RunAttempt(this, current, signals).cancelWaiting(token);
                settleQuota(runId);
                if (signals.terminal()) {
                    pending.remove(runId, signals);
                }
                return store.run(runId).map(RunRecord::status).orElse(RunStatus.CANCELLED);
            }
            if (store.cancelWaiting(runId, now)) {
                telemetry.runFinished(runId, RunStatus.CANCELLED, FinishCause.CANCELLED, current.usage(), 0L);
                RunOutcome outcome = new RunOutcome(runId, current.sessionId(), RunStatus.CANCELLED,
                        FinishCause.CANCELLED, "", current.usage());
                RunSignals signals = pending.remove(runId);
                if (signals != null) {
                    signals.cancellation().cancel(reason, now);
                    if (!signals.terminal()) {
                        signals.publish(new AgentEvent.RunCancelled(current.sessionId(), runId, outcome));
                        signals.complete(outcome);
                    }
                }
                relay(current.sessionId());
                settleQuota(runId);
                return RunStatus.CANCELLED;
            }
        }
        RunSignals signals = pending.get(runId);
        if (signals != null) {
            signals.cancellation().cancel(reason, now);
        }
        settleQuota(runId);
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
        if (ownedToolBatchPool != null) {
            ownedToolBatchPool.shutdownNow();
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
            if (ReplayEngine.isReplayMarked(record.scopeRef())) {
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
            settleQuota(runId);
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
            if (ReplayEngine.isReplayMarked(record.scopeRef())) {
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
            settleQuota(runId);
            if (attempt == null || !attempt.permitDeferred()) {
                runs.release(runId);
            }
        }
    }

    /**
     * 尝试唤醒一个到期的挂起运行：用与正常获取相同的一条条件更新抢占执行权，抢到之后交给运行尝试
     * 从检查点与条目重建。影响行数为 0 说明别的实例已经唤醒它，直接放弃；
     * 无论结果如何都归还本次任务占用的并发许可。
     *
     * @param runId 挂起中的运行
     */
    private void wake(RunId runId) {
        RunAttempt attempt = null;
        try {
            if (shuttingDown.get()) {
                return;
            }
            RunRecord record = store.run(runId).orElse(null);
            if (record == null || record.status() != RunStatus.WAITING) {
                return;
            }
            if (ReplayEngine.isReplayMarked(record.scopeRef())) {
                return;
            }
            HolderToken token = HolderToken.issue();
            if (!store.acquire(record.sessionId(), runId, token, lease)) {
                return;
            }
            RunSignals signals = signalsFor(runId);
            attempt = new RunAttempt(this, record, signals);
            attempt.wake(token);
            if (signals.terminal()) {
                pending.remove(runId, signals);
            }
        } catch (RuntimeException exception) {
            LOGGER.error(WAKE_FAILED, exception);
        } finally {
            settleQuota(runId);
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
     * 调度一个刚受理的后继运行：建好句柄持有的信号后交给执行器。取不到并发许可时留在排队中，
     * 由巡检或上一个运行的接力推进。
     *
     * @param runId 后继运行标识
     */
    void startSuccessor(RunId runId) {
        if (shuttingDown.get()) {
            return;
        }
        pending.computeIfAbsent(runId, ignored -> new RunSignals());
        schedule(runId);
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
     * 按配置快照哈希取运行钉住的快照。存储里没有时，若本实例登记过这个哈希就按定义重算一份，
     * 供接管与唤醒重建使用。
     *
     * @param hash 运行记录上的配置快照哈希
     * @return 配置快照，取不回时为 null
     */
    ConfigSnapshot configSnapshot(ConfigSnapshotHash hash) {
        ConfigSnapshot stored = store.configSnapshot(hash).orElse(null);
        if (stored != null) {
            return stored;
        }
        AgentDefinition known = snapshots.get(hash);
        if (known == null) {
            return null;
        }
        return snapshotFor(known);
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
     * 一个渠道在当前实例上的有效配置描述符；渠道没有登记时为空。
     *
     * @param channel 渠道名
     * @return 渠道配置，没有登记时为空
     */
    ModelChannelConfig currentChannelConfig(String channel) {
        return channelConfigs.get(channel);
    }

    /**
     * 按钉住的渠道配置还原模型端口的工厂，没有登记时为空。
     *
     * @return 渠道工厂
     */
    ModelChannelFactory channelFactory() {
        return modelChannelFactory;
    }

    /**
     * 为一个运行构造按快照还原模型与输入预算的解析器。
     *
     * @param hash 运行钉住的配置快照哈希
     * @return 钉住的渠道解析器
     * @throws IllegalStateException 配置快照取不回
     */
    PinnedChannels pinnedChannels(ConfigSnapshotHash hash) {
        ConfigSnapshot snapshot = configSnapshot(hash);
        if (snapshot == null) {
            throw new IllegalStateException(SNAPSHOT_ABSENT + hash.value());
        }
        return new PinnedChannels(this, snapshot);
    }

    /**
     * 按定义引用的渠道生成一份当前格式的配置快照：每个引用渠道取当前有效配置，没有登记时标为未知。
     *
     * @param definition 智能体定义
     * @return 配置快照
     */
    private ConfigSnapshot snapshotFor(AgentDefinition definition) {
        Map<String, ModelChannelConfig> configs = new LinkedHashMap<>();
        for (String channel : ConfigSnapshots.referencedChannels(definition)) {
            ModelChannelConfig config = channelConfigs.get(channel);
            configs.put(channel, config == null ? ModelChannelConfig.unknown(channel) : config);
        }
        return ConfigSnapshots.snapshot(definition, tools.specs(definition.tools()), skillHashes, configs);
    }

    /**
     * 按编排模式取策略。
     *
     * @param mode 编排模式
     * @return 编排策略
     * @throws IllegalArgumentException 该编排模式的执行策略还没实现
     */
    RunStrategy strategy(OrchestrationMode mode) {
        RunStrategy strategy = STRATEGIES.get(mode);
        if (strategy == null) {
            throw new IllegalArgumentException(MODE_NOT_IMPLEMENTED + mode);
        }
        return strategy;
    }

    /**
     * 受理前确认编排模式已经有执行策略，并校验链式定义可以编译成执行计划。
     *
     * @param definition 智能体定义
     * @throws IllegalArgumentException 编排模式尚未实现，或链式定义引用了不存在的模型渠道、工具，或门槛缺少编解码器
     */
    private void requireImplementedMode(AgentDefinition definition) {
        if (!IMPLEMENTED_MODES.contains(definition.mode())) {
            throw new IllegalArgumentException(MODE_NOT_IMPLEMENTED + definition.mode());
        }
        if (definition.mode() == OrchestrationMode.CHAINED) {
            if (definition.chained() == null) {
                throw new IllegalArgumentException(CHAINED_DEFINITION_REQUIRED + definition.key());
            }
            if (jsonCodec == null && definition.chained().stages().stream()
                    .anyMatch(stage -> stage.gate() != null)) {
                throw new IllegalArgumentException(GATE_CODEC_REQUIRED + definition.key());
            }
            chainedPlan(definition);
            return;
        }
        if (definition.mode() == OrchestrationMode.DAG) {
            if (definition.dag() == null) {
                throw new IllegalArgumentException(DAG_DEFINITION_REQUIRED + definition.key());
            }
            if (jsonCodec == null && definition.dag().nodes().stream()
                    .anyMatch(node -> node.type() == DagDefinition.NodeType.TOOL)) {
                throw new IllegalArgumentException(DAG_CODEC_REQUIRED + definition.key());
            }
            dagPlan(definition);
        }
    }

    /**
     * 把智能体定义里的 DAG 定义编译成内部执行计划，并校验节点引用的模型渠道、工具与谓词存在。
     *
     * @param definition 智能体定义
     * @return DAG 计划
     * @throws IllegalArgumentException 缺少 DAG 定义，或节点引用不合法
     */
    DagPlan dagPlan(AgentDefinition definition) {
        if (definition.dag() == null) {
            throw new IllegalArgumentException(DAG_DEFINITION_REQUIRED + definition.key());
        }
        DefinitionReferences references = new DefinitionReferences(channels.keySet(), definition.tools(),
                predicates.keySet(), tools.writeRiskNames());
        return DagPlan.compile(definition.dag(), references);
    }

    /**
     * 校验并钉住宿主显式提供的请求级执行计划：模式必须与智能体一致，引用必须存在；
     * 通过后把派生定义登记成配置快照，运行钉住它的哈希，之后配置变化不影响这次运行。
     *
     * @param definition 智能体定义
     * @param plan       请求级执行计划，没有时为空
     * @return 钉住的配置快照哈希，没有请求级计划时为空
     * @throws IllegalArgumentException 计划模式不一致，或计划引用不合法
     */
    private ConfigSnapshotHash pinRequestPlan(AgentDefinition definition, PlanSpec plan) {
        if (plan == null) {
            requireImplementedMode(definition);
            return null;
        }
        if (plan.mode() != definition.mode()) {
            throw new IllegalArgumentException(PLAN_MODE_MISMATCH + "智能体是 " + definition.mode()
                    + "，计划是 " + plan.mode());
        }
        AgentDefinition planned = plan.mode() == OrchestrationMode.CHAINED
                ? new AgentDefinition(definition.key(), definition.systemPrompt(), definition.modelChannel(),
                        definition.tools(), definition.mode(), definition.budget(), definition.defaultBusyPolicy(),
                        definition.noProgressTurns(), (ChainedDefinition) plan, null, definition.parallelism())
                : new AgentDefinition(definition.key(), definition.systemPrompt(), definition.modelChannel(),
                        definition.tools(), definition.mode(), definition.budget(), definition.defaultBusyPolicy(),
                        definition.noProgressTurns(), null, (DagDefinition) plan, definition.parallelism());
        requireImplementedMode(planned);
        ConfigSnapshot snapshot = snapshotFor(planned);
        storeSnapshot(snapshot);
        snapshots.put(snapshot.hash(), planned);
        return snapshot.hash();
    }

    /**
     * 宿主登记的命名规则谓词。
     *
     * @param name 谓词名
     * @return 谓词，没有登记时为空
     */
    Predicate<DagPredicateInput> predicate(String name) {
        return predicates.get(name);
    }

    /**
     * 把智能体定义里的链式定义编译成内部执行计划，并校验阶段引用的模型渠道与工具存在。
     *
     * @param definition 智能体定义
     * @return 链式计划
     * @throws IllegalArgumentException 缺少链式定义，或阶段引用不合法
     */
    ChainedPlan chainedPlan(AgentDefinition definition) {
        if (definition.chained() == null) {
            throw new IllegalArgumentException(CHAINED_DEFINITION_REQUIRED + definition.key());
        }
        DefinitionReferences references = new DefinitionReferences(channels.keySet(), definition.tools(), Set.of());
        return ChainedPlan.compile(definition.chained(), references);
    }

    /**
     * JSON 编解码端口。
     *
     * @return 编解码端口，没有登记时为 null
     */
    JsonCodec jsonCodec() {
        return jsonCodec;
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
     * 追踪上下文来源。
     *
     * @return 追踪上下文来源
     */
    TraceContextSource traceSource() {
        return traceSource;
    }

    /**
     * 大对象存储，没有启用时为空。
     *
     * @return 大对象存储
     */
    BlobStore blobStore() {
        return blobStore;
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
     * 同一批只读工具的并行上限。
     *
     * @return 并行上限
     */
    int toolParallelism() {
        return toolParallelism;
    }

    /**
     * DAG 只读节点的并行上限。
     *
     * @return 并行上限
     */
    int dagParallelism() {
        return dagParallelism;
    }

    /**
     * 是否启用 DAG 节点预算。
     *
     * @return 启用时为 true；默认关闭
     */
    boolean dagNodeBudgetEnabled() {
        return dagNodeBudgetEnabled;
    }

    /**
     * 工具批次等待线程的执行器。
     *
     * @return 执行器
     */
    Executor toolBatchExecutor() {
        return toolBatchExecutor;
    }

    /**
     * 创建工具批次线程的工厂：守护线程，名字带前缀，出错时好回溯。
     *
     * @return 线程工厂
     */
    private static ThreadFactory toolBatchThreads() {
        ThreadFactory base = java.util.concurrent.Executors.defaultThreadFactory();
        java.util.concurrent.atomic.AtomicInteger counter = new java.util.concurrent.atomic.AtomicInteger();
        return runnable -> {
            Thread thread = base.newThread(runnable);
            thread.setName(TOOL_BATCH_THREAD_PREFIX + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    /**
     * 审批域服务。
     *
     * @return 审批域服务
     */
    ApprovalService approvals() {
        return approvals;
    }

    /**
     * 对账域服务。
     *
     * @return 对账域服务
     */
    ReconciliationService reconciliations() {
        return reconciliations;
    }

    /**
     * 回放报告存储，没有启用时为空。
     *
     * @return 回放报告存储
     */
    ReplayReportStore replayReportStore() {
        return replayReportStore;
    }

    /**
     * 审批等待的默认超时。
     *
     * @return 审批超时
     */
    Duration approvalTimeout() {
        return approvalTimeout;
    }

    /**
     * 一个智能体可见的工具描述。技能加载工具是内核内置的，不写进智能体的工具白名单，但对所有智能体可见。
     *
     * @param definition 智能体定义
     * @return 工具描述，按工具名排序
     */
    List<ToolSpec> toolSpecs(AgentDefinition definition) {
        return tools.specs(effectiveToolNames(definition));
    }

    /**
     * 智能体的实际工具白名单：配置里的工具加上内置技能加载工具（配置了技能时）。
     *
     * @param definition 智能体定义
     * @return 工具名集合
     */
    Set<String> effectiveToolNames(AgentDefinition definition) {
        return withBuiltInTools(definition.tools());
    }

    /**
     * 在给定工具集合中加入内置技能加载工具（配置了技能时）。
     *
     * @param allowed 原工具集合
     * @return 加入内置工具后的集合
     */
    Set<String> withBuiltInTools(Set<String> allowed) {
        if (skillCatalog.isEmpty()) {
            return allowed;
        }
        Set<String> names = new java.util.LinkedHashSet<>(allowed);
        names.add(SkillTools.LOAD);
        return Set.copyOf(names);
    }

    /**
     * 为一次运行创建模型输入装配器：带上按策略向模型暴露的技能目录。
     *
     * @param definition 智能体定义
     * @return 装配器
     */
    ModelInputAssembler newAssembler(AgentDefinition definition) {
        int contextWindow = contextWindow(definition.modelChannel());
        return new ModelInputAssembler(ModelInputAssembler.charBudget(contextWindow),
                skillCatalog.advertised(skillPolicy));
    }

    /**
     * 按配置算一份当前快照，供接管与回放比较工具结构与技能哈希。
     *
     * @param definition 智能体定义
     * @return 配置快照
     */
    ConfigSnapshot snapshot(AgentDefinition definition) {
        return snapshotFor(definition);
    }

    /**
     * 策略引用到的技能哈希。
     *
     * @return 技能名到哈希
     */
    Map<String, String> skillHashes() {
        return skillHashes;
    }

    /**
     * 技能哈希的单一摘要，没有技能时为空。
     *
     * @return 摘要
     */
    String skillHash() {
        return skillHash;
    }

    /**
     * 启动时扫描到的技能目录。
     *
     * @return 技能目录
     */
    SkillCatalog skillCatalog() {
        return skillCatalog;
    }

    /**
     * 技能策略。
     *
     * @return 技能策略
     */
    SkillPolicy skillPolicy() {
        return skillPolicy;
    }

    /**
     * 必载技能，按名称排序。
     *
     * @return 必载技能
     */
    List<SkillCatalog.Skill> requiredSkills() {
        return skillCatalog.required(skillPolicy);
    }

    /**
     * 内核的构建器：登记部件与智能体定义，构建时校验它们凑得齐。
     */
    public static final class Builder {

        /** 模型渠道到模型端口的映射，按登记顺序。 */
        private final Map<String, ModelPort> channels = new LinkedHashMap<>(INITIAL_CAPACITY);

        /** 模型渠道到有效配置描述符的映射，按登记顺序。 */
        private final Map<String, ModelChannelConfig> channelConfigs = new LinkedHashMap<>(INITIAL_CAPACITY);

        /** 按钉住的渠道配置还原模型端口的工厂，可以为空。 */
        private ModelChannelFactory modelChannelFactory;

        /** 模型渠道到上下文窗口的映射，按登记顺序。 */
        private final Map<String, Integer> contextWindows = new LinkedHashMap<>(INITIAL_CAPACITY);

        /** 智能体键到定义的映射，按登记顺序。 */
        private final Map<String, AgentDefinition> agents = new LinkedHashMap<>(INITIAL_CAPACITY);

        /** 宿主登记的命名规则谓词，按登记顺序。 */
        private final Map<String, Predicate<DagPredicateInput>> predicates = new LinkedHashMap<>(INITIAL_CAPACITY);

        /** 技能来源，按登记顺序。 */
        private final List<SkillSource> skillSources = new ArrayList<>();

        /** 技能策略，为空时把扫描到的技能全部作为白名单。 */
        private SkillPolicy skillPolicy;

        /** 请求路由器，为空时不接受场景信号路由。 */
        private RequestRouter requestRouter;

        /** 配置版本名到版本的映射，按登记顺序。 */
        private final Map<String, ConfigVersion> configVersions = new LinkedHashMap<>(INITIAL_CAPACITY);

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

        /** 同一批只读工具的并行上限，默认 4。 */
        private int toolParallelism = DEFAULT_TOOL_PARALLELISM;

        /** DAG 只读节点的并行上限，默认 4。 */
        private int dagParallelism = DEFAULT_DAG_PARALLELISM;

        /** 是否启用 DAG 节点预算，默认关闭。 */
        private boolean dagNodeBudgetEnabled;

        /** 工具批次等待线程的执行器，为空时由内核按并行上限创建。 */
        private Executor toolBatchExecutor;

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

        /** 配额策略，默认禁用。 */
        private QuotaPolicy quotaPolicy = QuotaPolicy.disabled();

        /** 配额存储，默认没有。 */
        private QuotaStore quotaStore;

        /** 大对象存储，默认没有。 */
        private BlobStore blobStore;

        /** 大对象转存阈值，零表示沿用工具结果内联上限。 */
        private int blobThresholdBytes;

        /** 跨实例唤醒广播，默认没有。 */
        private EventBroadcast eventBroadcast;

        /** 追踪上下文来源，默认没有桥接。 */
        private TraceContextSource traceSource = TraceContextSource.NONE;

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

        /** 审批策略，为空时用默认策略。 */
        private ApprovalPolicy approvalPolicy;

        /** 审批通知，默认写日志。 */
        private ApprovalNotifier approvalNotifier = new LoggingApprovalNotifier();

        /** 审批等待的默认超时。 */
        private Duration approvalTimeout = DEFAULT_APPROVAL_TIMEOUT;

        /** 回放材料保留期。 */
        private Duration replayRetention = ReplayRetention.DEFAULT_RETENTION;

        /** 回放报告存储，默认没有；没有时报告只在本实例内存里有效。 */
        private ReplayReportStore replayReportStore;

        /** 默认审批策略的超时收口方式。 */
        private ApprovalPolicy.TimeoutAction approvalTimeoutAction = ApprovalPolicy.TimeoutAction.REJECT_AND_CONTINUE;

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
         * 指定同一批只读工具的并行上限，不指定就用 4。不是正数时在构建时拒绝。
         *
         * @param parallelism 并行上限
         * @return 自身，便于链式调用
         */
        public Builder toolParallelism(int parallelism) {
            if (parallelism < 1) {
                throw new IllegalArgumentException("只读工具并行上限必须是正数，实际是 " + parallelism);
            }
            this.toolParallelism = parallelism;
            return this;
        }

        /**
         * 指定 DAG 只读节点的并行上限，不指定就用 4。不是正数时拒绝。
         *
         * @param parallelism 并行上限
         * @return 自身，便于链式调用
         */
        public Builder dagParallelism(int parallelism) {
            if (parallelism < 1) {
                throw new IllegalArgumentException("DAG 节点并行上限必须是正数，实际是 " + parallelism);
            }
            this.dagParallelism = parallelism;
            return this;
        }

        /**
         * 是否启用 DAG 节点预算，不指定就是关闭。关闭时节点预算字段不生效，行为与按 Run 计一致；
         * 开启后节点预算只能收紧 Run 剩余预算，并发只读节点在共享账本上预占与结算。
         *
         * @param enabled 是否启用
         * @return 自身，便于链式调用
         */
        public Builder dagNodeBudgetEnabled(boolean enabled) {
            this.dagNodeBudgetEnabled = enabled;
            return this;
        }

        /**
         * 指定工具批次等待线程的执行器，不指定就由内核创建有界线程池。测试可注入直接执行器。
         *
         * @param executor 执行器
         * @return 自身，便于链式调用
         */
        public Builder toolBatchExecutor(Executor executor) {
            this.toolBatchExecutor = Objects.requireNonNull(executor, "工具批次执行器不能为空");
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
         * 登记一个模型渠道的有效配置描述符，进入新配置快照的规范化哈希；不含凭据与端点。
         *
         * @param config 渠道有效配置
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 渠道重复登记或渠道名与已登记的不一致
         */
        public Builder channelConfig(ModelChannelConfig config) {
            Objects.requireNonNull(config, "渠道配置不能为空");
            if (channelConfigs.putIfAbsent(config.channel(), config) != null) {
                throw new IllegalArgumentException("模型渠道配置重复登记：" + config.channel());
            }
            return this;
        }

        /**
         * 登记一个模型渠道的有效配置描述符：输入字符预算按上下文窗口换算，投影策略版本取当前实现版本。
         *
         * @param channel             渠道名
         * @param model               实际模型名
         * @param reasoningEffort     思考强度，未配置时为空
         * @param temperature         采样温度，未配置时为空
         * @param maxOutputTokens     最大输出 token 数，未配置时为空
         * @param contextWindowTokens 上下文窗口 token 数
         * @return 自身，便于链式调用
         */
        public Builder channelConfig(String channel, String model, String reasoningEffort, Double temperature,
                Integer maxOutputTokens, int contextWindowTokens) {
            return channelConfig(new ModelChannelConfig(channel, model, reasoningEffort, temperature, maxOutputTokens,
                    contextWindowTokens, ModelInputAssembler.charBudget(contextWindowTokens),
                    ModelInputAssembler.PROJECTION_STRATEGY_VERSION));
        }

        /**
         * 登记按钉住的渠道配置还原模型端口的工厂；跨实例接管时内核按快照里的配置向它要模型端口。
         *
         * @param factory 渠道工厂
         * @return 自身，便于链式调用
         */
        public Builder modelChannelFactory(ModelChannelFactory factory) {
            this.modelChannelFactory = Objects.requireNonNull(factory, "模型渠道工厂不能为空");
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
         * 登记一个命名规则谓词，供 DAG 规则节点按名称引用。
         *
         * @param name      谓词名
         * @param predicate 纯函数式判断
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 谓词名重复
         */
        public Builder dagPredicate(String name, Predicate<DagPredicateInput> predicate) {
            Objects.requireNonNull(name, "谓词名不能为空");
            Objects.requireNonNull(predicate, "规则谓词不能为空");
            if (name.isBlank()) {
                throw new IllegalArgumentException("谓词名不能为空");
            }
            if (predicates.putIfAbsent(name, predicate) != null) {
                throw new IllegalArgumentException(PREDICATE_DUPLICATED + name);
            }
            return this;
        }

        /**
         * 登记技能来源，构建时扫描；不支持运行时安装。
         *
         * @param sources 技能来源
         * @return 自身，便于链式调用
         */
        public Builder skillSources(SkillSource... sources) {
            for (SkillSource source : sources) {
                skillSources.add(Objects.requireNonNull(source, "技能来源不能为空"));
            }
            return this;
        }

        /**
         * 指定技能策略。不指定时把扫描到的技能全部作为白名单。
         *
         * @param policy 技能策略
         * @return 自身，便于链式调用
         */
        public Builder skillPolicy(SkillPolicy policy) {
            this.skillPolicy = Objects.requireNonNull(policy, "技能策略不能为空");
            return this;
        }

        /**
         * 登记请求路由器，宿主用它按场景信号选择智能体与配置版本。
         *
         * @param router 请求路由器
         * @return 自身，便于链式调用
         */
        public Builder requestRouter(RequestRouter router) {
            this.requestRouter = Objects.requireNonNull(router, "请求路由器不能为空");
            return this;
        }

        /**
         * 登记一个配置版本，供路由决策按名引用。
         *
         * @param version 配置版本
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 版本名重复
         */
        public Builder configVersion(ConfigVersion version) {
            Objects.requireNonNull(version, "配置版本不能为空");
            if (configVersions.putIfAbsent(version.version(), version) != null) {
                throw new IllegalArgumentException(CONFIG_VERSION_DUPLICATED + version.version());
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
         * 指定配额策略与存储。策略启用却没有存储时按失败关闭处理。
         *
         * @param policy 配额策略
         * @param store  配额存储
         * @return 自身，便于链式调用
         */
        public Builder quota(QuotaPolicy policy, QuotaStore store) {
            this.quotaPolicy = policy == null ? QuotaPolicy.disabled() : policy;
            this.quotaStore = store;
            return this;
        }

        /**
         * 指定大对象存储与转存阈值。阈值不是正数时沿用工具结果内联上限。
         *
         * @param store        大对象存储
         * @param thresholdBytes 转存阈值
         * @return 自身，便于链式调用
         */
        public Builder blobStore(BlobStore store, int thresholdBytes) {
            if (thresholdBytes < 0) {
                throw new IllegalArgumentException("大对象转存阈值不能为负数");
            }
            this.blobStore = store;
            this.blobThresholdBytes = thresholdBytes;
            return this;
        }

        /**
         * 指定跨实例唤醒广播。
         *
         * @param broadcast 广播端口
         * @return 自身，便于链式调用
         */
        public Builder eventBroadcast(EventBroadcast broadcast) {
            this.eventBroadcast = broadcast;
            return this;
        }

        /**
         * 指定追踪上下文来源，不指定时没有桥接。
         *
         * @param source 追踪上下文来源
         * @return 自身，便于链式调用
         */
        public Builder traceSource(TraceContextSource source) {
            this.traceSource = source == null ? TraceContextSource.NONE : source;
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
         * 指定审批策略，不指定就用写与敏感需确认、原调用者可批、超时拒绝并继续的默认策略。
         *
         * @param policy 审批策略
         * @return 自身，便于链式调用
         */
        public Builder approvalPolicy(ApprovalPolicy policy) {
            this.approvalPolicy = Objects.requireNonNull(policy, "审批策略不能为空");
            return this;
        }

        /**
         * 指定审批通知，不指定就把待确认与决定写进日志。
         *
         * @param notifier 审批通知
         * @return 自身，便于链式调用
         */
        public Builder approvalNotifier(ApprovalNotifier notifier) {
            this.approvalNotifier = Objects.requireNonNull(notifier, "审批通知不能为空");
            return this;
        }

        /**
         * 指定审批等待的默认超时，不指定就用五分钟。
         *
         * @param timeout 审批超时
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 超时不是正数
         */
        public Builder approvalTimeout(Duration timeout) {
            Objects.requireNonNull(timeout, "审批超时不能为空");
            if (timeout.isZero() || timeout.isNegative()) {
                throw new IllegalArgumentException("审批超时必须为正数");
            }
            this.approvalTimeout = timeout;
            return this;
        }

        /**
         * 指定回放材料保留期，不指定就用 30 天。
         *
         * @param retention 保留期
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 保留期不是正数
         */
        public Builder replayRetention(Duration retention) {
            Objects.requireNonNull(retention, "回放材料保留期不能为空");
            if (retention.isZero() || retention.isNegative()) {
                throw new IllegalArgumentException("回放材料保留期必须是正数");
            }
            this.replayRetention = retention;
            return this;
        }

        /**
         * 指定默认审批策略的超时收口方式，不指定就拒绝并继续。
         *
         * @param action 超时收口方式
         * @return 自身，便于链式调用
         */
        public Builder approvalTimeoutAction(ApprovalPolicy.TimeoutAction action) {
            this.approvalTimeoutAction = Objects.requireNonNull(action, "超时收口方式不能为空");
            return this;
        }

        /**
         * 指定回放报告存储，不指定时报告只在本实例内存里有效。
         *
         * @param store 回放报告存储，可以为空
         * @return 自身，便于链式调用
         */
        public Builder replayReportStore(ReplayReportStore store) {
            this.replayReportStore = store;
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
            for (ConfigVersion version : configVersions.values()) {
                if (!channels.containsKey(version.definition().modelChannel())) {
                    throw new IllegalStateException(CHANNEL_UNBOUND + version.version() + " 引用了 "
                            + version.definition().modelChannel());
                }
                if (!agents.containsKey(version.definition().key())) {
                    throw new IllegalStateException("配置版本引用了没有注册的智能体："
                            + version.definition().key());
                }
            }
            for (String channel : contextWindows.keySet()) {
                if (!channels.containsKey(channel)) {
                    throw new IllegalStateException(CHANNEL_WINDOW_UNKNOWN + channel);
                }
            }
            for (String channel : channelConfigs.keySet()) {
                if (!channels.containsKey(channel)) {
                    throw new IllegalStateException("渠道配置引用了没有注册的模型渠道：" + channel);
                }
            }
            Map<String, ModelChannelConfig> effectiveChannelConfigs = new LinkedHashMap<>();
            for (String channel : channels.keySet()) {
                ModelChannelConfig configured = channelConfigs.get(channel);
                if (configured != null) {
                    effectiveChannelConfigs.put(channel, configured);
                } else {
                    Integer window = contextWindows.get(channel);
                    effectiveChannelConfigs.put(channel, window == null
                            ? ModelChannelConfig.unknown(channel)
                            : new ModelChannelConfig(channel, null, null, null, null, window,
                                    ModelInputAssembler.charBudget(window),
                                    ModelInputAssembler.PROJECTION_STRATEGY_VERSION));
                }
            }
            SkillCatalog scanned = SkillCatalog.scan(skillSources);
            SkillPolicy effectivePolicy = skillPolicy == null
                    ? (scanned.isEmpty() ? SkillPolicy.none()
                    : SkillPolicy.allAllowed(scanned.all().stream().map(SkillCatalog.Skill::name).toList()))
                    : skillPolicy;
            for (String name : effectivePolicy.names()) {
                if (scanned.find(name).isEmpty()) {
                    throw new IllegalStateException(SKILL_ABSENT + name);
                }
            }
            Map<String, String> effectiveSkillHashes = scanned.hashes(effectivePolicy);
            RunExecutor runs = new RunExecutor(executorMode, maxConcurrentRuns, executor);
            long toolCapacity = (long) maxConcurrentRuns * toolParallelism;
            int toolPoolCapacity = (int) Math.min(Integer.MAX_VALUE, Math.max(1L, toolCapacity));
            int threshold = blobThresholdBytes > 0 ? blobThresholdBytes : toolResultMaxBytes;
            ToolCatalog tools = new ToolCatalog(jsonCodec, new ToolExecutor(toolPoolCapacity), toolTimeout,
                    toolResultMaxBytes, toolPermissionPolicy, blobStore, blobStore == null ? 0 : threshold);
            for (Object bean : toolBeans) {
                tools.register(bean);
            }
            if (!scanned.isEmpty()) {
                tools.register(new SkillLoadTool());
            }
            if (!tools.isEmpty() && jsonCodec == null) {
                throw new IllegalStateException(CODEC_REQUIRED);
            }
            for (AgentDefinition definition : agents.values()) {
                tools.specs(definition.tools());
            }
            for (ConfigVersion version : configVersions.values()) {
                tools.specs(version.definition().tools());
            }
            ModelCallLimits callLimits = new ModelCallLimits(modelFirstTokenTimeout, modelIdleTimeout,
                    modelTotalTimeout);
            ApprovalPolicy effectiveApprovalPolicy = approvalPolicy == null
                    ? new DefaultApprovalPolicy(executionStore, approvalTimeoutAction) : approvalPolicy;
            ApprovalService approvals = new ApprovalService(executionStore, effectiveApprovalPolicy,
                    approvalNotifier, clock);
            Kernel kernel = new Kernel(executionStore, clock, runs, leaseTtl, leaseRenewInterval,
                    progressPersistInterval, cancelGrace, callLimits, modelPriceTable, telemetry, admissionPolicy,
                    sessionQueueLimit, scanInterval, recoveryEnabled, restartLimit, tools, toolParallelism,
                    dagParallelism, dagNodeBudgetEnabled, toolBatchExecutor, jsonCodec, maxConcurrentRuns, approvals,
                    effectiveApprovalPolicy,
                    approvalTimeout, replayRetention, Map.copyOf(channels), Map.copyOf(effectiveChannelConfigs),
                    modelChannelFactory, Map.copyOf(contextWindows),
                    Map.copyOf(agents), Map.copyOf(predicates), requestRouter, Map.copyOf(configVersions), scanned,
                    effectivePolicy, effectiveSkillHashes, quotaPolicy, quotaStore, blobStore, eventBroadcast,
                    replayReportStore, traceSource);
            kernel.validateOrchestrationDefinitions();
            return kernel;
        }
    }

    /**
     * 启动时校验已经登记的链式与 DAG 定义：引用缺失、写节点声明不实或缺少编解码器在这里就失败，不等到受理。
     */
    private void validateOrchestrationDefinitions() {
        for (AgentDefinition definition : agents.values()) {
            if (definition.mode() != OrchestrationMode.CHAINED && definition.mode() != OrchestrationMode.DAG) {
                continue;
            }
            try {
                requireImplementedMode(definition);
            } catch (IllegalArgumentException exception) {
                throw new IllegalStateException("编排定义不合法：" + definition.key() + "，"
                        + exception.getMessage(), exception);
            }
        }
    }
}
