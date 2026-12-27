package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.DagPredicateInput;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.ToolExecutionMode;
import io.github.ggbnffj.holdfast.UnknownOutcome;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalRequest;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.internal.governance.ApprovalService;
import io.github.ggbnffj.holdfast.internal.governance.Holder;
import io.github.ggbnffj.holdfast.internal.governance.ToolCatalog;
import io.github.ggbnffj.holdfast.internal.governance.ToolExecution;
import io.github.ggbnffj.holdfast.internal.governance.ToolInvocation;
import io.github.ggbnffj.holdfast.internal.orchestration.BlockingModelCall;
import io.github.ggbnffj.holdfast.internal.orchestration.ChainedCursor;
import io.github.ggbnffj.holdfast.internal.orchestration.ChainedPlan;
import io.github.ggbnffj.holdfast.internal.orchestration.ContextCompactor;
import io.github.ggbnffj.holdfast.internal.orchestration.DagCursor;
import io.github.ggbnffj.holdfast.internal.orchestration.DagPlan;
import io.github.ggbnffj.holdfast.internal.orchestration.ExecutionPlan;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallLimits;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallReport;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelStreamObserver;
import io.github.ggbnffj.holdfast.internal.orchestration.StageGateDecision;
import io.github.ggbnffj.holdfast.internal.orchestration.TurnResult;
import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.skill.SkillTools;
import io.github.ggbnffj.holdfast.internal.state.Run;
import io.github.ggbnffj.holdfast.internal.state.SessionState;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.CancellationToken;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ReconciliationRecord;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.ResumeCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunInputRecord;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.RunWaitRecord;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.TraceContext;
import io.github.ggbnffj.holdfast.port.Usage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;

/**
 * 一次运行尝试：取得执行权，以持有者的身份把运行从头走到尾。
 *
 * 职责说明：
 * 获权是一次带条件的更新，拿到令牌后先复核运行仍在排队中。随后从一次过闸提交开始：
 * 写会话创建、运行开始与用户条目，并把运行流转到运行中。之后每个回合调用一次模型：
 * 模型给出结论就写助手条目；模型发起工具调用就把助手条目与全部工具调用条目一次提交，
 * 再逐个执行工具、各写一条工具结果条目，然后进入下一个回合。
 * 每个回合结束前取走收件箱里的插话，落成标记为插话的用户条目，并在下一回合之前注入模型输入；
 * 结论回合之后仍有插话时继续下一回合，没有插话才收尾。
 * 收尾时写结束条目、进入终态并让出执行权。每次提交成功之后才发布对应的事件、确认内存视图。
 * 让出执行权、归还并发许可之后由内核接力，去找这个会话下一个排队中的运行。
 *
 * 取消协议：
 * 安全点检查内存取消令牌，并顺带读一次运行行上的取消标志，跨实例广播丢失时最晚在下一个安全点发现。
 * 已取消就不再派发工具、不再输出。收尾先进入收尾中，给在途工具一段宽限时间退出；超过宽限的记为遗留，
 * 继续占用并发许可，工具真正退出后才归还。每个尚未返回的调用补一条「已取消」结果，迟到结果一律丢弃。
 *
 * 压缩：
 * 回合结束时估算下一次请求的规模，超过上下文窗口减预留空间时先生成摘要条目再继续；模型端口报上下文超长时
 * 同样先压缩，再把同一个回合重试一次。摘要调用走模型端口，用量记入运行；摘要生成失败时本次请求不发出，
 * 运行以调用失败结束。
 *
 * 约束说明：
 * 过闸被拒意味着本实例已经失去执行权，立刻停在安全点：不再提交，也不释放别人的执行权。
 * 异常终止时同样停手，运行保持已经落库的状态，等租约到期后由接管方处理。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class RunAttempt {

    /** 运行尝试的日志记录器，记录获权失败、模型调用失败与异常终止。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(RunAttempt.class);

    /** 不属于任何回合的条目所用的回合序号。 */
    private static final int OUTSIDE_TURNS = 0;

    /** 第一个回合的序号。 */
    private static final int FIRST_TURN = 1;

    /** 助手回合提交里除工具调用之外的写入数：助手条目、运行计数与清除进度。 */
    private static final int ASSISTANT_COMMIT_WRITES = 3;

    /** 每个工具调用在助手回合提交里的写入数：工具调用条目与台账行。 */
    private static final int TOOL_CALL_WRITES = 2;

    /** 毫秒换算。 */
    private static final long NANOS_PER_MILLI = 1_000_000L;

    /** 第一次提交最多有四个写入。 */
    private static final int OPENING_CAPACITY = 4;

    /** 补记被中止尝试的提交最多有三个写入：被中止条目、清除进度与尝试记录。 */
    private static final int ABORTED_COMMIT_WRITES = 3;

    /** 读取获权时的条目从第一条开始。 */
    private static final long FIRST_SEQ = 0L;

    /** 获取执行权时存储出错。 */
    private static final String ACQUIRE_FAILED = "获取执行权时存储出错，运行保持排队中";

    /** 过闸被拒时报告给句柄的原因。 */
    private static final String RIGHT_LOST = "过闸提交被拒，本实例已经失去执行权，运行停在安全点";

    /** 心跳续租发现执行权已经换人时记录的原因。 */
    private static final String LEASE_LOST = "心跳续租发现执行权已经换人，本实例立即自停";

    /** 获权之后运行已经不在排队中。 */
    private static final String RUN_CHANGED = "取得执行权之后运行已经不在排队中，已让出执行权";

    /** 运行异常终止时记录的说明。 */
    private static final String ATTEMPT_CRASHED = "运行异常终止，保持已经落库的状态，等租约到期后由接管方处理";

    /** 命中存储错误时记录的说明。 */
    private static final String STORAGE_FAILED_LOG = "命中存储错误，运行立即停手；收尾失败时留给接管路径：{}";

    /** 存储失败时补写工具结果的说明。 */
    private static final String STORAGE_TOOL_RESULT = "存储错误，工具结果未知";

    /** 等待即将关闭时的状态文本。 */
    private static final String SIGNALED_STATUS = "SIGNALED";

    /** 唤醒后关闭等待时写入的状态文本。 */
    private static final String WOKEN_STATUS = "WOKEN";

    /** 等待超时后关闭等待时写入的状态文本。 */
    private static final String TIMEOUT_STATUS = "TIMEOUT";

    /** 审批等待的开启状态。 */
    private static final String OPEN_STATUS = "OPEN";

    /** 审批等待的原因。 */
    private static final String APPROVAL_REASON = "APPROVAL";

    /** 审批拒绝后回传模型的说明。 */
    private static final String APPROVAL_REJECTED_RESULT = "审批已拒绝，本次调用没有执行：";

    /** 审批超时后回传模型的说明。 */
    private static final String APPROVAL_EXPIRED_RESULT = "审批超时，本次调用没有执行：";

    /** 等待超时时未结调用补写的结果正文。 */
    private static final String WAIT_TIMEOUT_RESULT = "运行等待超时，本次调用没有执行";

    /** 人工确认原写调用已经生效时注入后继运行的结论。 */
    private static final String RECONCILED_SUCCEEDED_RESULT = "人工对账结论：原写调用已经生效。";

    /** 人工确认原写调用没有生效时注入后继运行的结论。 */
    private static final String RECONCILED_FAILED_RESULT = "人工对账结论：原写调用没有生效。";

    /** 找不到对账裁决时记录的说明。 */
    private static final String RECONCILIATION_ABSENT = "后继运行找不到原运行的对账裁决";;

    /** 模型调用失败时记录的说明。 */
    private static final String MODEL_FAILED = "模型调用失败，运行以调用失败结束";

    /** 压缩失败时记录的说明。 */
    private static final String COMPACTION_FAILED = "压缩失败，本次请求不发出，运行以调用失败结束";

    /** 恢复失败时记录的说明。 */
    private static final String RECOVERY_FAILED_LOG = "恢复失败，运行以恢复失败结束：{}";

    /** 解析钉住的配置时出现没有归类的异常，运行同样以恢复失败结束。 */
    private static final String PINNED_UNRESOLVED = "钉住的配置无法解析，运行以恢复失败结束，不发起外部模型调用";

    /** 上下文窗口里为下一回合预留空间的比例分母。 */
    private static final int RESERVE_DIVISOR = 4;

    /** 压缩之后近期条目占可用窗口的比例分母。 */
    private static final int RETENTION_DIVISOR = 2;

    /** 比例算出来的 token 预算至少留一个。 */
    private static final int MIN_BUDGET_TOKENS = 1;

    /** 会话行找不到时报告的原因。 */
    private static final String SESSION_ABSENT = "会话不存在：";

    /** 被取消的调用补写的结果正文。 */
    private static final String CANCELLED_RESULT = "运行已取消，本次调用没有返回结果";

    /** 并行批次等待完成结果的轮询间隔，毫秒。 */
    private static final long TOOL_BATCH_POLL_MILLIS = 50L;

    /** 批次执行器抛出未预料异常时的说明前缀。 */
    private static final String TOOL_BATCH_FAILED = "工具批次执行出错：";

    /** 等待批次结果时线程被中断的说明。 */
    private static final String TOOL_BATCH_INTERRUPTED = "等待工具批次结果时线程被中断";

    /** 不可重放写调用结果未知时回传模型的错误结果正文。 */
    private static final String UNKNOWN_OUTCOME_RESULT =
            "写调用结果未知：接管时发现这次调用已经派发但结果没有落库，是否生效需人工核对";

    /** 阶段门槛输出的结构说明。 */
    private static final String GATE_SCHEMA = "只输出一个 JSON 对象，字段如下："
            + "{\"decision\":\"STAY|ADVANCE|SKIP|EXIT\",\"reason\":\"非空原因\",\"targetStage\":\"可选的目标阶段\"}。"
            + "不要输出 JSON 之外的任何文字。";

    /** 阶段门槛输出的目标阶段说明前缀。 */
    private static final String GATE_TARGETS = "允许的目标阶段：";

    /** 阶段门槛输出无效时的修复说明前缀。 */
    private static final String GATE_REPAIR = "上一次输出无效：";

    /** 阶段门槛输出无效时的修复说明后缀。 */
    private static final String GATE_REPAIR_SUFFIX = "。请严格按结构重答。";

    /** 阶段门槛最终失败时记录的说明。 */
    private static final String GATE_INVALID = "阶段门槛输出无效：";

    /** 没有门槛时阶段完成的默认原因。 */
    private static final String STAGE_COMPLETED = "阶段完成";

    /** 目标阶段已经结束时使用的原因。 */
    private static final String STAGE_EXITED = "阶段退出";

    /** 中间阶段被跳过时写入的原因。 */
    private static final String STAGE_SKIPPED = "被前面的阶段跳过";

    /** 表示运行目标输入的来源键。 */
    private static final String DAG_GOAL = "$goal";

    /** 上游节点失败时交给下游的输入前缀。 */
    private static final String DAG_ERROR_PREFIX = "ERROR: ";

    /** 节点输出引用的前缀。 */
    private static final String DAG_OUTPUT_REF = "node:";

    /** 写节点被审批拒绝时的输出。 */
    private static final String DAG_REJECTED_OUTPUT = "rejected";

    /** 写节点有开始条目却没有结束条目时的错误说明。 */
    private static final String DAG_UNKNOWN_WRITE = "写节点中断，结果未知，不再重复执行";

    /** 未完成节点在取消收尾时写入的错误说明。 */
    private static final String DAG_CANCELLED_NODE = "运行已取消，节点没有完成";

    /** 调度没有可执行节点时记录的说明。 */
    private static final String DAG_DEADLOCK = "DAG 调度没有可执行节点，运行以调用失败结束";

    /** 模型节点失败时的错误说明前缀。 */
    private static final String DAG_MODEL_FAILED = "模型节点调用失败：";

    /** 工具节点执行异常时的错误说明前缀。 */
    private static final String DAG_TOOL_FAILED = "工具节点执行失败：";

    /** 规则节点失败时的错误说明前缀。 */
    private static final String DAG_RULE_FAILED = "规则节点执行失败：";

    /** 规则谓词没有登记时的错误说明前缀。 */
    private static final String DAG_PREDICATE_UNKNOWN = "没有登记这个规则谓词：";

    /** 工具调用参数不是合法 JSON 对象时的错误说明前缀。 */
    private static final String DAG_ARGUMENTS_FAILED = "DAG 工具节点无法构造调用参数：";

    /** 模型节点输入里的目标说明。 */
    private static final String DAG_PROMPT_GOAL = "目标：";

    /** 模型节点输入里的输入说明前缀。 */
    private static final String DAG_PROMPT_INPUT = "输入 ";

    /** 模型节点输入里的输入说明分隔符。 */
    private static final String DAG_PROMPT_SEPARATOR = "：";

    /** 等待 DAG 并行节点完成的轮询间隔，毫秒。 */
    private static final long DAG_POLL_MILLIS = 50L;

    /** 发起这次尝试的内核。 */
    private final Kernel kernel;

    /** 运行标识。 */
    private final RunId runId;

    /** 执行权所属的会话。 */
    private final SessionId sessionId;

    /** 受理时记在运行上的调用者标识，随每次工具调用显式传给工具。 */
    private final String callerRef;

    /** 受理时记在运行上的作用域引用，审批行与查询沿用它。 */
    private final String scopeRef;

    /** 运行句柄持有的信号。 */
    private final RunSignals signals;

    /** 这个运行的内存取消令牌。 */
    private final RunCancellation cancellation;

    /** 运行尝试记录器。 */
    private final RunAttemptRecorder attempts;

    /** 本次尝试的追踪上下文，供遥测与排障关联。 */
    private final TraceContext trace;

    /** 本次尝试开始的单调时钟读数，用于终态事件的响应耗时。 */
    private final long attemptStartedNanos;

    /** 心跳是否已经报告失去执行权，由心跳线程写、运行线程读。 */
    private volatile boolean executionRightLost;

    /** 最后一条已提交的助手回复文本，取消收尾时放进最终结果。 */
    private String lastAssistantText = "";

    /** 停止输出时刻是否已经记入遥测。 */
    private boolean outputStopped;

    /** 并发许可是否已经交给遗留工具，退出后再归还。 */
    private boolean permitDeferred;

    /** 存储错误后是否保留执行权租约，交给租约过期后的接管路径。 */
    private boolean leaseKept;

    /** 按运行钉住的配置快照还原模型与输入预算的解析器。 */
    private PinnedChannels pinned;

    /**
     * 用内核、运行记录与信号构造。
     *
     * @param kernel  内核
     * @param record  开始尝试时读到的运行记录
     * @param signals 运行句柄持有的信号
     */
    RunAttempt(Kernel kernel, RunRecord record, RunSignals signals) {
        this.kernel = Objects.requireNonNull(kernel, "内核不能为空");
        this.runId = Objects.requireNonNull(record, "运行记录不能为空").runId();
        this.sessionId = record.sessionId();
        this.callerRef = record.callerRef();
        this.scopeRef = record.scopeRef();
        this.signals = Objects.requireNonNull(signals, "信号不能为空");
        this.cancellation = signals.cancellation();
        TraceContext current = kernel.traceSource().current();
        this.trace = current == null || !current.present() ? TraceContext.generated() : current;
        kernel.telemetry().runTrace(runId, trace, 0);
        this.attempts = new RunAttemptRecorder(kernel.store(), runId, kernel.clock(), kernel.telemetry(), trace);
        this.attemptStartedNanos = kernel.clock().nanoTime();
    }

    /**
     * 执行这次尝试：争取执行权，拿到就把一问一答走完。
     */
    void execute() {
        HolderToken token = HolderToken.issue();
        boolean acquired;
        try {
            acquired = kernel.store().acquire(sessionId, runId, token, kernel.lease());
        } catch (StorageException exception) {
            LOGGER.error(ACQUIRE_FAILED, exception);
            signals.fail(exception);
            return;
        } catch (RuntimeException exception) {
            LOGGER.error(ACQUIRE_FAILED, exception);
            return;
        }
        if (!acquired) {
            return;
        }
        kernel.heartbeat().hold(runId, sessionId, token, this::leaseLost);
        try {
            if (kernel.shuttingDown()) {
                release(token);
                return;
            }
            RunRecord current = kernel.store().run(runId).orElse(null);
            if (current == null) {
                release(token);
                signals.fail(new IllegalStateException(RUN_CHANGED));
                return;
            }
            if (current.status() == RunStatus.CANCELLED) {
                release(token);
                signals.complete(cancelledOutcome(current));
                return;
            }
            if (current.status() != RunStatus.QUEUED) {
                release(token);
                signals.fail(new IllegalStateException(RUN_CHANGED));
                return;
            }
            kernel.telemetry().runStarted(runId, queueWaitMillis(current));
            List<Entry> stored = kernel.store().entries(sessionId, FIRST_SEQ);
            if (hasRunStarted(stored)) {
                recover(current, token, stored, false, ResumeCause.TAKEOVER);
            } else if (current.resumeFromRunId() != null) {
                runSuccessor(current, token, stored);
            } else {
                run(current, token, stored);
            }
        } catch (StorageException exception) {
            storageFailed(exception, token);
        } catch (RuntimeException exception) {
            LOGGER.error(ATTEMPT_CRASHED, exception);
            signals.fail(exception);
        } finally {
            kernel.heartbeat().release(runId);
        }
    }

    /**
     * 接管一次已经过期的执行权：取得令牌由内核完成之后从这里进入。先登记心跳，再按运行状态决定直接结束还是重建续跑。
     * 没有接手（运行已结束、已换人或实例正在停机）时主动释放执行权，让巡检下一轮再试。
     *
     * @param token 内核抢到的持有者令牌
     */
    void takeover(HolderToken token) {
        kernel.heartbeat().hold(runId, sessionId, token, this::leaseLost);
        boolean handedOff = false;
        try {
            handedOff = takeoverAcquired(token);
        } catch (StorageException exception) {
            storageFailed(exception, token);
        } catch (RuntimeException exception) {
            LOGGER.error(ATTEMPT_CRASHED, exception);
            signals.fail(exception);
        } finally {
            kernel.heartbeat().release(runId);
            if (!handedOff && !leaseKept) {
                release(token);
            }
        }
    }

    /**
     * 唤醒一次挂起的运行：取得执行权由内核完成之后从这里进入。复核运行仍在挂起并读取等待记录：
     * 信号到达时从检查点与条目重建后续跑；截止时间先到且策略要求结束时以输入超时结束。
     *
     * @param token 内核抢到的持有者令牌
     */
    void wake(HolderToken token) {
        kernel.heartbeat().hold(runId, sessionId, token, this::leaseLost);
        boolean handedOff = false;
        try {
            handedOff = wakeAcquired(token);
        } catch (StorageException exception) {
            storageFailed(exception, token);
        } catch (RuntimeException exception) {
            LOGGER.error(ATTEMPT_CRASHED, exception);
            signals.fail(exception);
        } finally {
            kernel.heartbeat().release(runId);
            if (!handedOff && !leaseKept) {
                release(token);
            }
        }
    }

    /**
     * 取得令牌之后复核挂起状态并唤醒。
     *
     * @param token 持有者令牌
     * @return 已经续跑或已经结束、不需要调用方释放时为 true
     */
    private boolean wakeAcquired(HolderToken token) {
        if (kernel.shuttingDown()) {
            return false;
        }
        RunRecord current = kernel.store().run(runId).orElse(null);
        if (current == null || current.status() != RunStatus.WAITING) {
            return false;
        }
        RunWaitRecord wait = kernel.store().runWait(runId).orElse(null);
        if (wait == null || wait.closedAt() != null) {
            return false;
        }
        if (kernel.store().cancelRequested(runId)) {
            return settleCancelledWaiting(current, token);
        }
        if (SIGNALED_STATUS.equals(wait.status()) || decidedApprovalWaiting(wait)) {
            recover(current, token, kernel.store().entries(sessionId, FIRST_SEQ), false, ResumeCause.SIGNAL);
            return true;
        }
        boolean due = wait.deadline() != null && !wait.deadline().isAfter(kernel.clock().now());
        if (!due) {
            return false;
        }
        if (settleApprovalTimeout(current, wait, token)) {
            return true;
        }
        failOnTimeout(current, wait, token);
        return true;
    }

    /**
     * 这次等待对应的审批是否已经有结论。用于决定先落库、唤醒信号在崩溃窗口里丢失时，
     * 到期巡检仍按已决审批续跑，而不是误判成用户输入超时。
     *
     * @param wait 等待记录
     * @return 对应的审批已经裁决时为 true
     */
    private boolean decidedApprovalWaiting(RunWaitRecord wait) {
        for (ApprovalRecord approval : kernel.store().approvals(runId)) {
            if (ApprovalStatus.fromCode(approval.status()).decided()
                    && wait.signalKeys().contains(ApprovalService.signalKey(approval.callId()))) {
                return true;
            }
        }
        return false;
    }

    /**
     * 截止时间先到且等待来自审批：按审批策略过期审批。拒绝并继续时从检查点续跑，让重放路径把拒绝结果配给调用；
     * 结束运行时沿用输入超时的收口。没有待确认审批时返回 false，交回普通等待超时处理。
     *
     * @param current 挂起中的运行记录
     * @param wait    等待记录
     * @param token   持有者令牌
     * @return 已经按审批超时处理时为 true
     */
    private boolean settleApprovalTimeout(RunRecord current, RunWaitRecord wait, HolderToken token) {
        List<ApprovalRecord> pending = new ArrayList<>(1);
        for (ApprovalRecord approval : kernel.store().approvals(runId)) {
            if (ApprovalStatus.PENDING.code().equals(approval.status())) {
                pending.add(approval);
            }
        }
        if (pending.isEmpty()) {
            return false;
        }
        ApprovalPolicy.TimeoutAction action = kernel.approvals()
                .onTimeout(ApprovalService.requestOf(pending.get(0)));
        for (ApprovalRecord approval : pending) {
            kernel.approvals().expire(runId, approval.callId());
        }
        if (action == ApprovalPolicy.TimeoutAction.FAIL_RUN) {
            failOnTimeout(current, wait, token);
            return true;
        }
        kernel.telemetry().runWaitTimedOut(runId);
        recover(current, token, kernel.store().entries(sessionId, FIRST_SEQ), false, ResumeCause.TIMEOUT,
                TIMEOUT_STATUS);
        return true;
    }

    /**
     * 挂起这次运行：把等待条件与检查点落库，运行进入挂起中并释放执行权与线程。
     *
     * 等待中的运行只存在于存储里，不占并发许可、不计被打断次数；早到的信号在开启等待时被消费，
     * 下一轮巡检据此唤醒。审批与用户输入由后续票调用本方法。
     *
     * @param holder     当前持有者
     * @param signalKeys 等待的信号键，至少一个
     * @param deadline   截止时间，可空
     * @param reason     等待原因，例如 APPROVAL、USER_INPUT、EXTERNAL_EVENT
     * @param checkpoint 检查点游标，可空
     * @return 提交成功、运行已经挂起时为 true
     */
    boolean suspend(Holder holder, List<String> signalKeys, Instant deadline, String reason, String checkpoint) {
        Objects.requireNonNull(holder, "持有者不能为空");
        RunRecord current = kernel.store().run(runId).orElse(null);
        if (current == null || current.status() != RunStatus.RUNNING) {
            return false;
        }
        Instant now = kernel.clock().now();
        Run waiting = Run.restore(current).suspend();
        RunWaitRecord wait = new RunWaitRecord(runId, signalKeys, deadline, checkpoint, reason, "OPEN", now, null);
        // 先注销心跳再提交释放执行权：避免释放与在途续租并发时把已释放当成失权，误取消挂起运行的内存令牌。
        kernel.heartbeat().release(runId);
        if (!holder.commit(List.of(new ExecutionStore.UpdateRun(waiting.record()),
                new ExecutionStore.OpenRunWait(wait), new ExecutionStore.ReleaseExecutionRight()))) {
            lost();
            return false;
        }
        signals.publish(new AgentEvent.RunSuspended(sessionId, runId, wait.signalKeys(), wait.deadline(),
                wait.reason()));
        kernel.telemetry().runSuspended(runId, wait.reason());
        kernel.releaseRun(runId);
        kernel.relay(sessionId);
        return true;
    }

    /**
     * 等待时长：从挂起时刻到现在的毫秒数，负数按 0 处理。
     *
     * @param wait 等待记录
     * @return 等待毫秒数
     */
    private long waitMillis(RunWaitRecord wait) {
        long millis = Duration.between(wait.createdAt(), kernel.clock().now()).toMillis();
        return Math.max(0L, millis);
    }

    /**
     * 等待截止时间先到且策略要求结束运行：写续跑条目与结束条目，关闭等待，以输入超时结束。
     *
     * @param current 挂起中的运行记录
     * @param wait    等待记录
     * @param token   持有者令牌
     */
    private void failOnTimeout(RunRecord current, RunWaitRecord wait, HolderToken token) {
        attempts.flush();
        Instant now = kernel.clock().now();
        Run failed = Run.restore(current).settleWaiting(FinishCause.INPUT_TIMEOUT, now);
        List<Entry> stored = kernel.store().entries(sessionId, FIRST_SEQ);
        SessionState state = SessionState.load(sessionId, stored);
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(),
                reason -> cancellation.cancel(reason, kernel.clock().now()), kernel.commitObserver());
        List<ExecutionStore.Write> writes = new ArrayList<>();
        Entry resumed = state.propose(runId, OUTSIDE_TURNS, new EntryPayload.RunResumed(ResumeCause.TIMEOUT));
        writes.add(new ExecutionStore.AppendEntry(resumed));
        List<Entry> results = finishOpenCalls(state, stored, writes, ToolStatus.TIMEOUT, WAIT_TIMEOUT_RESULT);
        Entry finished = state.propose(runId, OUTSIDE_TURNS, new EntryPayload.RunFinished(RunStatus.FAILED,
                FinishCause.INPUT_TIMEOUT, failed.record().usage()));
        writes.add(new ExecutionStore.AppendEntry(finished));
        writes.add(new ExecutionStore.UpdateRun(failed.record()));
        writes.add(new ExecutionStore.UpdateProgress(""));
        writes.add(new ExecutionStore.CloseRunWait(TIMEOUT_STATUS, now));
        writes.add(new ExecutionStore.ReleaseExecutionRight());
        if (!holder.commit(writes)) {
            lost();
            return;
        }
        state.confirm();
        signals.publish(new AgentEvent.RunResuming(sessionId, resumed.seq(), runId, ResumeCause.TIMEOUT));
        publishToolResults(results, ToolStatus.TIMEOUT);
        kernel.telemetry().runWaitTimedOut(runId);
        kernel.telemetry().runResumed(runId, ResumeCause.TIMEOUT, waitMillis(wait));
        kernel.telemetry().runFinished(runId, RunStatus.FAILED, FinishCause.INPUT_TIMEOUT,
                failed.record().usage(), elapsedMillis(attemptStartedNanos));
        RunOutcome outcome = new RunOutcome(runId, sessionId, RunStatus.FAILED, FinishCause.INPUT_TIMEOUT, "",
                failed.record().usage());
        signals.publish(new AgentEvent.RunFailed(sessionId, finished.seq(), runId, outcome));
        signals.complete(outcome);
        kernel.releaseRun(runId);
        kernel.relay(sessionId);
    }

    /**
     * 唤醒时发现取消请求先到：把挂起中的运行直接收口为已取消，关闭等待并释放执行权，不再发起模型请求。
     *
     * @param current 挂起中的运行记录
     * @param token   持有者令牌
     * @return 收口提交成功或已经失去执行权时为 true，调用方不需要再释放执行权；提交被拒时为 false
     */
    private boolean settleCancelledWaiting(RunRecord current, HolderToken token) {
        attempts.flush();
        Instant now = kernel.clock().now();
        Run cancelled = Run.restore(current).settleWaiting(FinishCause.CANCELLED, now);
        List<Entry> stored = kernel.store().entries(sessionId, FIRST_SEQ);
        SessionState state = SessionState.load(sessionId, stored);
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(),
                reason -> cancellation.cancel(reason, kernel.clock().now()), kernel.commitObserver());
        List<ExecutionStore.Write> writes = new ArrayList<>();
        List<Entry> results = finishOpenCalls(state, stored, writes, ToolStatus.CANCELLED, CANCELLED_RESULT);
        finishDagNodesOnCancel(current, state, stored, writes);
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(RunStatus.CANCELLED, FinishCause.CANCELLED, cancelled.record().usage()));
        writes.add(new ExecutionStore.AppendEntry(entry));
        writes.add(new ExecutionStore.UpdateRun(cancelled.record()));
        writes.add(new ExecutionStore.UpdateProgress(""));
        writes.add(new ExecutionStore.CloseRunWait("CANCELLED", now));
        writes.add(new ExecutionStore.ReleaseExecutionRight());
        if (!holder.commit(writes)) {
            lost();
            return false;
        }
        state.confirm();
        publishToolResults(results, ToolStatus.CANCELLED);
        kernel.telemetry().runFinished(runId, RunStatus.CANCELLED, FinishCause.CANCELLED,
                cancelled.record().usage(), elapsedMillis(attemptStartedNanos));
        RunOutcome outcome = new RunOutcome(runId, sessionId, RunStatus.CANCELLED, FinishCause.CANCELLED, "",
                cancelled.record().usage());
        signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
        signals.complete(outcome);
        kernel.releaseRun(runId);
        kernel.relay(sessionId);
        return true;
    }

    /**
     * 挂起中取消时补齐 DAG 节点结果：运行钉住的定义是 DAG 时，从已落库条目重建计划与检查点，
     * 给每个还没有终态的节点补一条取消结束条目并关闭它留下的未结台账，与运行终态写进同一次提交。
     * 定义取不回或条目无法重建时只记日志，不阻断取消本身的收口。
     *
     * @param current 挂起中的运行记录
     * @param state   会话状态
     * @param stored  已落库的条目
     * @param writes  提交的写入，按顺序追加到这里
     */
    private void finishDagNodesOnCancel(RunRecord current, SessionState state, List<Entry> stored,
            List<ExecutionStore.Write> writes) {
        AgentDefinition definition;
        try {
            definition = kernel.definition(current.configHash());
        } catch (RuntimeException exception) {
            LOGGER.warn("取消挂起中的运行时取不回钉住的定义，跳过 DAG 节点补齐：{}", exception.getMessage());
            return;
        }
        if (definition.mode() != OrchestrationMode.DAG) {
            return;
        }
        DagPlan plan;
        DagCursor cursor;
        try {
            plan = kernel.dagPlan(definition);
            cursor = DagCursor.rebuild(plan, stored, runId);
        } catch (RuntimeException exception) {
            LOGGER.warn("取消挂起中的运行时重建 DAG 检查点失败，跳过节点补齐：{}", exception.getMessage());
            return;
        }
        for (String nodeId : plan.ids()) {
            if (cursor.terminal(nodeId)) {
                continue;
            }
            ExecutionPlan.NodePlan node = plan.node(nodeId);
            writes.add(new ExecutionStore.AppendEntry(state.propose(runId, OUTSIDE_TURNS, nodeId,
                    new EntryPayload.NodeFinished(nodeId, ToolStatus.CANCELLED, node.outputKey(),
                            DAG_OUTPUT_REF + nodeId, "", Usage.NONE, DAG_CANCELLED_NODE, kernel.clock().now()))));
            addOpenLedgerFinishes(writes, nodeId);
            cursor.recordFinished(nodeId, ToolStatus.CANCELLED, "", Usage.NONE, DAG_CANCELLED_NODE, false);
        }
    }

    /**
     * 取消一个挂起中的运行：由取消方临时取得执行权后调用，补齐未配对调用并关闭等待与终态。
     * 重复调用或运行已经不在挂起中时没有副作用。收口提交被拒或存储错误时主动交还这次临时取得的执行权，
     * 不把租约留给过期接管，也不让会话被一次失败的取消卡住。
     *
     * @param token 取消方临时取得的持有者令牌
     */
    void cancelWaiting(HolderToken token) {
        kernel.heartbeat().hold(runId, sessionId, token, this::leaseLost);
        boolean settled = false;
        try {
            RunRecord current = kernel.store().run(runId).orElse(null);
            if (current != null && current.status() == RunStatus.WAITING) {
                settled = settleCancelledWaiting(current, token);
            }
        } catch (StorageException exception) {
            storageFailed(exception, token);
        } finally {
            kernel.heartbeat().release(runId);
            if (!settled && !leaseKept) {
                release(token);
            }
        }
    }

    /**
     * 从条目里找出当前运行还没有配对结果的工具调用。
     *
     * @param entries 会话条目
     * @return 调用标识到工具调用的映射，按出现顺序
     */
    private Map<String, EntryPayload.ToolCallRequest> openToolCalls(List<Entry> entries) {
        Map<String, EntryPayload.ToolCallRequest> open = new LinkedHashMap<>();
        for (Entry entry : entries) {
            if (!entry.runId().equals(runId)) {
                continue;
            }
            if (entry.payload() instanceof EntryPayload.ToolCallRequest call) {
                open.put(call.callId(), call);
            }
            if (entry.payload() instanceof EntryPayload.ToolResult result) {
                open.remove(result.callId());
            }
        }
        return open;
    }

    /**
     * 为尚未配对的调用补写终态结果并结束台账；已裁决的审批同时补写 approval.decided 条目。
     * 用于取消与超时的整体收口，保证每个调用都有配对结果，不留下未配对调用。
     *
     * @param state  会话状态
     * @param stored 已落库的条目
     * @param writes 提交的写入，按顺序追加到这里
     * @param status 结果状态
     * @param content 结果正文
     * @return 新提出的结果条目，顺序与调用条目一致
     */
    private List<Entry> finishOpenCalls(SessionState state, List<Entry> stored, List<ExecutionStore.Write> writes,
            ToolStatus status, String content) {
        Map<String, EntryPayload.ToolCallRequest> open = openToolCalls(stored);
        Map<String, ToolLedgerRecord> ledgers = ledgersById();
        Map<String, ApprovalRecord> decided = decidedApprovals();
        List<Entry> results = new ArrayList<>(open.size());
        for (EntryPayload.ToolCallRequest call : open.values()) {
            ApprovalRecord approval = decided.get(call.callId());
            if (approval != null && !hasDecidedEntry(stored, call.callId())) {
                writes.add(new ExecutionStore.AppendEntry(state.propose(runId, OUTSIDE_TURNS,
                        ApprovalService.decidedPayload(approval))));
            }
            Entry result = state.propose(runId, OUTSIDE_TURNS,
                    new EntryPayload.ToolResult(call.callId(), status, content, false));
            results.add(result);
            writes.add(new ExecutionStore.AppendEntry(result));
            ToolLedgerRecord ledger = ledgers.get(call.callId());
            if (ledger != null && ledger.status() != ToolLedgerStatus.FINISHED) {
                writes.add(new ExecutionStore.FinishToolLedger(new ToolIdempotencyKey(runId, call.callId()), 0L));
            }
        }
        return results;
    }

    /**
     * 为已经提交的结果条目发出工具完成事件并记遥测。
     *
     * @param results 结果条目
     * @param status  结果状态
     */
    private void publishToolResults(List<Entry> results, ToolStatus status) {
        Map<String, ToolLedgerRecord> ledgers = ledgersById();
        for (Entry result : results) {
            EntryPayload.ToolResult payload = (EntryPayload.ToolResult) result.payload();
            ToolLedgerRecord ledger = ledgers.get(payload.callId());
            String toolName = ledger == null ? payload.callId() : ledger.toolName();
            signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, payload.callId(), toolName,
                    status));
            kernel.telemetry().toolCall(runId, toolName, status, 0L);
        }
    }

    /**
     * 按调用标识索引本运行的台账行。
     *
     * @return 调用标识到台账行的映射
     */
    private Map<String, ToolLedgerRecord> ledgersById() {
        Map<String, ToolLedgerRecord> ledgers = new LinkedHashMap<>();
        for (ToolLedgerRecord ledger : kernel.store().toolCalls(runId)) {
            ledgers.put(ledger.callId(), ledger);
        }
        return ledgers;
    }

    /**
     * 按调用标识索引已经裁决的审批。
     *
     * @return 调用标识到已裁决审批的映射
     */
    private Map<String, ApprovalRecord> decidedApprovals() {
        Map<String, ApprovalRecord> decided = new LinkedHashMap<>();
        for (ApprovalRecord approval : kernel.store().approvals(runId)) {
            if (ApprovalStatus.fromCode(approval.status()).decided()) {
                decided.put(approval.callId(), approval);
            }
        }
        return decided;
    }

    /**
     * 条目流里是否已经有本次运行、这次调用的审批决定条目。只看本运行的条目，
     * 同一会话里前一轮相同 DAG 写节点的决定不能算到这一轮。
     *
     * @param stored 已落库的条目
     * @param callId 调用标识
     * @return 已经写过时为 true
     */
    private boolean hasDecidedEntry(List<Entry> stored, String callId) {
        for (Entry entry : stored) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.ApprovalDecided decided
                    && decided.callId().equals(callId)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 存储错误：立即停手。运行中尽量写一条存储失败的终态并释放执行权；恢复中或收尾中不改状态，留给租约
     * 过期后的接管路径处理；若失败的提交其实已经落成终态，按已经落库的结果完成句柄，不再写一次。
     *
     * @param failure 存储错误
     * @param token   这次尝试持有的令牌
     */
    private void storageFailed(StorageException failure, HolderToken token) {
        LOGGER.error(STORAGE_FAILED_LOG, failure.getMessage(), failure);
        try {
            RunRecord current = kernel.store().run(runId).orElse(null);
            if (current != null && current.status().terminal()) {
                completeFromStore(current);
                return;
            }
            if (current != null && current.status() == RunStatus.RUNNING) {
                Run stopped = Run.restore(current).beginFinishing()
                        .settle(FinishCause.STORAGE_FAILED, kernel.clock().now());
                List<Entry> existing = kernel.store().entries(sessionId, FIRST_SEQ);
                SessionState state = SessionState.load(sessionId, existing);
                Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(), reason -> {
                }, kernel.commitObserver());
                Map<String, EntryPayload.ToolCallRequest> openCalls = openToolCalls(existing);
                List<ExecutionStore.Write> writes = new ArrayList<>();
                List<Entry> results = new ArrayList<>();
                for (EntryPayload.ToolCallRequest call : openCalls.values()) {
                    Entry result = state.propose(runId, OUTSIDE_TURNS, new EntryPayload.ToolResult(call.callId(),
                            ToolStatus.FAILED, STORAGE_TOOL_RESULT, false));
                    results.add(result);
                    writes.add(new ExecutionStore.AppendEntry(result));
                }
                Entry entry = state.propose(runId, OUTSIDE_TURNS,
                        new EntryPayload.RunFinished(RunStatus.FAILED, FinishCause.STORAGE_FAILED,
                                stopped.record().usage()));
                writes.add(new ExecutionStore.AppendEntry(entry));
                writes.add(new ExecutionStore.UpdateRun(stopped.record()));
                writes.add(new ExecutionStore.UpdateProgress(""));
                writes.add(new ExecutionStore.ReleaseExecutionRight());
                if (holder.commit(writes)) {
                    state.confirm();
                    for (Entry result : results) {
                        EntryPayload.ToolResult payload = (EntryPayload.ToolResult) result.payload();
                        EntryPayload.ToolCallRequest call = openCalls.get(payload.callId());
                        signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId,
                                payload.callId(), call.toolName(), ToolStatus.FAILED));
                        kernel.telemetry().toolCall(runId, call.toolName(), ToolStatus.FAILED, 0L);
                    }
                    kernel.telemetry().runFinishing(runId);
                    kernel.telemetry().runFinished(runId, RunStatus.FAILED, FinishCause.STORAGE_FAILED,
                            stopped.record().usage(), elapsedMillis(attemptStartedNanos));
                    RunOutcome outcome = new RunOutcome(runId, sessionId, RunStatus.FAILED,
                            FinishCause.STORAGE_FAILED, "", stopped.record().usage());
                    signals.publish(new AgentEvent.RunFailed(sessionId, entry.seq(), runId, outcome));
                    signals.complete(outcome);
                    kernel.relay(sessionId);
                    return;
                }
            }
        } catch (RuntimeException again) {
            failure.addSuppressed(again);
        }
        keepLeaseForTakeover();
        signals.fail(failure);
    }

    /**
     * 存储错误后判断是否保留执行权租约：运行中、恢复中与收尾中没有落成终态的，保留租约让别的实例在过期后接管；
     * 挂起中与排队中的等待本身不占租约，按原路径释放。读不到运行记录时按保留处理，宁可多等一次租约过期。
     */
    private void keepLeaseForTakeover() {
        RunRecord current = null;
        try {
            current = kernel.store().run(runId).orElse(null);
        } catch (RuntimeException ignored) {
            leaseKept = true;
            return;
        }
        leaseKept = current == null || current.status() == RunStatus.RUNNING
                || current.status() == RunStatus.RECOVERING || current.status() == RunStatus.FINISHING;
    }

    /**
     * 失败的提交其实已经在存储里落成终态：按落库的运行记录与最后一条结束条目补发事件并完成句柄。
     *
     * @param current 终态的运行记录
     */
    private void completeFromStore(RunRecord current) {
        List<Entry> entries;
        try {
            entries = kernel.store().entries(sessionId, FIRST_SEQ);
        } catch (RuntimeException exception) {
            entries = List.of();
        }
        long seq = OUTSIDE_TURNS;
        for (Entry entry : entries) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.RunFinished) {
                seq = entry.seq();
            }
        }
        RunOutcome outcome = new RunOutcome(runId, sessionId, current.status(), current.finishCause(),
                lastAssistantText(entries), current.usage());
        if (current.status() == RunStatus.CANCELLED) {
            signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
        } else if (current.status() == RunStatus.COMPLETED) {
            signals.publish(new AgentEvent.RunCompleted(sessionId, seq, runId, outcome));
        } else {
            signals.publish(new AgentEvent.RunFailed(sessionId, seq, runId, outcome));
        }
        signals.complete(outcome);
        kernel.telemetry().runFinished(runId, current.status(), current.finishCause(), current.usage(),
                elapsedMillis(attemptStartedNanos));
        kernel.relay(sessionId);
    }

    /**
     * 取得令牌之后复核运行状态：收尾中直接走结束路径，运行中或恢复中重建续跑，其余情况交还执行权。
     *
     * @param token 持有者令牌
     * @return 已经结算或已经失去执行权时为 true，仍需要调用方释放时为 false
     */
    private boolean takeoverAcquired(HolderToken token) {
        if (kernel.shuttingDown()) {
            return false;
        }
        RunRecord current = kernel.store().run(runId).orElse(null);
        if (current == null || current.status().terminal()) {
            return false;
        }
        if (current.status() == RunStatus.FINISHING) {
            finishFinishingCrash(current, token);
            return true;
        }
        if (current.status() != RunStatus.RUNNING && current.status() != RunStatus.RECOVERING) {
            return false;
        }
        recover(current, token, kernel.store().entries(sessionId, FIRST_SEQ), true, ResumeCause.TAKEOVER);
        return true;
    }

    /**
     * 从存储重建并续跑：先流转到恢复中，再核对配置快照、工具参数结构与条目结构版本；
     * 把已落库的半截回答写成中止条目，追加运行续跑条目并进入运行中，然后从已落库的回合之后继续主循环。
     *
     * 崩溃接管才计一次被打断并检查重试上限；优雅停机写回排队的运行只是换一个持有者，不计数。
     * 台账里未结的调用按状态与工具属性分流：待派发照常派发；派发中且只读或声明可重放的重跑，沿用原调用标识；
     * 派发中、写且不可重放的结果未知，默认停下交人工、运行以待对账结束，工具声明回传模型的写成错误结果。
     *
     * @param current     恢复前的运行记录
     * @param token       持有者令牌
     * @param stored      会话里已经落库的条目
     * @param interrupted 这次是不是崩溃接管，是时计一次被打断
     * @param cause       续跑原因：接管、信号到达或截止时间先到
     */
    private void recover(RunRecord current, HolderToken token, List<Entry> stored, boolean interrupted,
            ResumeCause cause) {
        recover(current, token, stored, interrupted, cause, WOKEN_STATUS);
    }

    /**
     * 从存储重建并续跑，并在续跑提交里用给定状态关闭等待。
     *
     * @param current        恢复前的运行记录
     * @param token          持有者令牌
     * @param stored         会话里已经落库的条目
     * @param interrupted    这次是不是崩溃接管，是时计一次被打断
     * @param cause          续跑原因
     * @param waitCloseStatus 关闭等待时写入的状态
     */
    private void recover(RunRecord current, HolderToken token, List<Entry> stored, boolean interrupted,
            ResumeCause cause, String waitCloseStatus) {
        boolean waiting = current.status() == RunStatus.WAITING;
        RunWaitRecord openWait = kernel.store().runWait(runId).orElse(null);
        boolean closeWait = openWait != null && openWait.closedAt() == null;
        Run recovering = interrupted ? Run.restore(current).interrupted() : Run.restore(current);
        if (!waiting && recovering.record().status() != RunStatus.RECOVERING) {
            recovering = recovering.beginRecovery();
        }
        SessionState state = SessionState.load(sessionId, stored);
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(),
                reason -> cancellation.cancel(reason, kernel.clock().now()), kernel.commitObserver());
        if (!holder.commit(List.of(new ExecutionStore.UpdateRun(recovering.record())))) {
            lost();
            return;
        }
        if (interrupted) {
            kernel.telemetry().runTakenOver(runId, recovering.record().interruptions());
        }
        ConfigSnapshot snapshot = kernel.configSnapshot(current.configHash());
        if (snapshot == null) {
            failRecovery(recovering, state, holder, "配置快照取不回：" + current.configHash().value());
            return;
        }
        AgentDefinition definition;
        ConfigSnapshot currentSnapshot;
        try {
            // 优先用本实例登记的完整定义，链式定义不会丢；本实例没有时才从持久化快照重建。
            definition = kernel.definition(current.configHash());
            pinned = kernel.pinnedChannels(current.configHash());
            pinned.requireRestorable(definition);
            currentSnapshot = kernel.snapshot(definition);
        } catch (RuntimeException exception) {
            failRecovery(recovering, state, holder, String.valueOf(exception.getMessage()));
            return;
        }
        if (!currentSnapshot.toolSchemaHashes().equals(snapshot.toolSchemaHashes())) {
            failRecovery(recovering, state, holder, "工具参数结构已经变化");
            return;
        }
        if (!currentSnapshot.skillHashes().equals(snapshot.skillHashes())) {
            failRecovery(recovering, state, holder, "技能内容已经变化");
            return;
        }
        if (!kernel.store().entriesCompatible(sessionId)) {
            failRecovery(recovering, state, holder, "条目结构版本不可迁移");
            return;
        }

        int turnNo = current.turnCount() + 1;
        String partial = kernel.store().progress(runId).orElse("");
        if (!partial.isEmpty()) {
            Entry aborted = state.propose(runId, turnNo, new EntryPayload.AssistantMessage(partial, Usage.NONE,
                    FinishReason.ABORTED));
            List<ExecutionStore.Write> writes = new ArrayList<>(ABORTED_COMMIT_WRITES);
            writes.add(new ExecutionStore.AppendEntry(aborted));
            writes.add(new ExecutionStore.UpdateProgress(""));
            attempts.aborted(definition.modelChannel(), current.configHash().value(), kernel.skillHash(),
                    current.createdAt(),
                    "entry:" + aborted.seq(), partial, writes);
            if (!holder.commit(writes)) {
                lost();
                return;
            }
            state.confirm();
        }
        if (interrupted && recovering.record().interruptions() >= kernel.restartLimit()) {
            kernel.telemetry().restartLimitReached(runId, kernel.restartLimit());
            stopRecovery(recovering, state, holder, FinishCause.RESTART_LIMIT);
            return;
        }
        // DAG 的节点进度自带写节点保护，不按台账走通用重放；未结写台账由 DAG 恢复路径收口。
        RecoveryPlan plan = definition.mode() == OrchestrationMode.DAG
                ? new RecoveryPlan(true, List.of()) : planRecovery(recovering, state, holder);
        if (!plan.proceed()) {
            return;
        }

        Run running = recovering.resume();
        Entry resumed = state.propose(runId, OUTSIDE_TURNS, new EntryPayload.RunResumed(cause));
        List<Entry> requiredSkills = requiredSkillEntries(state);
        List<ExecutionStore.Write> resumeWrites = new ArrayList<>(3 + requiredSkills.size());
        resumeWrites.add(new ExecutionStore.AppendEntry(resumed));
        for (Entry skill : requiredSkills) {
            resumeWrites.add(new ExecutionStore.AppendEntry(skill));
        }
        resumeWrites.add(new ExecutionStore.UpdateRun(running.record()));
        if (closeWait) {
            resumeWrites.add(new ExecutionStore.CloseRunWait(waitCloseStatus, kernel.clock().now()));
        }
        if (!holder.commit(resumeWrites)) {
            lost();
            return;
        }
        state.confirm();
        notifySkills(requiredSkills);
        signals.publish(new AgentEvent.RunResuming(sessionId, resumed.seq(), runId, cause));
        if (closeWait) {
            kernel.telemetry().runResumed(runId, cause, waitMillis(openWait));
        }

        if (definition.mode() == OrchestrationMode.DAG) {
            DagPlan dagPlan;
            DagCursor dagCursor;
            long rebuildStartedNanos = kernel.clock().nanoTime();
            try {
                dagPlan = kernel.dagPlan(definition);
                dagCursor = DagCursor.rebuild(dagPlan, state.entries(), runId);
            } catch (RuntimeException exception) {
                LOGGER.warn(RECOVERY_FAILED_LOG, exception.getMessage());
                settle(running, state, holder, FinishCause.RECOVERY_FAILED, "");
                return;
            }
            kernel.telemetry().dagRecovered(runId, dagCursor.completedCount(), dagCursor.pendingCount(),
                    elapsedMillis(rebuildStartedNanos));
            runDag(running, state, holder, definition, dagPlan, dagCursor);
            return;
        }

        ChainedPlan chainedPlan = null;
        ChainedCursor chainedCursor = null;
        if (definition.mode() == OrchestrationMode.CHAINED) {
            try {
                chainedPlan = kernel.chainedPlan(definition);
                chainedCursor = ChainedCursor.rebuild(chainedPlan, state.entries(), runId);
            } catch (RuntimeException exception) {
                LOGGER.warn(RECOVERY_FAILED_LOG, exception.getMessage());
                settle(running, state, holder, FinishCause.RECOVERY_FAILED, "");
                return;
            }
        }
        Set<String> allowedTools = chainedCursor != null && !chainedCursor.finished()
                ? kernel.withBuiltInTools(chainedPlan.stage(chainedCursor.currentIndex()).tools())
                : kernel.effectiveToolNames(definition);
        ToolReplay replay = replayOpenToolCalls(running, plan.calls(), state, definition, allowedTools, holder);
        if (!replay.proceed()) {
            return;
        }
        if (chainedPlan != null) {
            runChained(running, state, holder, definition, chainedPlan, chainedCursor, turnNo,
                    replay.rejectedWrite());
            return;
        }

        int contextWindow = pinned.contextWindow(definition.modelChannel());
        ModelInputAssembler assembler = pinned.assembler(definition);
        RunBudget budget = RunBudget.restore(running.record(), definition, state.entries());
        loop(running, state, holder, definition, assembler, budget, turnNo, replay.rejectedWrite());
    }

    /**
     * 收尾中崩溃的运行不再续跑：取消请求还在就以已取消结束，否则以恢复失败结束。结果已定，直接走结束路径。
     *
     * @param current 收尾中的运行记录
     * @param token   持有者令牌
     */
    private void finishFinishingCrash(RunRecord current, HolderToken token) {
        boolean cancelled = kernel.store().cancelRequested(runId);
        FinishCause cause = cancelled ? FinishCause.CANCELLED : FinishCause.RECOVERY_FAILED;
        Run finished = Run.restore(current).interrupted().settle(cause, kernel.clock().now());
        SessionState state = SessionState.load(sessionId, kernel.store().entries(sessionId, FIRST_SEQ));
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(),
                reason -> cancellation.cancel(reason, kernel.clock().now()), kernel.commitObserver());
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(finished.record().status(), cause, finished.record().usage()));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(entry),
                new ExecutionStore.UpdateRun(finished.record()), new ExecutionStore.UpdateProgress(""),
                new ExecutionStore.ReleaseExecutionRight()))) {
            lost();
            return;
        }
        state.confirm();
        kernel.telemetry().runFinished(runId, finished.record().status(), cause, finished.record().usage(),
                elapsedMillis(attemptStartedNanos));
        kernel.telemetry().runTakenOver(runId, finished.record().interruptions());
        RunOutcome outcome = new RunOutcome(runId, sessionId, finished.record().status(), cause,
                cancelled ? lastAssistantText(state.entries()) : "", finished.record().usage());
        if (cancelled) {
            signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
        } else {
            signals.publish(new AgentEvent.RunFailed(sessionId, entry.seq(), runId, outcome));
        }
        signals.complete(outcome);
        kernel.releaseRun(runId);
        kernel.relay(sessionId);
    }

    /**
     * 恢复失败：把恢复中的运行直接推进到失败终态，写结束条目并释放执行权。不猜测、不续跑。
     *
     * @param recovering 恢复中的运行
     * @param state      会话状态
     * @param holder     持有者
     * @param detail     失败原因
     */
    private void failRecovery(Run recovering, SessionState state, Holder holder, String detail) {
        LOGGER.warn(RECOVERY_FAILED_LOG, detail);
        stopRecovery(recovering, state, holder, FinishCause.RECOVERY_FAILED);
    }

    /**
     * 恢复中或挂起中直接结束：待对账与重试超限走这里。写结束条目、进入终态并释放执行权；
     * 挂起中的等待在同一批写入里关闭。
     *
     * @param recovering 恢复中或挂起中的运行
     * @param state      会话状态
     * @param holder     持有者
     * @param cause      结束原因
     */
    private void stopRecovery(Run recovering, SessionState state, Holder holder, FinishCause cause) {
        boolean waiting = recovering.record().status() == RunStatus.WAITING;
        Run stopped = waiting ? recovering.settleWaiting(cause, kernel.clock().now())
                : recovering.recoverySettled(cause, kernel.clock().now());
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(stopped.record().status(), cause, stopped.record().usage()));
        List<ExecutionStore.Write> writes = new ArrayList<>(5);
        writes.add(new ExecutionStore.AppendEntry(entry));
        writes.add(new ExecutionStore.UpdateRun(stopped.record()));
        writes.add(new ExecutionStore.UpdateProgress(""));
        writes.add(new ExecutionStore.ReleaseExecutionRight());
        if (waiting) {
            writes.add(new ExecutionStore.CloseRunWait("CLOSED", kernel.clock().now()));
        }
        if (!holder.commit(writes)) {
            lost();
            return;
        }
        state.confirm();
        kernel.telemetry().runFinishing(runId);
        kernel.telemetry().runFinished(runId, stopped.record().status(), cause, stopped.record().usage(),
                elapsedMillis(attemptStartedNanos));
        RunOutcome outcome = new RunOutcome(runId, sessionId, stopped.record().status(), cause, "",
                stopped.record().usage());
        signals.publish(new AgentEvent.RunFailed(sessionId, entry.seq(), runId, outcome));
        signals.complete(outcome);
        kernel.releaseRun(runId);
        kernel.relay(sessionId);
    }

    /**
     * 这批条目里有没有本次运行的开始条目。有就说明它不是全新受理，接管者应当重建续跑而不是再写一次开场。
     *
     * @param stored 已落库的条目
     * @return 已经写过运行开始条目时为 true
     */
    private boolean hasRunStarted(List<Entry> stored) {
        return stored.stream().anyMatch(entry -> entry.runId().equals(runId)
                && entry.payload() instanceof EntryPayload.RunStarted);
    }

    /**
     * 恢复时先按台账做决定：待派发、派发中且只读或声明可重放的重新执行；派发中、写且不可重放的
     * 结果未知，默认停下交人工，工具声明回传模型的写成错误结果。决定在恢复中做完，执行在重建完成后进行。
     *
     * @param recovering 恢复中的运行
     * @param state      会话状态
     * @param holder     持有者
     * @return 计划，proceed 为 false 时运行已经结束或已经失去执行权
     */
    private RecoveryPlan planRecovery(Run recovering, SessionState state, Holder holder) {
        Map<String, ToolLedgerRecord> open = new HashMap<>();
        for (ToolLedgerRecord record : kernel.store().toolCalls(runId)) {
            if (record.status() != ToolLedgerStatus.FINISHED) {
                open.put(record.callId(), record);
            }
        }
        if (open.isEmpty()) {
            return new RecoveryPlan(true, List.of());
        }
        Set<Integer> truncatedTurns = new HashSet<>();
        for (Entry entry : state.entries()) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.AssistantMessage message
                    && message.finishReason() == FinishReason.LENGTH) {
                truncatedTurns.add(entry.turnNo());
            }
        }
        List<RecoveryCall> calls = new ArrayList<>(open.size());
        for (Entry entry : state.entries()) {
            if (!entry.runId().equals(runId)
                    || !(entry.payload() instanceof EntryPayload.ToolCallRequest call)) {
                continue;
            }
            ToolLedgerRecord ledger = open.remove(call.callId());
            if (ledger == null) {
                continue;
            }
            boolean truncated = truncatedTurns.contains(entry.turnNo());
            if (resultUnknown(ledger)) {
                UnknownOutcome outcome = kernel.tools().unknownOutcomeOf(call.toolName())
                        .orElse(UnknownOutcome.STOP_FOR_MANUAL);
                if (outcome == UnknownOutcome.STOP_FOR_MANUAL) {
                    stopRecovery(recovering, state, holder, FinishCause.RECONCILIATION_REQUIRED);
                    return new RecoveryPlan(false, List.of());
                }
                calls.add(new RecoveryCall(entry, call, ledger, true, truncated));
            } else {
                calls.add(new RecoveryCall(entry, call, ledger, false, truncated));
            }
        }
        if (!open.isEmpty()) {
            failRecovery(recovering, state, holder, "台账里的调用找不到对应的调用条目");
            return new RecoveryPlan(false, List.of());
        }
        return new RecoveryPlan(true, calls);
    }

    /**
     * 按计划重新处理未结的调用：结果未知但声明回传模型的写成错误结果，其余重新执行；
     * 重跑沿用原来的调用标识，结果仍与原调用条目配对。取消、失权与停机沿用正常派发路径的协议，
     * 取消时仍在宽限之外运行的工具只补结果、不结束台账，继续占用并发许可。
     *
     * @param run        运行中的运行
     * @param calls      计划里的调用，按原来的顺序
     * @param state        会话状态
     * @param definition   运行钉住的智能体定义
     * @param allowedTools 这次重放可用的工具白名单，链式时收窄到当前阶段的子集
     * @param holder       持有者
     * @return 处理结果，proceed 为 false 时已经结束或失去执行权
     */
    private ToolReplay replayOpenToolCalls(Run run, List<RecoveryCall> calls, SessionState state,
            AgentDefinition definition, Set<String> allowedTools, Holder holder) {
        boolean rejectedWrite = false;
        int turnNo = calls.isEmpty() ? OUTSIDE_TURNS : calls.get(0).entry().turnNo();
        for (int index = 0; index < calls.size(); index++) {
            if (rightLost()) {
                stopAfterLost();
                return new ToolReplay(false, rejectedWrite);
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return new ToolReplay(false, rejectedWrite);
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, turnNo, callEntries(calls, index), 0, null, 0L);
                return new ToolReplay(false, rejectedWrite);
            }
            RecoveryCall recovery = calls.get(index);
            if (recovery.handBack()) {
                if (!handBackUnknownOutcome(recovery.entry(), recovery.call(), recovery.ledger(), state, holder)) {
                    return new ToolReplay(false, rejectedWrite);
                }
                continue;
            }
            ToolContext context = new ToolContext(callerRef, definition.key(), runId,
                    recovery.call().callId(), idempotencyKeyFor(run, recovery.call().callId()), cancellation);
            ToolIdempotencyKey ledgerKey = new ToolIdempotencyKey(runId, recovery.call().callId());
            ToolInvocation invocation;
            long durationMillis = 0L;
            ToolCatalog.ToolCallPlan plan = kernel.tools().prepare(context, recovery.call().toolName(),
                    recovery.call().arguments(), allowedTools, recovery.truncated());
            ApprovalGate gate = approvalGate(recovery.call(), state, holder, recovery.entry().turnNo(), plan, index);
            if (gate.state() == ApprovalGate.State.SUSPENDED) {
                return new ToolReplay(false, rejectedWrite);
            }
            if (gate.state() == ApprovalGate.State.LOST) {
                return new ToolReplay(false, rejectedWrite);
            }
            if (gate.state() == ApprovalGate.State.REJECTED) {
                rejectedWrite = true;
                continue;
            }
            signals.publish(new AgentEvent.ToolStarted(sessionId, recovery.entry().seq(), runId,
                    recovery.call().callId(), recovery.call().toolName(), ToolStatus.RUNNING));
            if (plan.rejection().isPresent()) {
                invocation = plan.rejection().get();
            } else {
                if (plan.requiresPermit() && recovery.ledger().status() == ToolLedgerStatus.PENDING
                        && !holder.commit(List.of(new ExecutionStore.PermitToolLedger(ledgerKey)))) {
                    lost();
                    return new ToolReplay(false, rejectedWrite);
                }
                long started = kernel.clock().nanoTime();
                ToolExecution execution = kernel.tools().execute(plan, cancellation);
                durationMillis = elapsedMillis(started);
                if (execution.cancelled()) {
                    if (!cancelReplayCall(recovery, ledgerKey, execution, durationMillis, state, holder)) {
                        return new ToolReplay(false, rejectedWrite);
                    }
                    settleCancelled(run, state, holder, turnNo, callEntries(calls, index + 1), 0, null, 0L);
                    return new ToolReplay(false, rejectedWrite);
                }
                invocation = execution.invocation();
            }
            Entry result = state.propose(runId, recovery.entry().turnNo(),
                    new EntryPayload.ToolResult(recovery.call().callId(), invocation.status(),
                            invocation.content(), invocation.truncated(), index, invocation.blobRef()));
            if (!holder.commit(List.of(new ExecutionStore.AppendEntry(result),
                    new ExecutionStore.FinishToolLedger(ledgerKey, durationMillis)))) {
                lost();
                return new ToolReplay(false, rejectedWrite);
            }
            state.confirm();
            signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId,
                    recovery.call().callId(), recovery.call().toolName(), invocation.status()));
            kernel.telemetry().toolCall(runId, recovery.call().toolName(), invocation.status(), durationMillis);
        }
        return new ToolReplay(true, rejectedWrite);
    }

    /**
     * 补写一次因取消而中断的重跑调用：结果写成已取消；工具在宽限时间内退出时同时结束台账，
     * 超过宽限的只补结果、保留台账并继续占用并发许可，与正常派发路径一致。
     *
     * @param recovery       计划里的调用
     * @param ledgerKey      本次调用在后继运行台账里的键
     * @param execution      被取消的执行结果
     * @param durationMillis 已经执行的毫秒数
     * @param state          会话状态
     * @param holder         持有者
     * @return 提交成功时为 true
     */
    private boolean cancelReplayCall(RecoveryCall recovery, ToolIdempotencyKey ledgerKey, ToolExecution execution,
            long durationMillis, SessionState state, Holder holder) {
        Entry result = state.propose(runId, recovery.entry().turnNo(),
                new EntryPayload.ToolResult(recovery.call().callId(), ToolStatus.CANCELLED, CANCELLED_RESULT,
                        false));
        List<ExecutionStore.Write> writes = new ArrayList<>(2);
        writes.add(new ExecutionStore.AppendEntry(result));
        if (awaitExit(execution.exit())) {
            writes.add(new ExecutionStore.FinishToolLedger(ledgerKey, durationMillis));
        } else {
            kernel.telemetry().toolLeftBehind(runId, execution.callId(), durationMillis);
            deferPermit(execution.exit());
        }
        if (!holder.commit(writes)) {
            lost();
            return false;
        }
        state.confirm();
        signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, recovery.call().callId(),
                recovery.call().toolName(), ToolStatus.CANCELLED));
        kernel.telemetry().toolCall(runId, recovery.call().toolName(), ToolStatus.CANCELLED, durationMillis);
        return true;
    }

    /**
     * 从计划里的指定位置起取出原来的工具调用条目，交给取消收尾补写结果。
     *
     * @param calls     计划里的调用
     * @param fromIndex 从这里开始
     * @return 工具调用条目
     */
    private static List<Entry> callEntries(List<RecoveryCall> calls, int fromIndex) {
        List<Entry> entries = new ArrayList<>(calls.size() - fromIndex);
        for (int index = fromIndex; index < calls.size(); index++) {
            entries.add(calls.get(index).entry());
        }
        return entries;
    }

    /**
     * 台账是不是「写调用已派发但结果未知」：派发中、不是只读、也没有声明可重放。
     *
     * @param ledger 台账行
     * @return 结果未知时为 true
     */
    private static boolean resultUnknown(ToolLedgerRecord ledger) {
        return ledger.status() == ToolLedgerStatus.DISPATCHING
                && ledger.riskLevel() != RiskLevel.READ_ONLY && !ledger.replaySafe();
    }

    /**
     * 把结果未知的写调用作为错误结果回传模型：写一条失败的工具结果条目并结束台账行，工具本身不再执行。
     *
     * @param callEntry 原来的工具调用条目
     * @param call      调用内容
     * @param ledger    台账行
     * @param state     会话状态
     * @param holder    持有者
     * @return 提交成功时为 true
     */
    private boolean handBackUnknownOutcome(Entry callEntry, EntryPayload.ToolCallRequest call,
            ToolLedgerRecord ledger, SessionState state, Holder holder) {
        Entry result = state.propose(runId, callEntry.turnNo(), new EntryPayload.ToolResult(call.callId(),
                ToolStatus.FAILED, UNKNOWN_OUTCOME_RESULT, false));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(result),
                new ExecutionStore.FinishToolLedger(ledger.idempotencyKey(), 0L)))) {
            lost();
            return false;
        }
        state.confirm();
        signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, call.callId(),
                call.toolName(), ToolStatus.FAILED));
        kernel.telemetry().toolCall(runId, call.toolName(), ToolStatus.FAILED, 0L);
        return true;
    }

    /**
     * 从条目里找本次运行最后一条助手回复的文本，供收尾中崩溃后的已取消结果使用。
     *
     * @param stored 已落库的条目
     * @return 最后一条助手回复的文本，没有时为空串
     */
    private String lastAssistantText(List<Entry> stored) {
        String text = "";
        for (Entry entry : stored) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.AssistantMessage message) {
                text = message.text();
            }
        }
        return text;
    }

    /**
     * 受理时的路由决策写成条目；没有场景信号时为空。
     *
     * @param state 会话状态
     * @return 路由决策条目
     */
    private Entry routeEntry(SessionState state) {
        io.github.ggbnffj.holdfast.routing.RouteDecision decision = signals.routeDecision();
        return state.propose(runId, OUTSIDE_TURNS, new EntryPayload.RouteDecided(decision.agentKey(),
                decision.configVersion(), decision.variant(), decision.reason()));
    }

    /**
     * 运行开始时需要补写的必载技能条目：已经从条目重放出且仍加载的技能不再重复写。
     *
     * @param state 会话状态
     * @return 必载技能加载条目
     */
    private List<Entry> requiredSkillEntries(SessionState state) {
        Set<String> loaded = loadedSkillNames(state.entries());
        List<Entry> entries = new ArrayList<>();
        for (io.github.ggbnffj.holdfast.internal.skill.SkillCatalog.Skill skill : kernel.requiredSkills()) {
            if (!loaded.contains(skill.name())) {
                entries.add(state.propose(runId, OUTSIDE_TURNS,
                        new EntryPayload.SkillLoaded(skill.name(), skill.body(), skill.hash())));
            }
        }
        return entries;
    }

    /**
     * 从条目重放当前仍在加载的技能名：加载加入，卸载移除。
     *
     * @param entries 条目
     * @return 技能名
     */
    private static Set<String> loadedSkillNames(List<Entry> entries) {
        Set<String> loaded = new LinkedHashSet<>();
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.SkillLoaded skill) {
                loaded.remove(skill.name());
                loaded.add(skill.name());
            } else if (entry.payload() instanceof EntryPayload.SkillUnloaded dropped) {
                loaded.remove(dropped.name());
            }
        }
        return loaded;
    }

    /**
     * 为一批成功写入的必载技能发遥测。
     *
     * @param entries 技能加载条目
     */
    private void notifySkills(List<Entry> entries) {
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.SkillLoaded skill) {
                kernel.telemetry().skillLoaded(runId, skill.name());
            }
        }
    }

    /**
     * 处理一次技能加载工具调用：授权、按名取正文、预算不足时按 LRU 卸载，并生成同一提交里的技能条目。
     *
     * 技能正文不放进工具结果，只进入已加载技能分区；工具结果只回确认或错误。未授权、不存在与预算不足都返回失败，
     * 不加载、不猜测。
     *
     * @param call       工具调用条目内容
     * @param invocation 工具真实执行结论
     * @param state      会话状态
     * @return 调整后的结论与要追加的技能条目
     */
    private SkillApplication applySkillLoad(EntryPayload.ToolCallRequest call, ToolInvocation invocation,
            SessionState state) {
        if (!SkillTools.LOAD.equals(call.toolName())) {
            return new SkillApplication(invocation, List.of());
        }
        String name = skillName(call.arguments());
        if (name == null || name.isBlank()) {
            kernel.telemetry().skillLoadRejected(runId, "");
            return new SkillApplication(ToolInvocation.failed("技能名不能为空白"), List.of());
        }
        Optional<io.github.ggbnffj.holdfast.internal.skill.SkillCatalog.Skill> found =
                kernel.skillCatalog().find(name);
        if (found.isEmpty()) {
            kernel.telemetry().skillLoadRejected(runId, name);
            return new SkillApplication(ToolInvocation.failed("没有这个技能：" + name), List.of());
        }
        if (!kernel.skillPolicy().authorized(name)) {
            kernel.telemetry().skillLoadRejected(runId, name);
            return new SkillApplication(ToolInvocation.failed("技能未授权加载：" + name), List.of());
        }
        io.github.ggbnffj.holdfast.internal.skill.SkillCatalog.Skill skill = found.get();
        if (loadedSkillNames(state.entries()).contains(name)) {
            Entry touch = state.propose(runId, OUTSIDE_TURNS,
                    new EntryPayload.SkillLoaded(skill.name(), skill.body(), skill.hash()));
            return new SkillApplication(ToolInvocation.succeeded("技能已经加载：" + name, false), List.of(touch));
        }
        int budget = ModelInputAssembler.LOADED_SKILLS_CHAR_BUDGET;
        int used = loadedSkillChars(state.entries());
        List<String> unloaded = new ArrayList<>();
        for (String loadedName : loadedSkillNames(state.entries())) {
            if (used + skill.body().length() <= budget) {
                break;
            }
            if (kernel.skillPolicy().required().contains(loadedName)) {
                continue;
            }
            io.github.ggbnffj.holdfast.internal.skill.SkillCatalog.Skill loadedSkill =
                    kernel.skillCatalog().find(loadedName).orElse(null);
            used -= loadedSkill == null ? 0 : loadedSkill.body().length();
            unloaded.add(loadedName);
        }
        if (used + skill.body().length() > budget) {
            kernel.telemetry().skillLoadRejected(runId, name);
            return new SkillApplication(ToolInvocation.failed("已加载技能分区预算不足：" + name), List.of());
        }
        List<Entry> writes = new ArrayList<>(unloaded.size() + 1);
        for (String loadedName : unloaded) {
            writes.add(state.propose(runId, OUTSIDE_TURNS,
                    new EntryPayload.SkillUnloaded(loadedName, SkillTools.UNLOAD_BUDGET)));
        }
        writes.add(state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.SkillLoaded(skill.name(), skill.body(), skill.hash())));
        return new SkillApplication(ToolInvocation.succeeded("已加载技能：" + name, false), writes, unloaded);
    }

    /**
     * 已加载技能正文占用的字符数。
     *
     * @param entries 条目
     * @return 字符数
     */
    private static int loadedSkillChars(List<Entry> entries) {
        Map<String, String> bodies = new LinkedHashMap<>();
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.SkillLoaded loaded) {
                bodies.put(loaded.name(), loaded.body());
            } else if (entry.payload() instanceof EntryPayload.SkillUnloaded dropped) {
                bodies.remove(dropped.name());
            }
        }
        int chars = 0;
        for (String body : bodies.values()) {
            chars += body.length();
        }
        return chars;
    }

    /**
     * 从工具参数里取技能名。
     *
     * @param arguments 参数 JSON
     * @return 技能名，解析失败时为空
     */
    private String skillName(String arguments) {
        if (kernel.jsonCodec() == null) {
            return null;
        }
        try {
            Object decoded = kernel.jsonCodec().decode(arguments, Map.class);
            if (decoded instanceof Map<?, ?> values && values.get("name") instanceof String name) {
                return name;
            }
        } catch (RuntimeException ignored) {
            return null;
        }
        return null;
    }

    /**
     * 并发许可是否交给了遗留工具，由工具退出时的回调归还。
     *
     * @return 已经交给遗留工具时为 true
     */
    boolean permitDeferred() {
        return permitDeferred;
    }

    /**
     * 以后继运行的身份从原边界继续：启动提交里写运行开始、补写对账裁决条目，并按裁决注入人工结论或重新执行原调用。
     *
     * 成功与失败不再执行原调用，人工结论作为工具结果进入后继运行的条目流；重试沿用原调用的调用标识，
     * 工具上下文里的运行标识是后继运行、幂等键指回原运行的那次调用，写调用重试仍要先过审批策略。
     * 原运行保持 FAILED 终态，条目、台账与状态都不改写。
     *
     * @param queued 获权后复核到的排队中的后继运行记录
     * @param token  获取执行权时写入的令牌
     * @param stored 获权时读到的条目
     */
    private void runSuccessor(RunRecord queued, HolderToken token, List<Entry> stored) {
        Run run = Run.acquire(queued);
        SessionState state = SessionState.load(sessionId, stored);
        AgentDefinition definition = kernel.definition(queued.configHash());
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(),
                reason -> cancellation.cancel(reason, kernel.clock().now()), kernel.commitObserver());
        if (!requirePinned(queued.configHash(), definition)) {
            settle(run, state, holder, FinishCause.RECOVERY_FAILED, "");
            return;
        }
        ModelInputAssembler assembler = pinned.assembler(definition);
        RunBudget budget = RunBudget.restore(queued, definition, state.entries());
        RunId originalRunId = queued.resumeFromRunId();
        List<ReconciliationRecord> decisions = kernel.store().reconciliations(originalRunId);
        if (decisions.isEmpty()) {
            LOGGER.warn("{}：原运行 {}", RECONCILIATION_ABSENT, originalRunId.value());
            settle(run, state, holder, FinishCause.RECOVERY_FAILED, "");
            return;
        }
        ReconciliationRecord decision = decisions.get(0);
        EntryPayload.ToolCallRequest call = callEntry(stored, originalRunId, decision.callId());

        List<ExecutionStore.Write> opening = new ArrayList<>(7);
        if (!state.sessionCreated()) {
            opening.add(new ExecutionStore.AppendEntry(state.propose(runId, OUTSIDE_TURNS,
                    new EntryPayload.SessionCreated(agentKey()))));
        }
        List<Entry> requiredSkills = requiredSkillEntries(state);
        for (Entry skill : requiredSkills) {
            opening.add(new ExecutionStore.AppendEntry(skill));
        }
        Entry started = state.propose(runId, OUTSIDE_TURNS, new EntryPayload.RunStarted(queued.configHash()));
        opening.add(new ExecutionStore.AppendEntry(started));
        opening.add(new ExecutionStore.AppendEntry(state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.ReconciliationDecided(decision.callId(), decision.decision(),
                        decision.decidedBy(), decision.reason(), decision.decidedAt(), originalRunId))));
        EntryPayload.ToolCallRequest retry = null;
        if (decision.decision().injectsResult()) {
            String content = (decision.decision() == ReconciliationDecision.SUCCEEDED
                    ? RECONCILED_SUCCEEDED_RESULT : RECONCILED_FAILED_RESULT) + decision.reason();
            ToolStatus status = decision.decision() == ReconciliationDecision.SUCCEEDED
                    ? ToolStatus.SUCCEEDED : ToolStatus.FAILED;
            opening.add(new ExecutionStore.AppendEntry(state.propose(runId, FIRST_TURN,
                    new EntryPayload.ToolResult(decision.callId(), status, content, false))));
        } else {
            retry = retryCallOf(call, decision, originalRunId);
            opening.add(new ExecutionStore.AppendEntry(state.propose(runId, FIRST_TURN, retry)));
            boolean replaySafe = kernel.tools().replaySafeOf(retry.toolName()).orElse(false);
            opening.add(new ExecutionStore.AppendToolLedger(new ToolLedgerRecord(runId, retry.callId(),
                    retry.toolName(), retry.riskLevel(), replaySafe, ToolLedgerStatus.PENDING,
                    new ToolIdempotencyKey(runId, retry.callId()), 0L)));
        }
        opening.add(new ExecutionStore.UpdateRun(run.record()));
        if (!holder.commit(opening)) {
            lost();
            return;
        }
        state.confirm();
        notifySkills(requiredSkills);
        signals.publish(new AgentEvent.RunStarted(sessionId, started.seq(), runId));
        kernel.telemetry().reconciliationDecided(originalRunId, decision.decision(), runId);

        if (retry != null && !retrySuccessorCall(retry, originalRunId, definition, state, holder)) {
            return;
        }
        loop(run, state, holder, definition, assembler, budget, FIRST_TURN, false);
    }

    /**
     * 一次调用在工具上下文里的幂等键：后继运行重试原对账调用时指回原运行的那次调用，保证工具幂等键不变；
     * 其余调用都用当前运行。运行标识本身仍是后继运行，台账与条目归后继运行，不伪装成原运行。
     *
     * @param run    当前运行
     * @param callId 调用标识
     * @return 工具幂等键
     */
    private ToolIdempotencyKey idempotencyKeyFor(Run run, String callId) {
        RunId resumeFrom = run.record().resumeFromRunId();
        if (resumeFrom == null) {
            return new ToolIdempotencyKey(runId, callId);
        }
        boolean reconciled = kernel.store().reconciliations(resumeFrom).stream()
                .anyMatch(decision -> decision.callId().equals(callId));
        return reconciled ? new ToolIdempotencyKey(resumeFrom, callId) : new ToolIdempotencyKey(runId, callId);
    }

    /**
     * 由原调用条目与对账记录组重试用的调用条目；原调用条目缺失时按对账记录补一个。
     *
     * @param call         原调用条目，可空
     * @param decision     对账记录
     * @param originalRunId 原运行标识
     * @return 重试用的调用条目内容
     */
    private EntryPayload.ToolCallRequest retryCallOf(EntryPayload.ToolCallRequest call, ReconciliationRecord decision,
            RunId originalRunId) {
        if (call != null) {
            return call;
        }
        RiskLevel risk = kernel.store().toolCalls(originalRunId).stream()
                .filter(ledger -> ledger.callId().equals(decision.callId()))
                .map(ToolLedgerRecord::riskLevel)
                .findFirst().orElse(RiskLevel.WRITE);
        return new EntryPayload.ToolCallRequest(decision.callId(), decision.toolName(), decision.parameters(), risk);
    }

    /**
     * 重试一次对账裁决为「重试」的写调用：先过审批策略，再放行与执行，结果与台账结束同一次提交。
     *
     * 工具上下文里的运行标识是后继运行，台账与结果都归它；幂等键显式指回原运行的那次调用，
     * 所以工具收到的去重键与原来相同，又不会把结果错记到已失败的原运行上。
     * 批准不等于执行，写调用仍要先完成放行提交。
     *
     * @param call         调用条目内容
     * @param originalRunId 原运行标识，工具幂等键沿用它
     * @param definition   运行钉住的智能体定义
     * @param state        会话状态
     * @param holder       持有者
     * @return 继续主循环时为 true；已经挂起、结束或失去执行权时为 false
     */
    private boolean retrySuccessorCall(EntryPayload.ToolCallRequest call, RunId originalRunId,
            AgentDefinition definition, SessionState state, Holder holder) {
        ToolContext context = new ToolContext(callerRef, definition.key(), runId, call.callId(),
                new ToolIdempotencyKey(originalRunId, call.callId()), cancellation);
        ToolCatalog.ToolCallPlan plan = kernel.tools().prepare(context, call.toolName(), call.arguments(),
                kernel.effectiveToolNames(definition), false);
        ApprovalGate gate = approvalGate(call, state, holder, FIRST_TURN, plan, 0);
        if (gate.state() == ApprovalGate.State.SUSPENDED || gate.state() == ApprovalGate.State.LOST) {
            return false;
        }
        if (gate.state() == ApprovalGate.State.REJECTED) {
            return true;
        }
        signals.publish(new AgentEvent.ToolStarted(sessionId, OUTSIDE_TURNS, runId, call.callId(), call.toolName(),
                ToolStatus.RUNNING));
        ToolInvocation invocation;
        long durationMillis = 0L;
        ToolIdempotencyKey ledgerKey = new ToolIdempotencyKey(runId, call.callId());
        if (plan.rejection().isPresent()) {
            invocation = plan.rejection().get();
        } else {
            if (plan.requiresPermit() && !holder.commit(List.of(new ExecutionStore.PermitToolLedger(ledgerKey)))) {
                lost();
                return false;
            }
            if (rightLost()) {
                stopAfterLost();
                return false;
            }
            RunRecord current = kernel.store().run(runId).orElse(null);
            if (current == null) {
                lost();
                return false;
            }
            if (signals.shutdownRequested()) {
                settleShutdown(Run.restore(current), holder, null, 0L);
                return false;
            }
            if (cancelled()) {
                settleCancelled(Run.restore(current), state, holder, FIRST_TURN, List.of(), 0, null, 0L);
                return false;
            }
            long started = kernel.clock().nanoTime();
            ToolExecution execution = kernel.tools().execute(plan, cancellation);
            durationMillis = elapsedMillis(started);
            if (execution.cancelled()) {
                settleCancelled(Run.restore(current), state, holder, FIRST_TURN, List.of(), 0, execution,
                        durationMillis);
                return false;
            }
            invocation = execution.invocation();
        }
        Entry result = state.propose(runId, FIRST_TURN, new EntryPayload.ToolResult(call.callId(),
                invocation.status(), invocation.content(), invocation.truncated(), 0, invocation.blobRef()));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(result),
                new ExecutionStore.FinishToolLedger(ledgerKey, durationMillis)))) {
            lost();
            return false;
        }
        state.confirm();
        signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, call.callId(), call.toolName(),
                invocation.status()));
        kernel.telemetry().toolCall(runId, call.toolName(), invocation.status(), durationMillis);
        return true;
    }

    /**
     * 从条目里找原运行的一次工具调用条目。
     *
     * @param stored 会话条目
     * @param runId  原运行标识
     * @param callId 调用标识
     * @return 调用条目内容，没有时为空
     */
    private static EntryPayload.ToolCallRequest callEntry(List<Entry> stored, RunId runId, String callId) {
        for (Entry entry : stored) {
            if (entry.runId().equals(runId) && entry.payload() instanceof EntryPayload.ToolCallRequest call
                    && call.callId().equals(callId)) {
                return call;
            }
        }
        return null;
    }

    /**
     * 按运行钉住的配置快照解析模型渠道，并预检定义引用的全部渠道都能还原；还原不了时记一条带固定原因的告警。
     * 调用方以恢复失败结束运行：不发起任何外部模型调用，也不改用当前实例的默认值。
     *
     * @param hash       运行钉住的配置快照哈希
     * @param definition 运行钉住的智能体定义
     * @return 可以继续执行时为 true；钉住的配置无法还原时为 false
     */
    private boolean requirePinned(ConfigSnapshotHash hash, AgentDefinition definition) {
        try {
            pinned = kernel.pinnedChannels(hash);
            pinned.requireRestorable(definition);
            return true;
        } catch (PinnedConfigException exception) {
            LOGGER.warn(RECOVERY_FAILED_LOG, exception.getMessage());
            return false;
        } catch (RuntimeException exception) {
            LOGGER.error(PINNED_UNRESOLVED, exception);
            return false;
        }
    }

    /**
     * 以持有者的身份走完一问一答。
     *
     * @param queued 获权后复核到的排队中的运行记录
     * @param token  获取执行权时写入的令牌
     * @param stored 获权时读到的条目
     */
    private void run(RunRecord queued, HolderToken token, List<Entry> stored) {
        Run run = Run.acquire(queued);
        SessionState state = SessionState.load(sessionId, stored);
        AgentDefinition definition = kernel.definition(queued.configHash());
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(),
                reason -> cancellation.cancel(reason, kernel.clock().now()), kernel.commitObserver());
        if (!requirePinned(queued.configHash(), definition)) {
            settle(run, state, holder, FinishCause.RECOVERY_FAILED, "");
            return;
        }

        List<ExecutionStore.Write> opening = new ArrayList<>(OPENING_CAPACITY);
        if (!state.sessionCreated()) {
            opening.add(new ExecutionStore.AppendEntry(state.propose(runId, OUTSIDE_TURNS,
                    new EntryPayload.SessionCreated(agentKey()))));
        }
        if (signals.routeDecision() != null) {
            opening.add(new ExecutionStore.AppendEntry(routeEntry(state)));
        }
        List<Entry> requiredSkills = requiredSkillEntries(state);
        for (Entry skill : requiredSkills) {
            opening.add(new ExecutionStore.AppendEntry(skill));
        }
        Entry started = state.propose(runId, OUTSIDE_TURNS, new EntryPayload.RunStarted(queued.configHash()));
        opening.add(new ExecutionStore.AppendEntry(started));
        opening.add(new ExecutionStore.AppendEntry(
                state.propose(runId, FIRST_TURN, new EntryPayload.UserMessage(queued.input()))));
        opening.add(new ExecutionStore.UpdateRun(run.record()));
        if (!holder.commit(opening)) {
            lost();
            return;
        }
        state.confirm();
        notifySkills(requiredSkills);
        signals.publish(new AgentEvent.RunStarted(sessionId, started.seq(), runId));

        if (definition.mode() == OrchestrationMode.CHAINED) {
            ChainedPlan plan;
            try {
                plan = kernel.chainedPlan(definition);
            } catch (RuntimeException exception) {
                LOGGER.warn("{}：{}", GATE_INVALID, String.valueOf(exception.getMessage()));
                settle(run, state, holder, FinishCause.CALL_FAILED, "");
                return;
            }
            runChained(run, state, holder, definition, plan, ChainedCursor.initial(plan), FIRST_TURN, false);
            return;
        }
        if (definition.mode() == OrchestrationMode.DAG) {
            DagPlan dagPlan;
            try {
                dagPlan = kernel.dagPlan(definition);
            } catch (RuntimeException exception) {
                LOGGER.warn("{}：{}", GATE_INVALID, String.valueOf(exception.getMessage()));
                settle(run, state, holder, FinishCause.CALL_FAILED, "");
                return;
            }
            runDag(run, state, holder, definition, dagPlan, DagCursor.initial(dagPlan));
            return;
        }
        int contextWindow = pinned.contextWindow(definition.modelChannel());
        ModelInputAssembler assembler = pinned.assembler(definition);
        RunBudget budget = RunBudget.restore(queued, definition, state.entries());
        loop(run, state, holder, definition, assembler, budget, FIRST_TURN, false);
    }

    /**
     * DAG 薄调度层：按依赖派发节点，只读分支并行，写节点串行并复用审批与台账。
     *
     * 只读节点在工作线程上执行，工作线程不碰会话状态与持有者；结果回到调度线程后由唯一持有者提交。
     * 写节点先过审批闸，需要确认时整个运行挂起并释放在途只读节点的宽限；节点结果写 node.finished 条目，
     * 检查点游标随提交推进。取消停止派发、中断在途节点并补齐未完成节点的取消结果。
     *
     * @param run        运行中的运行
     * @param state      会话状态
     * @param holder     持有者
     * @param definition 运行钉住的智能体定义
     * @param plan       编译后的 DAG 计划
     * @param cursor     从条目或初始状态重建的检查点游标
     */
    private void runDag(Run run, SessionState state, Holder holder, AgentDefinition definition, DagPlan plan,
            DagCursor cursor) {
        if (!closeUnknownWriteNodes(state, holder, plan, cursor)) {
            return;
        }
        RunBudget budget = RunBudget.restore(run.record(), definition, state.entries());
        DagBudgetLedger ledger = kernel.dagNodeBudgetEnabled()
                ? new DagBudgetLedger(definition, run.record(), plan, state.entries()) : null;
        ExecutorCompletionService<DagNodeResult> completion =
                new ExecutorCompletionService<>(kernel.toolBatchExecutor());
        Map<String, DagFlight> flights = new LinkedHashMap<>();
        Map<Future<DagNodeResult>, String> flightIds = new LinkedHashMap<>();
        while (true) {
            if (rightLost()) {
                stopAfterLost();
                return;
            }
            if (signals.shutdownRequested()) {
                cancelDagFlights(flights);
                settleShutdown(run, holder, null, 0L);
                return;
            }
            if (cancelled()) {
                cancelDagFlights(flights);
                settleCancelledDag(run, state, holder, plan, cursor);
                return;
            }
            List<ExecutionPlan.NodePlan> ready = readyDagNodes(plan, cursor, flights.keySet());
            if (ready.isEmpty()) {
                if (cursor.allTerminal()) {
                    finishDag(run, state, holder, plan, cursor, budget, ledger);
                    return;
                }
                if (flights.isEmpty()) {
                    LOGGER.warn(DAG_DEADLOCK);
                    settle(run, state, holder, FinishCause.CALL_FAILED, "");
                    return;
                }
                DagNodeResult result = takeDagResult(completion, flights, flightIds, DAG_POLL_MILLIS);
                if (result != null) {
                    run = applyDagResult(run, state, holder, plan, cursor, result, ledger);
                    if (run == null) {
                        return;
                    }
                }
                continue;
            }
            ExecutionPlan.NodePlan write = firstDagWriteNode(ready);
            if (!flights.isEmpty()) {
                if (write == null) {
                    DagNodeResult result = takeDagResult(completion, flights, flightIds, DAG_POLL_MILLIS);
                    if (result != null) {
                        run = applyDagResult(run, state, holder, plan, cursor, result, ledger);
                        if (run == null) {
                            return;
                        }
                    }
                    continue;
                }
                DagDrain drained = drainDagFlights(run, state, holder, plan, cursor, flights, flightIds, completion,
                        ledger);
                if (drained.lost()) {
                    return;
                }
                run = drained.run();
                continue;
            }
            if (write != null) {
                DagBudgetLedger.Breach breach = checkDagBudget(ledger, budget, write, run);
                if (breach != null) {
                    reportDagBudget(breach);
                    settle(run, state, holder, FinishCause.BUDGET_EXHAUSTED, "");
                    return;
                }
                DagWritten written = executeDagWriteNode(run, state, holder, definition, plan, write, cursor, budget,
                        ledger);
                if (written.lost() || written.settled()) {
                    return;
                }
                run = written.run();
                continue;
            }
            DagBudgetLedger.Breach breach = checkDagBudget(ledger, budget, ready.get(0), run);
            if (breach != null) {
                reportDagBudget(breach);
                settle(run, state, holder, FinishCause.BUDGET_EXHAUSTED, "");
                return;
            }
            if (!dispatchDagReadOnly(run, state, holder, definition, plan, cursor, ready, flights, flightIds,
                    completion, budget, ledger)) {
                return;
            }
        }
    }

    /**
     * DAG 派发前的预算检查：开启节点预算时由共享账本按节点与 Run 剩余中更严格者判定，
     * 关闭时沿用按 Run 计的既有预算闸，保证默认行为不变。
     *
     * @param ledger 节点预算账本，关闭时为空
     * @param budget 按 Run 计的预算记账
     * @param node   即将派发或重试的节点
     * @param run    当前运行
     * @return 阻止派发的预算耗尽结果，可以派发时为空
     */
    private DagBudgetLedger.Breach checkDagBudget(DagBudgetLedger ledger, RunBudget budget,
            ExecutionPlan.NodePlan node, Run run) {
        Instant now = kernel.clock().now();
        if (ledger != null) {
            return ledger.checkStart(node, run.record(), now);
        }
        RunBudget.Breach breach = budget.gate(run.record().turnCount(), run.record().usage(), now);
        return breach == null ? null
                : new DagBudgetLedger.Breach(BudgetScope.RUN, breach.gate(), breach.used(), breach.limit(), null);
    }

    /**
     * 上报 DAG 预算耗尽：节点预算与 Run 预算分开遥测，闸门与作用域保持低基数，节点标识只进入日志。
     *
     * @param breach 预算耗尽结果
     */
    private void reportDagBudget(DagBudgetLedger.Breach breach) {
        if (breach.scope() == BudgetScope.NODE) {
            kernel.telemetry().nodeBudgetExhausted(runId, breach.nodeId(), breach.gate(), breach.used(),
                    breach.limit());
            return;
        }
        kernel.telemetry().budgetExhausted(runId, breach.gate(), breach.used(), breach.limit());
    }

    /**
     * 接管后收口「写节点已经开始但没有结束」的尝试：写节点最多执行一次，不再重跑，
     * 补一条失败结果供下游按失败输入收尾，同时结束它留下的未结台账行。
     *
     * @param state  会话状态
     * @param holder 持有者
     * @param plan   DAG 计划
     * @param cursor 检查点游标
     * @return 提交成功或没有需要收口的节点时为 true
     */
    private boolean closeUnknownWriteNodes(SessionState state, Holder holder, DagPlan plan, DagCursor cursor) {
        for (String nodeId : plan.ids()) {
            ExecutionPlan.NodePlan node = plan.node(nodeId);
            DagCursor.NodeProgress progress = cursor.progress(nodeId);
            if (!node.write() || !progress.started() || progress.status() != null) {
                continue;
            }
            Entry finished = state.propose(runId, OUTSIDE_TURNS, nodeId,
                    new EntryPayload.NodeFinished(nodeId, ToolStatus.FAILED, node.outputKey(), DAG_OUTPUT_REF + nodeId,
                            "", Usage.NONE, DAG_UNKNOWN_WRITE, kernel.clock().now()));
            List<ExecutionStore.Write> writes = new ArrayList<>(2);
            writes.add(new ExecutionStore.AppendEntry(finished));
            addOpenLedgerFinishes(writes, nodeId);
            if (!holder.commit(writes)) {
                lost();
                return false;
            }
            state.confirm();
            cursor.recordFinished(nodeId, ToolStatus.FAILED, "", Usage.NONE, DAG_UNKNOWN_WRITE, false);
            kernel.telemetry().nodeFinished(runId, nodeId, ToolStatus.FAILED, Usage.NONE, DAG_UNKNOWN_WRITE);
        }
        return true;
    }

    /**
     * 就绪节点：待执行、不在途，且全部前驱已经有终态。
     *
     * @param plan      DAG 计划
     * @param cursor    检查点游标
     * @param inFlight  在途节点标识
     * @return 就绪节点，按计划顺序
     */
    private static List<ExecutionPlan.NodePlan> readyDagNodes(DagPlan plan, DagCursor cursor, Set<String> inFlight) {
        List<ExecutionPlan.NodePlan> ready = new ArrayList<>();
        for (String nodeId : cursor.frontier()) {
            if (!inFlight.contains(nodeId)) {
                ready.add(plan.node(nodeId));
            }
        }
        return ready;
    }

    /**
     * 就绪节点里的第一个写节点；没有写节点时为空。
     *
     * @param ready 就绪节点
     * @return 写节点，没有时为空
     */
    private static ExecutionPlan.NodePlan firstDagWriteNode(List<ExecutionPlan.NodePlan> ready) {
        for (ExecutionPlan.NodePlan node : ready) {
            if (node.write()) {
                return node;
            }
        }
        return null;
    }

    /**
     * DAG 只读节点的并行上限：取智能体配置、全局工具批次上限与全局 DAG 并行上限三者里最小的一个。
     *
     * @param definition 运行钉住的智能体定义
     * @return 并行上限
     */
    private int dagParallelism(AgentDefinition definition) {
        return Math.min(definition.parallelism(), Math.min(kernel.toolParallelism(), kernel.dagParallelism()));
    }

    /**
     * DAG 工具节点的预算签名：节点标识与工具名，满足预算记账的重复调用判断。
     *
     * @param node 节点计划
     * @return 签名
     */
    private static String dagCallSignature(ExecutionPlan.NodePlan node) {
        return node.id() + "\u0000" + node.reference();
    }

    /**
     * 派发一批只读节点：每个节点先写 node.started 条目，再交给工具批次线程执行。
     *
     * @param run        运行中的运行
     * @param state      会话状态
     * @param holder     持有者
     * @param definition 运行钉住的智能体定义
     * @param plan       DAG 计划
     * @param cursor     检查点游标
     * @param ready      就绪节点
     * @param flights    在途节点
     * @param flightIds  任务到节点标识的映射
     * @param completion 完成队列
     * @param budget     预算记账
     * @param ledger     节点预算共享账本，关闭时为空
     * @return 提交成功且继续调度时为 true；失去执行权或预算耗尽时为 false
     */
    private boolean dispatchDagReadOnly(Run run, SessionState state, Holder holder, AgentDefinition definition,
            DagPlan plan, DagCursor cursor, List<ExecutionPlan.NodePlan> ready, Map<String, DagFlight> flights,
            Map<Future<DagNodeResult>, String> flightIds, ExecutorCompletionService<DagNodeResult> completion,
            RunBudget budget, DagBudgetLedger ledger) {
        int limit = dagParallelism(definition);
        int dispatched = 0;
        for (ExecutionPlan.NodePlan node : ready) {
            if (node.write() || flights.size() >= limit) {
                continue;
            }
            DagBudgetLedger.Breach breach = checkDagBudget(ledger, budget, node, run);
            if (breach != null) {
                if (ledger == null || flights.isEmpty()) {
                    reportDagBudget(breach);
                    settle(run, state, holder, FinishCause.BUDGET_EXHAUSTED, "");
                    return false;
                }
                // 开启节点预算时已有在途节点先让它们结算，下一轮在顶层闸重新判定并收尾，避免丢弃已允许的节点结果。
                break;
            }
            Map<String, String> inputs = dagInputs(plan, cursor, node, run.record().input());
            DagNodeCancellation token = new DagNodeCancellation(cancellation);
            DagPrepared prepared = prepareDagReadOnly(node, definition, inputs, run.record().input(), token);
            if (prepared.failure() != null) {
                if (!commitDagFailure(state, holder, cursor, node, prepared.failure(), run, ledger)) {
                    return false;
                }
                dispatched++;
                continue;
            }
            if (ledger != null) {
                ledger.startAttempt(node, run.record(), kernel.clock().now(), true);
            } else if (node.type() == DagDefinition.NodeType.TOOL) {
                budget.recordDagToolCall(dagCallSignature(node));
            }
            Entry started = state.propose(runId, OUTSIDE_TURNS, node.id(),
                    new EntryPayload.NodeStarted(node.id(), node.inputs(), kernel.clock().now()));
            if (!holder.commit(List.of(new ExecutionStore.AppendEntry(started)))) {
                lost();
                return false;
            }
            state.confirm();
            cursor.recordStarted(node.id());
            kernel.telemetry().nodeStarted(runId, node.id());
            Future<DagNodeResult> future = completion.submit(prepared.worker());
            flights.put(node.id(), new DagFlight(future, token));
            flightIds.put(future, node.id());
            dispatched++;
        }
        if (dispatched > 0) {
            kernel.telemetry().nodeBatch(runId, dispatched, limit, 0);
        }
        return true;
    }

    /**
     * 准备一个只读节点的执行：工具节点过工具管线，模型节点装配请求，规则节点取命名谓词。
     * 准备阶段不碰工作线程，也不写存储；需要拒绝时返回可读的失败说明。
     *
     * @param node       节点计划
     * @param definition 运行钉住的智能体定义
     * @param inputs     已解析的输入
     * @param goal       运行输入
     * @param token      这个节点的取消令牌
     * @return 准备好的执行或失败说明
     */
    private DagPrepared prepareDagReadOnly(ExecutionPlan.NodePlan node, AgentDefinition definition,
            Map<String, String> inputs, String goal, DagNodeCancellation token) {
        if (node.type() == DagDefinition.NodeType.TOOL) {
            String arguments = dagArguments(node, inputs);
            if (arguments == null) {
                return new DagPrepared(null, DAG_ARGUMENTS_FAILED + node.id());
            }
            ToolContext context = new ToolContext(callerRef, definition.key(), runId, node.id(),
                    new ToolIdempotencyKey(runId, node.id()), token);
            ToolCatalog.ToolCallPlan plan = kernel.tools().prepare(context, node.reference(), arguments,
                    kernel.effectiveToolNames(definition), false);
            if (plan.rejection().isPresent()) {
                return new DagPrepared(null, plan.rejection().get().content());
            }
            if (plan.requiresPermit()) {
                return new DagPrepared(null, DAG_ARGUMENTS_FAILED + node.id());
            }
            return new DagPrepared(() -> runDagToolNode(node, plan, token), null);
        }
        if (node.type() == DagDefinition.NodeType.MODEL) {
            ModelPort port;
            try {
                port = pinned.model(node.reference());
            } catch (RuntimeException exception) {
                return new DagPrepared(null, DAG_MODEL_FAILED + exception.getMessage());
            }
            ModelRequest request = dagModelRequest(definition, inputs, goal);
            return new DagPrepared(() -> runDagModelNode(node, port, request, token), null);
        }
        Predicate<DagPredicateInput> predicate = kernel.predicate(node.reference());
        if (predicate == null) {
            return new DagPrepared(null, DAG_PREDICATE_UNKNOWN + node.reference());
        }
        DagPredicateInput input = new DagPredicateInput(node.id(), goal, inputs);
        return new DagPrepared(() -> runDagRuleNode(node, predicate, input), null);
    }

    /**
     * 按节点输入映射解析输入值：目标取运行输入，上游取节点输出；上游失败时给出可读的失败标记。
     *
     * @param plan   DAG 计划
     * @param cursor 检查点游标
     * @param node   节点计划
     * @param goal   运行输入
     * @return 来源到值的映射，按定义顺序
     */
    private static Map<String, String> dagInputs(DagPlan plan, DagCursor cursor, ExecutionPlan.NodePlan node,
            String goal) {
        Map<String, String> inputs = new LinkedHashMap<>();
        for (String source : node.inputs().keySet()) {
            String value;
            if (DAG_GOAL.equals(source)) {
                value = goal;
            } else {
                DagCursor.NodeProgress predecessor = cursor.progress(source);
                if (predecessor.status() == ToolStatus.SUCCEEDED) {
                    value = predecessor.output();
                } else {
                    value = DAG_ERROR_PREFIX + (predecessor.error().isBlank()
                            ? "上游节点没有成功" : predecessor.error());
                }
            }
            inputs.put(source, value);
        }
        return inputs;
    }

    /**
     * 把节点输入映射成工具参数 JSON 对象，参数名取输入映射的输出键。
     *
     * @param node   节点计划
     * @param inputs 已解析的输入
     * @return 参数 JSON，没有编解码器或编码失败时为空
     */
    private String dagArguments(ExecutionPlan.NodePlan node, Map<String, String> inputs) {
        JsonCodec codec = kernel.jsonCodec();
        if (codec == null) {
            return null;
        }
        Map<String, Object> arguments = new LinkedHashMap<>(node.inputs().size());
        for (Map.Entry<String, String> input : node.inputs().entrySet()) {
            arguments.put(input.getValue(), inputs.getOrDefault(input.getKey(), ""));
        }
        try {
            return codec.encode(arguments);
        } catch (RuntimeException exception) {
            LOGGER.warn("{}：{}", DAG_ARGUMENTS_FAILED, exception.getMessage());
            return null;
        }
    }

    /**
     * 装配模型节点的请求：系统指令沿用运行钉住的提示词，用户消息列出目标与已解析的输入。
     *
     * @param definition 运行钉住的智能体定义
     * @param inputs     已解析的输入
     * @param goal       运行目标
     * @return 模型请求
     */
    private static ModelRequest dagModelRequest(AgentDefinition definition, Map<String, String> inputs,
            String goal) {
        StringBuilder prompt = new StringBuilder();
        prompt.append(DAG_PROMPT_GOAL).append(goal).append('\n');
        for (Map.Entry<String, String> input : inputs.entrySet()) {
            prompt.append(DAG_PROMPT_INPUT).append(input.getKey()).append(DAG_PROMPT_SEPARATOR)
                    .append(input.getValue()).append('\n');
        }
        return new ModelRequest(definition.systemPrompt(), List.of(ModelMessage.user(prompt.toString())));
    }

    /**
     * 在工作线程上执行一个只读工具节点；结果回到调度线程才提交。
     *
     * @param node  节点计划
     * @param plan  准备好的工具调用
     * @param token 节点取消令牌
     * @return 节点结果
     */
    private DagNodeResult runDagToolNode(ExecutionPlan.NodePlan node, ToolCatalog.ToolCallPlan plan,
            DagNodeCancellation token) {
        long started = kernel.clock().nanoTime();
        try {
            ToolExecution execution = kernel.tools().execute(plan, token, node.timeout());
            long durationMillis = elapsedMillis(started);
            ToolInvocation invocation = execution.invocation();
            ToolStatus status = execution.cancelled() ? ToolStatus.CANCELLED : invocation.status();
            boolean succeeded = status == ToolStatus.SUCCEEDED;
            boolean retryable = status == ToolStatus.FAILED || status == ToolStatus.TIMEOUT;
            return new DagNodeResult(node.id(), status, succeeded ? invocation.content() : "",
                    Usage.NONE, succeeded ? "" : invocation.content(), durationMillis, retryable);
        } catch (RuntimeException exception) {
            return new DagNodeResult(node.id(), ToolStatus.FAILED, "", Usage.NONE,
                    DAG_TOOL_FAILED + exception.getMessage(), elapsedMillis(started), true);
        }
    }

    /**
     * 在工作线程上执行一个模型节点；请求已由调度线程装配好，用量随结果回到调度线程累加。
     *
     * @param node    节点计划
     * @param request 模型请求
     * @param token   节点取消令牌
     * @return 节点结果
     */
    private DagNodeResult runDagModelNode(ExecutionPlan.NodePlan node, ModelPort port, ModelRequest request,
            DagNodeCancellation token) {
        long started = kernel.clock().nanoTime();
        DagNodeObserver observer = new DagNodeObserver(token, dagModelLimits(node), kernel.clock(),
                monitor(node.reference()));
        TurnResult result = BlockingModelCall.call(port, request, observer);
        long durationMillis = elapsedMillis(started);
        if (result instanceof TurnResult.Replied replied) {
            return DagNodeResult.succeeded(node.id(), replied.text(), replied.usage(), durationMillis);
        }
        if (result instanceof TurnResult.Cancelled) {
            return new DagNodeResult(node.id(), ToolStatus.CANCELLED, "", Usage.NONE, CANCELLED_RESULT,
                    durationMillis, false);
        }
        TurnResult.Failed failed = (TurnResult.Failed) result;
        ToolStatus status = failed.category() == ModelErrorCategory.TIMEOUT
                ? ToolStatus.TIMEOUT : ToolStatus.FAILED;
        return new DagNodeResult(node.id(), status, "", Usage.NONE,
                DAG_MODEL_FAILED + failed.detail(), durationMillis, retryableModelError(failed.category()));
    }

    /**
     * 模型错误里哪些还值得按节点重试策略再试一次：限流、服务不可用、连接失败与超时；
     * 鉴权失败、参数错误、内容过滤、上下文超长与无法解析都不重试，直接进入节点终态。
     *
     * @param category 错误类别
     * @return 可以重试时为 true
     */
    private static boolean retryableModelError(ModelErrorCategory category) {
        return category == ModelErrorCategory.RATE_LIMITED
                || category == ModelErrorCategory.SERVICE_UNAVAILABLE
                || category == ModelErrorCategory.CONNECTION_FAILED
                || category == ModelErrorCategory.TIMEOUT;
    }

    /**
     * 模型节点的调用超时：节点声明了超时时取它与内核全局超时里更小的一个，首字与空闲也一并收紧，
     * 这样单节点超时不会被全局总超时淹没。
     *
     * @param node 节点计划
     * @return 这次模型调用的三种超时
     */
    private ModelCallLimits dagModelLimits(ExecutionPlan.NodePlan node) {
        ModelCallLimits base = kernel.modelCallLimits();
        if (node.timeout() == null) {
            return base;
        }
        Duration total = node.timeout();
        Duration first = total.compareTo(base.firstToken()) < 0 ? total : base.firstToken();
        Duration idle = total.compareTo(base.idle()) < 0 ? total : base.idle();
        return new ModelCallLimits(first, idle, total);
    }

    /**
     * 在工作线程上执行一个规则节点：宿主谓词是纯函数，true 与 false 写成输出，异常按节点失败处理。
     *
     * @param node      节点计划
     * @param predicate 宿主登记的谓词
     * @param input     谓词输入
     * @return 节点结果
     */
    private DagNodeResult runDagRuleNode(ExecutionPlan.NodePlan node, Predicate<DagPredicateInput> predicate,
            DagPredicateInput input) {
        long started = kernel.clock().nanoTime();
        try {
            return DagNodeResult.succeeded(node.id(), String.valueOf(predicate.test(input)), Usage.NONE,
                    elapsedMillis(started));
        } catch (RuntimeException exception) {
            return new DagNodeResult(node.id(), ToolStatus.FAILED, "", Usage.NONE,
                    DAG_RULE_FAILED + exception.getMessage(), elapsedMillis(started), true);
        }
    }

    /**
     * 提交一个在准备阶段就失败的节点：node.started 与 node.finished 同一次提交，表示已经开始且没有做成。
     *
     * @param state  会话状态
     * @param holder 持有者
     * @param cursor 检查点游标
     * @param node   节点计划
     * @param error  失败说明
     * @param run    当前运行
     * @param ledger 节点预算共享账本，关闭时为空
     * @return 提交成功时为 true
     */
    private boolean commitDagFailure(SessionState state, Holder holder, DagCursor cursor,
            ExecutionPlan.NodePlan node, String error, Run run, DagBudgetLedger ledger) {
        Entry started = state.propose(runId, OUTSIDE_TURNS, node.id(),
                new EntryPayload.NodeStarted(node.id(), node.inputs(), kernel.clock().now()));
        Entry finished = state.propose(runId, OUTSIDE_TURNS, node.id(),
                new EntryPayload.NodeFinished(node.id(), ToolStatus.FAILED, node.outputKey(),
                        DAG_OUTPUT_REF + node.id(), "", Usage.NONE, error, kernel.clock().now()));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(started),
                new ExecutionStore.AppendEntry(finished)))) {
            lost();
            return false;
        }
        state.confirm();
        cursor.recordStarted(node.id());
        cursor.recordFinished(node.id(), ToolStatus.FAILED, "", Usage.NONE, error, false);
        if (ledger != null) {
            Instant now = kernel.clock().now();
            ledger.startAttempt(node, run.record(), now, false);
            ledger.settle(node, Usage.NONE, run.record(), now);
        }
        kernel.telemetry().nodeStarted(runId, node.id());
        kernel.telemetry().nodeFinished(runId, node.id(), ToolStatus.FAILED, Usage.NONE, error);
        return true;
    }

    /**
     * 从完成队列取一个节点结果；在时限内没有完成时返回空，由调用方检查取消与停机。
     *
     * @param completion 完成队列
     * @param flights    在途节点
     * @param flightIds  任务到节点标识的映射
     * @param waitMillis 本次最长等待毫秒数
     * @return 节点结果，没有完成时为空
     */
    private static DagNodeResult takeDagResult(ExecutorCompletionService<DagNodeResult> completion,
            Map<String, DagFlight> flights, Map<Future<DagNodeResult>, String> flightIds, long waitMillis) {
        Future<DagNodeResult> done;
        try {
            done = completion.poll(waitMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(TOOL_BATCH_INTERRUPTED, exception);
        }
        if (done == null) {
            return null;
        }
        String nodeId = flightIds.remove(done);
        if (nodeId == null) {
            return null;
        }
        flights.remove(nodeId);
        try {
            return done.get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(TOOL_BATCH_INTERRUPTED, exception);
        } catch (ExecutionException exception) {
            Throwable cause = exception.getCause() == null ? exception : exception.getCause();
            return new DagNodeResult(nodeId, ToolStatus.FAILED, "", Usage.NONE,
                    DAG_RULE_FAILED + cause.getMessage(), 0L, true);
        }
    }

    /**
     * 写一条节点结束条目并把用量归集到运行：只读分支的结果由唯一持有者串行提交。
     *
     * @param run    运行中的运行
     * @param state  会话状态
     * @param holder 持有者
     * @param plan   DAG 计划
     * @param cursor 检查点游标
     * @param result 节点结果
     * @param ledger 节点预算共享账本，关闭时为空
     * @return 累计用量后的运行；失去执行权或预算耗尽收尾时为 null
     */
    private Run applyDagResult(Run run, SessionState state, Holder holder, DagPlan plan, DagCursor cursor,
            DagNodeResult result, DagBudgetLedger ledger) {
        ExecutionPlan.NodePlan node = plan.node(result.nodeId());
        if (cursor.terminal(result.nodeId())) {
            return run;
        }
        Entry finished = state.propose(runId, OUTSIDE_TURNS, node.id(),
                new EntryPayload.NodeFinished(node.id(), result.status(), node.outputKey(),
                        DAG_OUTPUT_REF + node.id(), result.output(), result.usage(), result.error(),
                        kernel.clock().now()));
        Run counted = run.recordTurn(result.usage());
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(finished),
                new ExecutionStore.UpdateRun(counted.record())))) {
            lost();
            return null;
        }
        state.confirm();
        cursor.recordFinished(node.id(), result.status(), result.output(), result.usage(), result.error(),
                result.retryable());
        kernel.telemetry().nodeFinished(runId, node.id(), result.status(), result.usage(), result.error());
        if (ledger != null) {
            DagBudgetLedger.Breach breach = ledger.settle(node, result.usage(), counted.record(),
                    kernel.clock().now());
            if (breach != null) {
                reportDagBudget(breach);
                settle(counted, state, holder, FinishCause.BUDGET_EXHAUSTED, "");
                return null;
            }
        }
        return counted;
    }

    /**
     * 在写节点之前把在途只读节点收完：宽限内完成的结果照常提交，超时仍未完成的取消并丢弃迟到结果，
     * 这些节点没有结束条目，恢复后会重新执行。
     *
     * @param run        运行中的运行
     * @param state      会话状态
     * @param holder     持有者
     * @param plan       DAG 计划
     * @param cursor     检查点游标
     * @param flights    在途节点
     * @param flightIds  任务到节点标识的映射
     * @param completion 完成队列
     * @param ledger     节点预算共享账本，关闭时为空
     * @return 收尾结果
     */
    private DagDrain drainDagFlights(Run run, SessionState state, Holder holder, DagPlan plan, DagCursor cursor,
            Map<String, DagFlight> flights, Map<Future<DagNodeResult>, String> flightIds,
            ExecutorCompletionService<DagNodeResult> completion, DagBudgetLedger ledger) {
        long deadline = System.nanoTime() + kernel.cancelGrace().toNanos();
        while (!flights.isEmpty() && System.nanoTime() < deadline) {
            DagNodeResult result = takeDagResult(completion, flights, flightIds, DAG_POLL_MILLIS);
            if (result == null) {
                continue;
            }
            run = applyDagResult(run, state, holder, plan, cursor, result, ledger);
            if (run == null) {
                return new DagDrain(null, true);
            }
        }
        if (!flights.isEmpty()) {
            int discarded = flights.size();
            if (ledger != null) {
                for (String nodeId : flights.keySet()) {
                    ledger.abandon(nodeId);
                }
            }
            cancelDagFlights(flights);
            flightIds.clear();
            kernel.telemetry().nodeBatch(runId, 0, kernel.toolParallelism(), discarded);
        }
        return new DagDrain(run, false);
    }

    /**
     * 取消全部在途只读节点；它们的迟到结果随后被丢弃。
     *
     * @param flights 在途节点
     */
    private static void cancelDagFlights(Map<String, DagFlight> flights) {
        for (DagFlight flight : flights.values()) {
            flight.token().cancel();
            flight.future().cancel(true);
        }
        flights.clear();
    }

    /**
     * 执行一个写节点：先过审批闸，再写 node.started、追加并放行台账，执行后同一次提交写 node.finished、
     * 结束台账与累计用量。审批需要确认时整个运行挂起，恢复后从同一个节点重新过闸，批准不会重复请求。
     *
     * @param run        运行中的运行
     * @param state      会话状态
     * @param holder     持有者
     * @param definition 运行钉住的智能体定义
     * @param plan       DAG 计划
     * @param node       写节点
     * @param cursor     检查点游标
     * @param budget     预算记账
     * @param ledger     节点预算共享账本，关闭时为空
     * @return 执行结果
     */
    private DagWritten executeDagWriteNode(Run run, SessionState state, Holder holder, AgentDefinition definition,
            DagPlan plan, ExecutionPlan.NodePlan node, DagCursor cursor, RunBudget budget,
            DagBudgetLedger ledger) {
        Map<String, String> inputs = dagInputs(plan, cursor, node, run.record().input());
        String arguments = dagArguments(node, inputs);
        if (arguments == null) {
            return commitDagFailure(state, holder, cursor, node, DAG_ARGUMENTS_FAILED + node.id(), run, ledger)
                    ? new DagWritten(run, false, false) : new DagWritten(null, true, false);
        }
        DagGate gate = dagApprovalGate(node, arguments, state, holder);
        if (gate.state() == DagGate.State.SUSPENDED) {
            return new DagWritten(null, false, true);
        }
        if (gate.state() == DagGate.State.LOST) {
            return new DagWritten(null, true, false);
        }
        if (gate.state() == DagGate.State.REJECTED || gate.state() == DagGate.State.EXPIRED) {
            boolean rejected = gate.state() == DagGate.State.REJECTED;
            if (ledger != null) {
                ledger.startAttempt(node, run.record(), kernel.clock().now(), false);
            }
            if (!commitDagRejected(state, holder, cursor, node, gate, rejected)) {
                return new DagWritten(null, true, false);
            }
            if (ledger != null) {
                ledger.settle(node, Usage.NONE, run.record(), kernel.clock().now());
            }
            return new DagWritten(run, false, false);
        }
        ToolContext context = new ToolContext(callerRef, definition.key(), runId, node.id(),
                new ToolIdempotencyKey(runId, node.id()), cancellation);
        ToolCatalog.ToolCallPlan callPlan = kernel.tools().prepare(context, node.reference(), arguments,
                kernel.effectiveToolNames(definition), false);
        if (callPlan.rejection().isPresent()) {
            return commitDagFailure(state, holder, cursor, node, callPlan.rejection().get().content(), run, ledger)
                    ? new DagWritten(run, false, false) : new DagWritten(null, true, false);
        }
        if (ledger != null) {
            ledger.startAttempt(node, run.record(), kernel.clock().now(), true);
        } else {
            budget.recordDagToolCall(dagCallSignature(node));
        }
        Entry started = state.propose(runId, OUTSIDE_TURNS, node.id(),
                new EntryPayload.NodeStarted(node.id(), node.inputs(), kernel.clock().now()));
        List<ExecutionStore.Write> startWrites = new ArrayList<>(3);
        startWrites.add(new ExecutionStore.AppendEntry(started));
        ToolIdempotencyKey ledgerKey = new ToolIdempotencyKey(runId, node.id());
        boolean ledgered = callPlan.requiresPermit();
        if (ledgered) {
            startWrites.add(new ExecutionStore.AppendToolLedger(new ToolLedgerRecord(runId, node.id(),
                    node.reference(), RiskLevel.WRITE, kernel.tools().replaySafeOf(node.reference()).orElse(false),
                    ToolLedgerStatus.PENDING, ledgerKey, 0L)));
            startWrites.add(new ExecutionStore.PermitToolLedger(ledgerKey));
        }
        if (!holder.commit(startWrites)) {
            lost();
            return new DagWritten(null, true, false);
        }
        state.confirm();
        cursor.recordStarted(node.id());
        kernel.telemetry().nodeStarted(runId, node.id());
        long startedNanos = kernel.clock().nanoTime();
        ToolExecution execution = kernel.tools().execute(callPlan, cancellation);
        long durationMillis = elapsedMillis(startedNanos);
        ToolInvocation invocation = execution.invocation();
        ToolStatus status = execution.cancelled() ? ToolStatus.CANCELLED : invocation.status();
        boolean succeeded = status == ToolStatus.SUCCEEDED;
        Entry finished = state.propose(runId, OUTSIDE_TURNS, node.id(),
                new EntryPayload.NodeFinished(node.id(), status, node.outputKey(), DAG_OUTPUT_REF + node.id(),
                        succeeded ? invocation.content() : "", Usage.NONE,
                        succeeded ? "" : invocation.content(), kernel.clock().now()));
        Run counted = run.recordTurn(Usage.NONE);
        List<ExecutionStore.Write> finishWrites = new ArrayList<>(3);
        finishWrites.add(new ExecutionStore.AppendEntry(finished));
        finishWrites.add(new ExecutionStore.UpdateRun(counted.record()));
        if (ledgered) {
            finishWrites.add(new ExecutionStore.FinishToolLedger(ledgerKey, durationMillis));
        }
        if (!holder.commit(finishWrites)) {
            lost();
            return new DagWritten(null, true, false);
        }
        state.confirm();
        cursor.recordFinished(node.id(), status, succeeded ? invocation.content() : "", Usage.NONE,
                succeeded ? "" : invocation.content(), false);
        kernel.telemetry().nodeFinished(runId, node.id(), status, Usage.NONE,
                succeeded ? "" : invocation.content());
        if (ledger != null) {
            DagBudgetLedger.Breach breach = ledger.settle(node, Usage.NONE, counted.record(),
                    kernel.clock().now());
            if (breach != null) {
                reportDagBudget(breach);
                settle(counted, state, holder, FinishCause.BUDGET_EXHAUSTED, "");
                return new DagWritten(null, false, true);
            }
        }
        return new DagWritten(counted, false, false);
    }

    /**
     * 写节点的审批闸：免确认直接放行；需要确认且还没有审批时挂起整个运行；
     * 已批准时补写决定条目；已拒绝或已过期时返回对应状态，由调用方写拒绝结果。
     *
     * @param node      写节点
     * @param arguments 调用参数 JSON
     * @param state     会话状态
     * @param holder    持有者
     * @return 审批闸结果
     */
    private DagGate dagApprovalGate(ExecutionPlan.NodePlan node, String arguments, SessionState state,
            Holder holder) {
        if (kernel.tools().approvalExemptOf(node.reference()).orElse(false)) {
            return DagGate.proceed();
        }
        ApprovalRequest request = kernel.approvals().describe(runId, node.id(), node.reference(), arguments,
                RiskLevel.WRITE, null, scopeRef, kernel.approvalTimeout());
        if (!kernel.approvals().requiresApproval(request)) {
            return DagGate.proceed();
        }
        ApprovalRecord approval = kernel.approvals().find(runId, node.id()).orElse(null);
        if (approval == null) {
            return suspendForApproval(holder, state, request, OUTSIDE_TURNS)
                    ? DagGate.suspended() : DagGate.lost();
        }
        ApprovalStatus status = ApprovalStatus.fromCode(approval.status());
        if (status == ApprovalStatus.PENDING) {
            status = expireIfDue(node.id(), approval);
            if (status == ApprovalStatus.PENDING) {
                return suspendForExistingApproval(holder, node.id(), approval.deadline())
                        ? DagGate.suspended() : DagGate.lost();
            }
            approval = kernel.approvals().find(runId, node.id()).orElse(approval);
        }
        if (status == ApprovalStatus.APPROVED) {
            return writeDecidedEntry(holder, state, approval, OUTSIDE_TURNS)
                    ? DagGate.proceed() : DagGate.lost();
        }
        return status == ApprovalStatus.EXPIRED ? DagGate.expired(approval) : DagGate.rejected(approval);
    }

    /**
     * 写节点被审批拒绝或过期：补写审批决定条目与 node.started、node.finished，节点不执行。
     *
     * @param state    会话状态
     * @param holder   持有者
     * @param cursor   检查点游标
     * @param node     写节点
     * @param gate     审批闸结果
     * @param rejected 是拒绝而不是过期
     * @return 提交成功时为 true
     */
    private boolean commitDagRejected(SessionState state, Holder holder, DagCursor cursor,
            ExecutionPlan.NodePlan node, DagGate gate, boolean rejected) {
        List<ExecutionStore.Write> writes = new ArrayList<>(3);
        if (!hasDecidedEntry(state.entries(), node.id())) {
            writes.add(new ExecutionStore.AppendEntry(state.propose(runId, OUTSIDE_TURNS,
                    ApprovalService.decidedPayload(gate.approval()))));
        }
        writes.add(new ExecutionStore.AppendEntry(state.propose(runId, OUTSIDE_TURNS, node.id(),
                new EntryPayload.NodeStarted(node.id(), node.inputs(), kernel.clock().now()))));
        String error = rejected ? APPROVAL_REJECTED_RESULT + node.reference()
                : APPROVAL_EXPIRED_RESULT + node.reference();
        ToolStatus status = rejected ? ToolStatus.REJECTED : ToolStatus.TIMEOUT;
        writes.add(new ExecutionStore.AppendEntry(state.propose(runId, OUTSIDE_TURNS, node.id(),
                new EntryPayload.NodeFinished(node.id(), status, node.outputKey(), DAG_OUTPUT_REF + node.id(),
                        DAG_REJECTED_OUTPUT, Usage.NONE, error, kernel.clock().now()))));
        if (!holder.commit(writes)) {
            lost();
            return false;
        }
        state.confirm();
        cursor.recordStarted(node.id());
        cursor.recordFinished(node.id(), status, DAG_REJECTED_OUTPUT, Usage.NONE, error, false);
        kernel.telemetry().nodeStarted(runId, node.id());
        kernel.telemetry().nodeFinished(runId, node.id(), status, Usage.NONE, error);
        return true;
    }

    /**
     * 全部节点已有终态：由汇总节点（没有后继的节点）决定运行结果。汇总节点全成功即目标达成，
     * 否则按拒绝优先、其余调用失败收尾；分支失败只要被汇总节点消化，不影响整个运行。
     *
     * @param run    运行中的运行
     * @param state  会话状态
     * @param holder 持有者
     * @param plan   DAG 计划
     * @param cursor 检查点游标
     * @param budget 预算记账
     * @param ledger 节点预算共享账本，关闭时为空
     */
    private void finishDag(Run run, SessionState state, Holder holder, DagPlan plan, DagCursor cursor,
            RunBudget budget, DagBudgetLedger ledger) {
        Instant now = kernel.clock().now();
        DagBudgetLedger.Breach overrun;
        if (ledger != null) {
            overrun = ledger.overrun(run.record(), now);
        } else {
            RunBudget.Breach breach = budget.overrun(run.record().turnCount(), run.record().usage(), now);
            overrun = breach == null ? null
                    : new DagBudgetLedger.Breach(BudgetScope.RUN, breach.gate(), breach.used(), breach.limit(),
                            null);
        }
        if (overrun != null) {
            reportDagBudget(overrun);
            settle(run, state, holder, FinishCause.BUDGET_EXHAUSTED, "");
            return;
        }
        boolean allSucceeded = true;
        boolean rejected = false;
        String text = "";
        for (ExecutionPlan.NodePlan sink : plan.sinks()) {
            DagCursor.NodeProgress progress = cursor.progress(sink.id());
            if (progress.status() != ToolStatus.SUCCEEDED) {
                allSucceeded = false;
                rejected = rejected || progress.status() == ToolStatus.REJECTED;
            } else {
                text = progress.output();
            }
        }
        if (allSucceeded) {
            settle(run, state, holder, FinishCause.GOAL_REACHED, text);
            return;
        }
        settle(run, state, holder, rejected ? FinishCause.REJECTED : FinishCause.CALL_FAILED, "");
    }

    /**
     * DAG 取消收尾：不再派发新节点，给未完成节点补取消结果，结束未结台账，再写终态并释放执行权。
     * 在途节点的迟到结果因为不会再进入提交路径而丢弃。
     *
     * @param run    运行中的运行
     * @param state  会话状态
     * @param holder 持有者
     * @param plan   DAG 计划
     * @param cursor 检查点游标
     */
    private void settleCancelledDag(Run run, SessionState state, Holder holder, DagPlan plan, DagCursor cursor) {
        attempts.flush();
        long cleanupStartedNanos = kernel.clock().nanoTime();
        if (!outputStopped) {
            outputStopped = true;
            kernel.telemetry().outputStopped(runId, kernel.clock().now());
        }
        Run finishing = run.record().status() == RunStatus.FINISHING ? run : run.beginFinishing();
        kernel.telemetry().runFinishing(runId);
        if (!holder.commit(List.of(new ExecutionStore.UpdateRun(finishing.record())))) {
            lost();
            return;
        }
        signals.publish(new AgentEvent.RunFinishing(sessionId, runId, FinishCause.CANCELLED));
        List<ExecutionStore.Write> writes = new ArrayList<>();
        for (String nodeId : plan.ids()) {
            if (cursor.terminal(nodeId)) {
                continue;
            }
            ExecutionPlan.NodePlan node = plan.node(nodeId);
            writes.add(new ExecutionStore.AppendEntry(state.propose(runId, OUTSIDE_TURNS, nodeId,
                    new EntryPayload.NodeFinished(nodeId, ToolStatus.CANCELLED, node.outputKey(),
                            DAG_OUTPUT_REF + nodeId, "", Usage.NONE, DAG_CANCELLED_NODE,
                            kernel.clock().now()))));
            addOpenLedgerFinishes(writes, nodeId);
            cursor.recordFinished(nodeId, ToolStatus.CANCELLED, "", Usage.NONE, DAG_CANCELLED_NODE, false);
        }
        Run finished = finishing.settle(FinishCause.CANCELLED, kernel.clock().now());
        RunRecord record = finished.record();
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(record.status(), FinishCause.CANCELLED, record.usage()));
        writes.add(new ExecutionStore.AppendEntry(entry));
        writes.add(new ExecutionStore.UpdateRun(record));
        writes.add(new ExecutionStore.UpdateProgress(""));
        writes.add(new ExecutionStore.ReleaseExecutionRight());
        if (!holder.commit(writes)) {
            lost();
            return;
        }
        state.confirm();
        RunOutcome outcome = cancelledOutcome(record);
        signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
        signals.complete(outcome);
        long cleanupMillis = elapsedMillis(cleanupStartedNanos);
        kernel.telemetry().cleanupCompleted(runId, kernel.clock().now(), 0, cleanupMillis);
        kernel.telemetry().runFinished(runId, record.status(), FinishCause.CANCELLED, record.usage(),
                elapsedMillis(attemptStartedNanos));
        kernel.releaseRun(runId);
        kernel.relay(sessionId);
    }

    /**
     * 结束一个节点留下的未结台账行；没有台账行或已经结束时什么也不做。
     *
     * @param writes 提交的写入，按顺序追加到这里
     * @param callId 节点标识，同时是工具调用标识
     */
    private void addOpenLedgerFinishes(List<ExecutionStore.Write> writes, String callId) {
        for (ToolLedgerRecord ledger : kernel.store().toolCalls(runId)) {
            if (ledger.callId().equals(callId) && ledger.status() != ToolLedgerStatus.FINISHED) {
                writes.add(new ExecutionStore.FinishToolLedger(ledger.idempotencyKey(), 0L));
            }
        }
    }

    /**
     * 链式运行主循环：按阶段推进，每个阶段内是一段有界 ReAct，阶段之间由门槛或默认规则决定转移。
     *
     * 阶段开始与结束都写条目；已完成阶段不再执行；取消在阶段边界与阶段内安全点停止新工作；
     * 失去执行权、优雅停机与存储错误沿用一期路径。预算、压缩、无进展检查与工具/审批管线都复用 ReAct 的同一批方法。
     *
     * @param run            运行中的运行
     * @param state          会话状态
     * @param holder         持有者
     * @param definition     运行钉住的智能体定义
     * @param plan           编译后的链式计划
     * @param cursor         从条目或初始状态重建的游标
     * @param turnNo         下一个回合的序号
     * @param rejectedWrite  上一个工具回合是否有写调用被拒绝
     */
    private void runChained(Run run, SessionState state, Holder holder, AgentDefinition definition, ChainedPlan plan,
            ChainedCursor cursor, int turnNo, boolean rejectedWrite) {
        boolean stageRejectedWrite = rejectedWrite;
        boolean[] invalidStayUsed = new boolean[1];
        while (true) {
            if (rightLost()) {
                stopAfterLost();
                return;
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return;
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return;
            }
            if (cursor.finished()) {
                settle(run, state, holder, stageRejectedWrite ? FinishCause.REJECTED : FinishCause.GOAL_REACHED,
                        lastAssistantText);
                return;
            }
            ExecutionPlan.StagePlan stage = plan.stage(cursor.currentIndex());
            if (!cursor.started()) {
                Entry started = state.propose(runId, OUTSIDE_TURNS, stage.name(),
                        new EntryPayload.StageStarted(stage.name(), run.record().usage(), kernel.clock().now()));
                if (!holder.commit(List.of(new ExecutionStore.AppendEntry(started)))) {
                    lost();
                    return;
                }
                state.confirm();
                cursor = cursor.start(run.record().usage());
                invalidStayUsed[0] = false;
                kernel.telemetry().stageStarted(runId, stage.name());
            }

            StageOutcome outcome = runStage(run, state, holder, definition, plan, cursor, turnNo, stageRejectedWrite,
                    invalidStayUsed);
            run = outcome.run();
            turnNo = outcome.turnNo();
            stageRejectedWrite = outcome.rejectedWrite();
            if (outcome.settled()) {
                return;
            }
            StageGateDecision decision = outcome.decision();
            if (decision.decision() == StageGateDecision.Decision.STAY) {
                continue;
            }
            int target = resolveTarget(plan, cursor.currentIndex(), decision);
            Usage stageUsage = subtractUsage(run.record().usage(), cursor.stageStartUsage());
            String transition = target < 0 ? StageGateDecision.Decision.EXIT.name() : decision.decision().name();
            String nextStage = target < 0 ? null : plan.stage(target).name();
            if (!writeStageFinished(state, holder, stage, transition, decision.reason(), stageUsage, nextStage)) {
                return;
            }
            for (int skipped = cursor.currentIndex() + 1; skipped < target; skipped++) {
                ExecutionPlan.StagePlan skippedStage = plan.stage(skipped);
                if (!writeStageFinished(state, holder, skippedStage, StageGateDecision.Decision.SKIP.name(),
                        STAGE_SKIPPED, Usage.NONE, nextStage)) {
                    return;
                }
            }
            if (target < 0) {
                settle(run, state, holder,
                        stageRejectedWrite ? FinishCause.REJECTED : FinishCause.GOAL_REACHED, lastAssistantText);
                return;
            }
            cursor = cursor.advanceTo(target);
        }
    }

    /**
     * 执行当前阶段的一段有界 ReAct：模型回复或工具调用交替，直到阶段内的最终回复，再由门槛决定转移。
     *
     * @param run             运行中的运行
     * @param state           会话状态
     * @param holder          持有者
     * @param definition      运行钉住的智能体定义
     * @param plan            链式计划
     * @param cursor          当前阶段游标
     * @param turnNo          下一个回合的序号
     * @param rejectedWrite   进入阶段时上一个工具回合是否有写调用被拒绝
     * @param invalidStayUsed 本阶段是否已经因无效门槛输出停留过一次
     * @return 阶段结果
     */
    private StageOutcome runStage(Run run, SessionState state, Holder holder, AgentDefinition definition,
            ChainedPlan plan, ChainedCursor cursor, int turnNo, boolean rejectedWrite, boolean[] invalidStayUsed) {
        ExecutionPlan.StagePlan stage = plan.stage(cursor.currentIndex());
        AgentDefinition stageDefinition = stageDefinition(definition, stage);
        int contextWindow = pinned.contextWindow(stage.modelChannel());
        ModelInputAssembler assembler = pinned.assembler(stageDefinition);
        int triggerTokens = contextWindow - Math.max(MIN_BUDGET_TOKENS, contextWindow / RESERVE_DIVISOR);
        int retentionTokens = Math.max(MIN_BUDGET_TOKENS, triggerTokens / RETENTION_DIVISOR);
        RunBudget budget = RunBudget.restore(run.record(), stageDefinition, state.entries());
        boolean overflowRetried = false;
        boolean stageRejectedWrite = rejectedWrite;
        while (true) {
            if (rightLost()) {
                stopAfterLost();
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            ProgressPersistence progress = new ProgressPersistence(kernel.progressPersistInterval(),
                    ProgressPersistence.progressOnly(holder), kernel.clock()::nanoTime);
            RunAttemptRecorder.Attempt attempt = attempts.begin(stage.modelChannel(),
                    run.record().configHash().value(), kernel.skillHash());
            RunStreamObserver observer = new RunStreamObserver(signals, sessionId, runId, progress, cancellation,
                    monitor(stage.modelChannel()), attempt);
            TurnResult turn = kernel.strategy(OrchestrationMode.REACT)
                    .run(stageDefinition, sessionId, state.entries(), pinned.model(stage.modelChannel()), observer,
                            kernel.toolSpecs(stageDefinition), assembler);
            progress.stop();
            if (rightLost()) {
                stopAfterLost();
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            if (turn instanceof TurnResult.Cancelled) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            if (!(turn instanceof TurnResult.Replied replied)) {
                TurnResult.Failed failed = (TurnResult.Failed) turn;
                if (failed.category() == ModelErrorCategory.CONTEXT_OVERFLOW && !overflowRetried) {
                    overflowRetried = true;
                    CompactResult compacted = compact(run, state, holder, stageDefinition, assembler,
                            retentionTokens);
                    if (compacted.status() == CompactStatus.LOST) {
                        return StageOutcome.settled(compacted.run(), turnNo, stageRejectedWrite);
                    }
                    if (signals.shutdownRequested()) {
                        settleShutdown(compacted.run(), holder, null, 0L);
                        return StageOutcome.settled(compacted.run(), turnNo, stageRejectedWrite);
                    }
                    if (compacted.status() == CompactStatus.CANCELLED) {
                        settleCancelled(compacted.run(), state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                        return StageOutcome.settled(compacted.run(), turnNo, stageRejectedWrite);
                    }
                    if (compacted.status() != CompactStatus.COMPACTED) {
                        LOGGER.warn("{}：类别 {}，{}", COMPACTION_FAILED, failed.category(), failed.detail());
                        settle(compacted.run(), state, holder, FinishCause.CALL_FAILED, lastAssistantText);
                        return StageOutcome.settled(compacted.run(), turnNo, stageRejectedWrite);
                    }
                    run = compacted.run();
                    continue;
                }
                LOGGER.warn("{}：类别 {}，{}", MODEL_FAILED, failed.category(), failed.detail());
                FinishCause cause = failed.category() == ModelErrorCategory.RATE_LIMITED
                        ? FinishCause.RATE_LIMITED : FinishCause.CALL_FAILED;
                settle(run, state, holder, cause, "");
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            overflowRetried = false;
            if (replied.toolCalls().isEmpty()) {
                ReplyWritten written = writeReply(run, state, holder, turnNo, replied, budget);
                if (written == null) {
                    return StageOutcome.settled(run, turnNo, stageRejectedWrite);
                }
                run = written.run();
                turnNo++;
                if (written.settled()) {
                    return StageOutcome.settled(run, turnNo, stageRejectedWrite);
                }
                RunBudget.Breach breach = budget.gate(run.record().turnCount(), run.record().usage(),
                        kernel.clock().now());
                if (breach != null) {
                    reportBudget(breach);
                    settle(run, state, holder, FinishCause.BUDGET_EXHAUSTED, lastAssistantText);
                    return StageOutcome.settled(run, turnNo, stageRejectedWrite);
                }
                if (written.interjections()) {
                    continue;
                }
                GateOutcome gate = decideStageTransition(run, state, holder, definition, plan, cursor, stage, budget,
                        invalidStayUsed);
                run = gate.run();
                if (gate.settled()) {
                    return StageOutcome.settled(run, turnNo, stageRejectedWrite);
                }
                return new StageOutcome(run, turnNo, false, gate.decision(), stageRejectedWrite);
            }
            ToolTurn toolTurn = assistantWithCalls(run, state, holder, turnNo, replied, stageDefinition);
            if (toolTurn == null) {
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            run = toolTurn.run();
            ToolRound round = callTools(toolTurn, stageDefinition, holder, state, turnNo,
                    replied.finishReason() == FinishReason.LENGTH);
            if (!round.completed()) {
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            stageRejectedWrite = round.rejectedWrite();
            boolean repeatedCall = budget.recordToolTurn(toolTurn.calls(), round.anySucceeded());
            if (rightLost()) {
                stopAfterLost();
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            if (consumeInbox(state, holder, turnNo + 1) == InboxResult.LOST) {
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            TurnCheck check = checkpoint(run, state, holder, stageDefinition, assembler, budget, repeatedCall,
                    triggerTokens, retentionTokens);
            run = check.run();
            if (!check.proceed()) {
                return StageOutcome.settled(run, turnNo, stageRejectedWrite);
            }
            turnNo++;
        }
    }

    /**
     * 阶段最终回复之后决定转移：没有门槛时自动前进；有门槛时调用门槛模型，输出无效最多修复一次。
     *
     * 修复后仍无效时按定义里的策略停留在当前阶段一次，或直接以调用失败结束运行。
     *
     * @param run             运行中的运行
     * @param state           会话状态
     * @param holder          持有者
     * @param plan            链式计划
     * @param cursor          当前阶段游标
     * @param stage           当前阶段
     * @param budget          预算记账
     * @param invalidStayUsed 本阶段是否已经因无效门槛输出停留过一次
     * @return 转移结果
     */
    private GateOutcome decideStageTransition(Run run, SessionState state, Holder holder, AgentDefinition definition,
            ChainedPlan plan, ChainedCursor cursor, ExecutionPlan.StagePlan stage, RunBudget budget,
            boolean[] invalidStayUsed) {
        if (stage.gateInstruction() == null) {
            int next = plan.nextIndex(cursor.currentIndex());
            StageGateDecision decision = next < 0
                    ? new StageGateDecision(StageGateDecision.Decision.EXIT, STAGE_EXITED, null)
                    : new StageGateDecision(StageGateDecision.Decision.ADVANCE, STAGE_COMPLETED,
                            plan.stage(next).name());
            return new GateOutcome(run, false, decision);
        }
        String error = null;
        for (int attemptNo = 0; attemptNo < 2; attemptNo++) {
            GateCall call = callGateModel(run, state, holder, definition, stage, error);
            run = call.run();
            if (call.settled()) {
                return new GateOutcome(run, true, null);
            }
            RunBudget.Breach breach = budget.gate(run.record().turnCount(), run.record().usage(),
                    kernel.clock().now());
            if (breach != null) {
                reportBudget(breach);
                settle(run, state, holder, FinishCause.BUDGET_EXHAUSTED, lastAssistantText);
                return new GateOutcome(run, true, null);
            }
            StageGateDecision.Parsed parsed = StageGateDecision.parse(call.text(), kernel.jsonCodec(), plan,
                    cursor.currentIndex(), stage.gateTargets());
            if (parsed.valid()) {
                kernel.telemetry().stageGateDecision(runId, stage.name(), parsed.decision().decision().name(),
                        parsed.decision().reason(), attemptNo);
                return new GateOutcome(run, false, parsed.decision());
            }
            error = parsed.error();
            kernel.telemetry().stageGateDecision(runId, stage.name(), "INVALID", error, attemptNo);
        }
        LOGGER.warn("{}：{}", GATE_INVALID, error);
        if (stage.gatePolicy() == ChainedDefinition.InvalidGatePolicy.STAY && !invalidStayUsed[0]) {
            invalidStayUsed[0] = true;
            return new GateOutcome(run, false,
                    new StageGateDecision(StageGateDecision.Decision.STAY, GATE_INVALID + error, null));
        }
        settle(run, state, holder, FinishCause.CALL_FAILED, lastAssistantText);
        return new GateOutcome(run, true, null);
    }

    /**
     * 调用一次门槛模型：按阶段门槛指令与固定 JSON 结构装配输入，修复时附带上一次的无效说明。
     * 模型用量计入运行预算，尝试记录与其他模型调用走同一条记账。
     *
     * @param run   运行中的运行
     * @param state 会话状态
     * @param holder 持有者
     * @param stage 当前阶段
     * @param error 上一次输出的无效说明，首次调用时为空
     * @return 门槛调用结果
     */
    private GateCall callGateModel(Run run, SessionState state, Holder holder, AgentDefinition definition,
            ExecutionPlan.StagePlan stage, String error) {
        AgentDefinition gateDefinition = new AgentDefinition(definition.key(), gatePrompt(stage),
                stage.modelChannel(), Set.of(), OrchestrationMode.REACT, definition.budget(),
                definition.defaultBusyPolicy(), definition.noProgressTurns());
        ModelInputAssembler assembler = pinned.assembler(gateDefinition);
        ModelRequest assembled = assembler.assemble(gateDefinition, sessionId, state.entries(), List.of(), null);
        ModelRequest request = assembled;
        if (error != null) {
            List<ModelMessage> messages = new ArrayList<>(assembled.messages());
            messages.add(ModelMessage.user(GATE_REPAIR + error + GATE_REPAIR_SUFFIX));
            request = new ModelRequest(assembled.systemPrompt(), messages);
        }
        RunAttemptRecorder.Attempt attempt = attempts.begin(stage.modelChannel(),
                run.record().configHash().value(), kernel.skillHash());
        QuietObserver observer = new QuietObserver(cancellation, monitor(stage.modelChannel()), attempt);
        TurnResult result = BlockingModelCall.call(pinned.model(stage.modelChannel()), request, observer);
        attempts.flush();
        if (result instanceof TurnResult.Replied replied) {
            Run counted = run.recordUsage(replied.usage());
            if (!holder.commit(List.of(new ExecutionStore.UpdateRun(counted.record())))) {
                lost();
                return new GateCall(counted, null, true);
            }
            return new GateCall(counted, replied.text(), false);
        }
        if (result instanceof TurnResult.Cancelled) {
            settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
            return new GateCall(run, null, true);
        }
        TurnResult.Failed failed = (TurnResult.Failed) result;
        LOGGER.warn("{}：类别 {}，{}", MODEL_FAILED, failed.category(), failed.detail());
        FinishCause cause = failed.category() == ModelErrorCategory.RATE_LIMITED
                ? FinishCause.RATE_LIMITED : FinishCause.CALL_FAILED;
        settle(run, state, holder, cause, "");
        return new GateCall(run, null, true);
    }

    /**
     * 门槛模型的系统指令：阶段门槛指令、固定结构说明与允许的目标阶段。
     *
     * @param stage 当前阶段
     * @return 系统指令
     */
    private static String gatePrompt(ExecutionPlan.StagePlan stage) {
        String targets = String.join("、", stage.gateTargets());
        return stage.gateInstruction() + "\n\n" + GATE_SCHEMA + "\n" + GATE_TARGETS + targets;
    }

    /**
     * 按阶段配置收窄模型渠道、系统指令与工具子集，复用 ReAct 的装配与工具管线。
     *
     * @param definition 运行钉住的智能体定义
     * @param stage      阶段计划
     * @return 阶段内使用的定义视图
     */
    private static AgentDefinition stageDefinition(AgentDefinition definition, ExecutionPlan.StagePlan stage) {
        return new AgentDefinition(definition.key(), stage.systemPrompt(), stage.modelChannel(), stage.tools(),
                OrchestrationMode.REACT, definition.budget(), definition.defaultBusyPolicy(),
                definition.noProgressTurns());
    }

    /**
     * 写一条阶段结束条目。事实先落库，游标随后前进；跳过或退出都由 nextStage 的形状表达。
     *
     * @param state      会话状态
     * @param holder     持有者
     * @param stage      阶段
     * @param transition 转移结论
     * @param reason     原因
     * @param usage      阶段用量
     * @param nextStage  下一阶段，没有时为空
     * @return 提交成功时为 true
     */
    private boolean writeStageFinished(SessionState state, Holder holder, ExecutionPlan.StagePlan stage,
            String transition, String reason, Usage usage, String nextStage) {
        Entry entry = state.propose(runId, OUTSIDE_TURNS, stage.name(),
                new EntryPayload.StageFinished(stage.name(), transition, reason, usage, kernel.clock().now(),
                        nextStage));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(entry)))) {
            lost();
            return false;
        }
        state.confirm();
        kernel.telemetry().stageFinished(runId, stage.name(), transition, reason, usage);
        return true;
    }

    /**
     * 按门槛决策解析目标阶段位置。
     *
     * @param plan     链式计划
     * @param current  当前阶段位置
     * @param decision 门槛决策
     * @return 目标阶段位置，结束运行为 -1
     */
    private static int resolveTarget(ChainedPlan plan, int current, StageGateDecision decision) {
        if (decision.decision() == StageGateDecision.Decision.EXIT) {
            return -1;
        }
        if (decision.decision() == StageGateDecision.Decision.STAY) {
            return current;
        }
        if (decision.targetStage() == null) {
            return plan.nextIndex(current);
        }
        return plan.indexOf(decision.targetStage());
    }

    /**
     * 两次累计用量相减，得到阶段用量；任一分量出现负数时按 0 处理。
     *
     * @param total  阶段结束时的累计用量
     * @param before 阶段开始时的累计用量
     * @return 阶段用量
     */
    private static Usage subtractUsage(Usage total, Usage before) {
        return new Usage(Math.max(0, total.inputTokens() - before.inputTokens()),
                Math.max(0, total.outputTokens() - before.outputTokens()));
    }

    /**
     * 运行主循环：从给定的回合序号开始，每一回合调用一次模型，必要时执行工具，直到收尾或停在安全点。
     * 新运行从第一回合开始，接管的运行从已落库的回合数之后继续。
     *
     * @param run             运行中的运行
     * @param state           会话状态
     * @param holder          持有者
     * @param definition      运行钉住的智能体定义
     * @param assembler       装配器
     * @param budget          预算记账
     * @param turnNo          下一个回合的序号
     * @param rejectedWrite   上一个工具回合是否有写调用被拒绝
     */
    private void loop(Run run, SessionState state, Holder holder, AgentDefinition definition,
            ModelInputAssembler assembler, RunBudget budget, int turnNo, boolean rejectedWrite) {
        int contextWindow = pinned.contextWindow(definition.modelChannel());
        int triggerTokens = contextWindow - Math.max(MIN_BUDGET_TOKENS, contextWindow / RESERVE_DIVISOR);
        int retentionTokens = Math.max(MIN_BUDGET_TOKENS, triggerTokens / RETENTION_DIVISOR);
        boolean overflowRetried = false;
        while (true) {
            if (rightLost()) {
                stopAfterLost();
                return;
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return;
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return;
            }
            ProgressPersistence progress = new ProgressPersistence(kernel.progressPersistInterval(),
                    ProgressPersistence.progressOnly(holder), kernel.clock()::nanoTime);
            RunAttemptRecorder.Attempt attempt = attempts.begin(definition.modelChannel(),
                    run.record().configHash().value(), kernel.skillHash());
            RunStreamObserver observer = new RunStreamObserver(signals, sessionId, runId, progress, cancellation,
                    monitor(definition), attempt);
            TurnResult turn = kernel.strategy(definition.mode())
                    .run(definition, sessionId, state.entries(), pinned.model(definition.modelChannel()), observer,
                            kernel.toolSpecs(definition), assembler);
            progress.stop();
            if (rightLost()) {
                stopAfterLost();
                return;
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return;
            }
            if (turn instanceof TurnResult.Cancelled) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return;
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return;
            }
            if (!(turn instanceof TurnResult.Replied replied)) {
                TurnResult.Failed failed = (TurnResult.Failed) turn;
                if (failed.category() == ModelErrorCategory.CONTEXT_OVERFLOW && !overflowRetried) {
                    overflowRetried = true;
                    CompactResult compacted = compact(run, state, holder, definition, assembler, retentionTokens);
                    if (compacted.status() == CompactStatus.LOST) {
                        return;
                    }
                    if (signals.shutdownRequested()) {
                        settleShutdown(compacted.run(), holder, null, 0L);
                        return;
                    }
                    if (compacted.status() == CompactStatus.CANCELLED) {
                        settleCancelled(compacted.run(), state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                        return;
                    }
                    if (compacted.status() != CompactStatus.COMPACTED) {
                        LOGGER.warn("{}：类别 {}，{}", COMPACTION_FAILED, failed.category(), failed.detail());
                        settle(compacted.run(), state, holder, FinishCause.CALL_FAILED, lastAssistantText);
                        return;
                    }
                    run = compacted.run();
                    continue;
                }
                LOGGER.warn("{}：类别 {}，{}", MODEL_FAILED, failed.category(), failed.detail());
                FinishCause cause = failed.category() == ModelErrorCategory.RATE_LIMITED
                        ? FinishCause.RATE_LIMITED : FinishCause.CALL_FAILED;
                settle(run, state, holder, cause, "");
                return;
            }
            overflowRetried = false;
            if (replied.toolCalls().isEmpty()) {
                Run next = reply(run, state, holder, turnNo, replied, rejectedWrite, budget);
                if (next == null) {
                    return;
                }
                run = next;
                turnNo++;
                TurnCheck check = checkpoint(run, state, holder, definition, assembler, budget, false,
                        triggerTokens, retentionTokens);
                run = check.run();
                if (!check.proceed()) {
                    return;
                }
                continue;
            }
            ToolTurn toolTurn = assistantWithCalls(run, state, holder, turnNo, replied, definition);
            if (toolTurn == null) {
                return;
            }
            run = toolTurn.run();
            ToolRound round = callTools(toolTurn, definition, holder, state, turnNo,
                    replied.finishReason() == FinishReason.LENGTH);
            if (!round.completed()) {
                return;
            }
            rejectedWrite = round.rejectedWrite();
            boolean repeatedCall = budget.recordToolTurn(toolTurn.calls(), round.anySucceeded());
            if (rightLost()) {
                stopAfterLost();
                return;
            }
            if (signals.shutdownRequested()) {
                settleShutdown(run, holder, null, 0L);
                return;
            }
            if (cancelled()) {
                settleCancelled(run, state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
                return;
            }
            if (consumeInbox(state, holder, turnNo + 1) == InboxResult.LOST) {
                return;
            }
            // 排队的跟进由释放执行权后的接力与巡检推进；持有者校验由每次提交完成。
            TurnCheck check = checkpoint(run, state, holder, definition, assembler, budget, repeatedCall,
                    triggerTokens, retentionTokens);
            run = check.run();
            if (!check.proceed()) {
                return;
            }
            turnNo++;
        }
    }

    /**
     * 回合结束检查清单里的压缩、无进展与预算三项，按这个顺序检查。
     *
     * 压缩在预算之前：规模超过阈值时先生成摘要，摘要用量也进入这次运行的累计用量，
     * 再由预算闸决定还能不能开始下一回合。
     *
     * @param run             运行中的运行
     * @param state           会话状态
     * @param holder          持有者
     * @param definition      运行钉住的智能体定义
     * @param assembler       这次运行的装配器
     * @param budget          预算记账
     * @param repeatedCall    这个回合是否重复发起了调用
     * @param triggerTokens   阻塞档的触发阈值
     * @param retentionTokens 压缩后近期条目允许占用的 token 预算
     * @return 检查结果，proceed 为 true 时继续下一回合
     */
    private TurnCheck checkpoint(Run run, SessionState state, Holder holder, AgentDefinition definition,
            ModelInputAssembler assembler, RunBudget budget, boolean repeatedCall, int triggerTokens,
            int retentionTokens) {
        CompactResult compacted = compactIfNeeded(run, state, holder, definition, assembler, triggerTokens,
                retentionTokens);
        if (compacted.status() == CompactStatus.LOST) {
            return new TurnCheck(compacted.run(), false);
        }
        if (signals.shutdownRequested()) {
            settleShutdown(compacted.run(), holder, null, 0L);
            return new TurnCheck(compacted.run(), false);
        }
        if (compacted.status() == CompactStatus.CANCELLED) {
            settleCancelled(compacted.run(), state, holder, OUTSIDE_TURNS, List.of(), 0, null, 0L);
            return new TurnCheck(compacted.run(), false);
        }
        if (compacted.status() == CompactStatus.FAILED || compacted.status() == CompactStatus.NOTHING) {
            LOGGER.warn("{}", COMPACTION_FAILED);
            settle(compacted.run(), state, holder, FinishCause.CALL_FAILED, lastAssistantText);
            return new TurnCheck(compacted.run(), false);
        }
        Run current = compacted.run();
        if (budget.noProgress(repeatedCall)) {
            kernel.telemetry().noProgress(runId, budget.idleTurns(), repeatedCall);
            settle(current, state, holder, FinishCause.NO_PROGRESS, lastAssistantText);
            return new TurnCheck(current, false);
        }
        RunBudget.Breach breach = budget.gate(current.record().turnCount(), current.record().usage(),
                kernel.clock().now());
        if (breach != null) {
            reportBudget(breach);
            settle(current, state, holder, FinishCause.BUDGET_EXHAUSTED, lastAssistantText);
            return new TurnCheck(current, false);
        }
        return new TurnCheck(current, true);
    }

    /**
     * 估算下一次请求的规模，超过上下文窗口减预留空间时先压缩。
     *
     * @param run             运行中的运行
     * @param state           会话状态
     * @param holder          持有者
     * @param definition      运行钉住的智能体定义
     * @param assembler       这次运行的装配器
     * @param triggerTokens   阻塞档的触发阈值
     * @param retentionTokens 压缩后近期条目允许占用的 token 预算
     * @return 压缩结果
     */
    private CompactResult compactIfNeeded(Run run, SessionState state, Holder holder, AgentDefinition definition,
            ModelInputAssembler assembler, int triggerTokens, int retentionTokens) {
        int estimate = assembler.estimateNextTokens(definition, sessionId, state.entries(),
                kernel.toolSpecs(definition));
        if (estimate <= triggerTokens) {
            return new CompactResult(CompactStatus.NOT_NEEDED, run);
        }
        return compact(run, state, holder, definition, assembler, retentionTokens);
    }

    /**
     * 这次运行的模型尝试记账：正常回合与压缩摘要共用渠道、超时、单价表与遥测。
     *
     * @param definition 运行钉住的智能体定义
     * @return 记账接缝
     */
    private ModelAttemptMonitor monitor(AgentDefinition definition) {
        return monitor(definition.modelChannel());
    }

    /**
     * 指定模型渠道的尝试记账：链式阶段可能使用与智能体默认渠道不同的渠道。
     *
     * @param channel 模型渠道
     * @return 记账接缝
     */
    private ModelAttemptMonitor monitor(String channel) {
        return new ModelAttemptMonitor(runId, channel, kernel.modelCallLimits(), kernel.modelPriceTable(),
                kernel.telemetry(), kernel.clock());
    }

    /**
     * 生成摘要条目：每条摘要与它的用量在同一次提交里落库，原文不删除；失败时已经生成的摘要照样落库。
     *
     * @param run             运行中的运行
     * @param state           会话状态
     * @param holder          持有者
     * @param definition      运行钉住的智能体定义
     * @param assembler       这次运行的装配器
     * @param retentionTokens 压缩后近期条目允许占用的 token 预算
     * @return 压缩结果
     */
    private CompactResult compact(Run run, SessionState state, Holder holder, AgentDefinition definition,
            ModelInputAssembler assembler, int retentionTokens) {
        ContextCompactor.Outcome outcome = ContextCompactor.compact(pinned.model(definition.modelChannel()),
                assembler, definition, sessionId, state.entries(), kernel.toolSpecs(definition), retentionTokens,
                () -> new QuietObserver(cancellation, monitor(definition), attempts.begin(definition.modelChannel(),
                        run.record().configHash().value(), kernel.skillHash())));
        Run current = run;
        for (EntryPayload.SummaryCompaction summary : outcome.summaries()) {
            Run counted = current.recordUsage(summary.usage());
            Entry entry = state.propose(runId, OUTSIDE_TURNS, summary);
            attempts.referenceLatest(entry.seq());
            if (!holder.commit(List.of(new ExecutionStore.AppendEntry(entry),
                    new ExecutionStore.UpdateRun(counted.record())))) {
                lost();
                return new CompactResult(CompactStatus.LOST, current);
            }
            state.confirm();
            attempts.flush();
            current = counted;
        }
        if (outcome.cancelled()) {
            return new CompactResult(CompactStatus.CANCELLED, current);
        }
        if (outcome.failure() != null) {
            return new CompactResult(CompactStatus.FAILED, current);
        }
        if (!outcome.produced()) {
            return new CompactResult(CompactStatus.NOTHING, current);
        }
        return new CompactResult(CompactStatus.COMPACTED, current);
    }

    /**
     * 会话行上记下的智能体键。
     *
     * @return 智能体键
     * @throws IllegalStateException 会话行不存在
     */
    private String agentKey() {
        return kernel.store().session(sessionId).map(SessionRecord::agentKey)
                .orElseThrow(() -> new IllegalStateException(SESSION_ABSENT + sessionId.value()));
    }

    /**
     * 回合有最终回复：写助手条目并累计回合。收件箱里有插话时，把这些插话落成条目并在同一次提交里取走，
     * 然后回到回合末检查清单；没有插话才收尾。
     *
     * 如果上一个工具回合里有写调用被确认策略拒绝，说明这次运行是被拒绝终止的，
     * 结束原因记 REJECTED；否则按目标完成收尾。回复本身已经超出某道闸时直接以预算耗尽收尾；
     * 还能继续时把累计后的运行交给调用方，由回合末检查清单决定下一步。
     *
     * @param run           运行中的运行
     * @param state         会话状态
     * @param holder        持有者
     * @param turnNo        这个回合的序号
     * @param replied       这个回合的回复
     * @param rejectedWrite 上一个工具回合是否有写调用被拒绝
     * @param budget        这次运行的预算记账
     * @return 收件箱里有插话、需要继续下一回合时是累计后的运行；已经收尾时为空
     */
    private Run reply(Run run, SessionState state, Holder holder, int turnNo, TurnResult.Replied replied,
            boolean rejectedWrite, RunBudget budget) {
        ReplyWritten written = writeReply(run, state, holder, turnNo, replied, budget);
        if (written == null || written.settled()) {
            return null;
        }
        if (written.interjections()) {
            return written.run();
        }
        settle(written.run(), state, holder,
                rejectedWrite ? FinishCause.REJECTED : FinishCause.GOAL_REACHED, replied.text());
        return null;
    }

    /**
     * 写一条最终回复：助手条目、回合计数、收件箱插话与进度清除在同一次提交里落库。
     * 回复本身已经超过预算时立即以预算耗尽收尾；否则把累计后的运行交回调用方。
     *
     * @param run     运行中的运行
     * @param state   会话状态
     * @param holder  持有者
     * @param turnNo  这个回合的序号
     * @param replied 这个回合的回复
     * @param budget  这次运行的预算记账
     * @return 写入结果，过闸被拒时为 null
     */
    private ReplyWritten writeReply(Run run, SessionState state, Holder holder, int turnNo,
            TurnResult.Replied replied, RunBudget budget) {
        Run counted = run.recordTurn(replied.usage());
        Entry assistant = state.propose(runId, turnNo,
                new EntryPayload.AssistantMessage(replied.text(), replied.usage(), replied.finishReason()));
        attempts.referenceLatest(assistant.seq());
        List<RunInputRecord> inputs = kernel.store().unconsumedRunInputs(runId);
        List<Entry> interjections = proposeInterjections(state, turnNo + 1, inputs);
        List<ExecutionStore.Write> writes = new ArrayList<>(interjections.size() + ASSISTANT_COMMIT_WRITES);
        writes.add(new ExecutionStore.AppendEntry(assistant));
        writes.add(new ExecutionStore.UpdateRun(counted.record()));
        writes.add(new ExecutionStore.UpdateProgress(""));
        for (Entry interjection : interjections) {
            writes.add(new ExecutionStore.AppendEntry(interjection));
        }
        if (!inputs.isEmpty()) {
            writes.add(new ExecutionStore.ConsumeRunInputs(inputIds(inputs),
                    interjections.get(interjections.size() - 1).seq()));
        }
        if (!holder.commit(writes)) {
            lost();
            return null;
        }
        state.confirm();
        attempts.flush();
        lastAssistantText = replied.text();
        signals.publish(new AgentEvent.MessageCompleted(sessionId, assistant.seq(), runId, replied.text()));
        RunBudget.Breach overrun = budget.overrun(counted.record().turnCount(), counted.record().usage(),
                kernel.clock().now());
        if (overrun != null) {
            reportBudget(overrun);
            settle(counted, state, holder, FinishCause.BUDGET_EXHAUSTED, replied.text());
            return new ReplyWritten(counted, !inputs.isEmpty(), true);
        }
        return new ReplyWritten(counted, !inputs.isEmpty(), false);
    }

    /**
     * 回合发起了工具调用：写助手条目与全部工具调用条目，累计回合，并发出完成事件。
     *
     * @param run     运行中的运行
     * @param state   会话状态
     * @param holder     持有者
     * @param turnNo     这个回合的序号
     * @param replied    这个回合的回复
     * @param definition 运行钉住的智能体定义
     * @return 写好的回合，过闸被拒时为空
     */
    private ToolTurn assistantWithCalls(Run run, SessionState state, Holder holder, int turnNo,
            TurnResult.Replied replied, AgentDefinition definition) {
        Run counted = run.recordTurn(replied.usage());
        Entry assistant = state.propose(runId, turnNo,
                new EntryPayload.AssistantMessage(replied.text(), replied.usage(), replied.finishReason()));
        attempts.referenceLatest(assistant.seq());
        List<ExecutionStore.Write> writes = new ArrayList<>(
                replied.toolCalls().size() * TOOL_CALL_WRITES + ASSISTANT_COMMIT_WRITES);
        writes.add(new ExecutionStore.AppendEntry(assistant));
        List<Entry> calls = new ArrayList<>(replied.toolCalls().size());
        for (ToolCall call : replied.toolCalls()) {
            RiskLevel risk = kernel.tools().riskOf(call.toolName()).orElse(RiskLevel.READ_ONLY);
            boolean replaySafe = kernel.tools().replaySafeOf(call.toolName()).orElse(true);
            Entry entry = state.propose(runId, turnNo, new EntryPayload.ToolCallRequest(call.callId(),
                    call.toolName(), call.arguments(), risk));
            calls.add(entry);
            writes.add(new ExecutionStore.AppendEntry(entry));
            ToolContext context = new ToolContext(callerRef, definition.key(), runId, call.callId(), cancellation);
            writes.add(new ExecutionStore.AppendToolLedger(new ToolLedgerRecord(runId, call.callId(),
                    call.toolName(), risk, replaySafe, ToolLedgerStatus.PENDING, context.idempotencyKey(), 0L)));
        }
        writes.add(new ExecutionStore.UpdateRun(counted.record()));
        writes.add(new ExecutionStore.UpdateProgress(""));
        if (!holder.commit(writes)) {
            lost();
            return null;
        }
        state.confirm();
        attempts.flush();
        lastAssistantText = replied.text();
        signals.publish(new AgentEvent.MessageCompleted(sessionId, assistant.seq(), runId, replied.text()));
        return new ToolTurn(counted, calls);
    }

    /**
     * 执行这个回合的工具调用：整批只读且互不依赖时并行，否则退化为顺序。
     *
     * @param toolTurn   写好的回合
     * @param definition 运行钉住的智能体定义
     * @param holder     持有者
     * @param state      会话状态
     * @param turnNo     这个回合的序号
     * @param truncated  模型输出是否被长度截断
     * @return 这个回合的执行情况
     */
    private ToolRound callTools(ToolTurn toolTurn, AgentDefinition definition, Holder holder, SessionState state,
            int turnNo, boolean truncated) {
        if (parallelLimit(definition) >= 2 && canRunInParallel(toolTurn.calls(), truncated)) {
            return callToolsInParallel(toolTurn, definition, holder, state, turnNo);
        }
        return callToolsSequentially(toolTurn, definition, holder, state, turnNo, truncated);
    }

    /**
     * 同批只读工具的实际并行上限：智能体并行度与内核上限里更小的一个，至少一。
     *
     * @param definition 运行钉住的智能体定义
     * @return 实际并行上限
     */
    private int parallelLimit(AgentDefinition definition) {
        return Math.max(1, Math.min(definition.parallelism(), kernel.toolParallelism()));
    }

    /**
     * 整批是否可以并行：至少两个调用、未截断、全部只读、没有显式顺序工具、不需要人工确认。
     *
     * @param calls     这个回合的工具调用
     * @param truncated 模型输出是否被长度截断
     * @return 可以并行时为 true
     */
    private boolean canRunInParallel(List<Entry> calls, boolean truncated) {
        if (truncated || calls.size() < 2 || kernel.toolParallelism() < 2) {
            return false;
        }
        for (Entry entry : calls) {
            EntryPayload.ToolCallRequest call = (EntryPayload.ToolCallRequest) entry.payload();
            Optional<RiskLevel> risk = kernel.tools().riskOf(call.toolName());
            if (risk.isEmpty() || risk.get() != RiskLevel.READ_ONLY) {
                return false;
            }
            if (kernel.tools().executionModeOf(call.toolName()).orElse(ToolExecutionMode.AUTO)
                    == ToolExecutionMode.SEQUENTIAL) {
                return false;
            }
            boolean exempt = kernel.tools().approvalExemptOf(call.toolName()).orElse(false);
            if (!exempt) {
                ApprovalRequest request = kernel.approvals().describe(runId, call.callId(), call.toolName(),
                        call.arguments(), call.riskLevel(), null, scopeRef, kernel.approvalTimeout());
                if (kernel.approvals().requiresApproval(request)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * 并行执行整批只读工具：按实际并行上限分批派发，结果按完成顺序逐个提交，条目带源序号。
     * 实际并行上限取智能体并行度与内核上限里更小的一个；提交被线程池拒绝时退化为顺序执行，
     * 不让运行以内部异常结束。准备阶段出现拒绝、需要放行或显式顺序时，整批退回顺序执行，不留下半批事件。
     *
     * @param toolTurn   写好的回合
     * @param definition 运行钉住的智能体定义
     * @param holder     持有者
     * @param state      会话状态
     * @param turnNo     这个回合的序号
     * @return 这个回合的执行情况
     */
    private ToolRound callToolsInParallel(ToolTurn toolTurn, AgentDefinition definition, Holder holder,
            SessionState state, int turnNo) {
        List<Entry> calls = toolTurn.calls();
        List<PreparedCall> prepared = new ArrayList<>(calls.size());
        for (int index = 0; index < calls.size(); index++) {
            if (rightLost()) {
                stopAfterLost();
                return new ToolRound(false, false, false);
            }
            if (signals.shutdownRequested()) {
                settleShutdown(toolTurn.run(), holder, null, 0L);
                return new ToolRound(false, false, false);
            }
            if (cancelled()) {
                settleCancelled(toolTurn.run(), state, holder, turnNo, calls, 0, null, 0L);
                return new ToolRound(false, false, false);
            }
            Entry callEntry = calls.get(index);
            EntryPayload.ToolCallRequest call = (EntryPayload.ToolCallRequest) callEntry.payload();
            ToolContext context = new ToolContext(callerRef, definition.key(), runId, call.callId(), cancellation);
            ToolCatalog.ToolCallPlan plan = kernel.tools().prepare(context, call.toolName(), call.arguments(),
                    kernel.effectiveToolNames(definition), false);
            if (plan.rejection().isPresent() || plan.requiresPermit() || plan.sequential()) {
                return callToolsSequentially(toolTurn, definition, holder, state, turnNo, false);
            }
            prepared.add(new PreparedCall(index, call, plan));
        }
        int limit = parallelLimit(definition);
        ExecutorCompletionService<IndexedExecution> completion =
                new ExecutorCompletionService<>(kernel.toolBatchExecutor());
        Deque<PreparedCall> pending = new ArrayDeque<>(prepared);
        List<Future<IndexedExecution>> inFlightFutures = new ArrayList<>(limit);
        Set<Integer> committed = new HashSet<>(prepared.size());
        int remaining = prepared.size();
        int inFlight = 0;
        int maxInFlight = 0;
        boolean degraded = false;
        boolean succeeded = false;
        while (remaining > 0) {
            if (rightLost()) {
                cancelAll(inFlightFutures);
                stopAfterLost();
                return new ToolRound(false, false, succeeded);
            }
            if (signals.shutdownRequested()) {
                cancelAll(inFlightFutures);
                settleShutdown(toolTurn.run(), holder, null, 0L);
                return new ToolRound(false, false, succeeded);
            }
            if (cancelled()) {
                List<IndexedExecution> drained = drainInFlight(inFlightFutures);
                settleCancelledParallel(toolTurn.run(), state, holder, turnNo, calls, committed, drained,
                        maxInFlight);
                return new ToolRound(false, false, succeeded);
            }
            if (!degraded) {
                while (inFlight < limit && !pending.isEmpty()) {
                    PreparedCall next = pending.peekFirst();
                    Future<IndexedExecution> future;
                    try {
                        future = completion.submit(() -> executeIndexed(next));
                    } catch (RejectedExecutionException rejection) {
                        degraded = true;
                        break;
                    }
                    pending.pollFirst();
                    publishToolStarted(calls, next);
                    inFlightFutures.add(future);
                    inFlight++;
                    maxInFlight = Math.max(maxInFlight, inFlight);
                }
            }
            IndexedExecution executed;
            if (inFlight == 0) {
                PreparedCall next = pending.pollFirst();
                if (next == null) {
                    break;
                }
                publishToolStarted(calls, next);
                executed = executeIndexed(next);
            } else {
                Future<IndexedExecution> done;
                try {
                    done = completion.poll(TOOL_BATCH_POLL_MILLIS, TimeUnit.MILLISECONDS);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    List<IndexedExecution> drained = drainInFlight(inFlightFutures);
                    settleCancelledParallel(toolTurn.run(), state, holder, turnNo, calls, committed, drained,
                            maxInFlight);
                    return new ToolRound(false, false, succeeded);
                }
                if (done == null) {
                    continue;
                }
                inFlightFutures.remove(done);
                inFlight--;
                executed = completed(done);
            }
            remaining--;
            if (executed.index < 0) {
                cancelAll(inFlightFutures);
                settle(toolTurn.run(), state, holder, FinishCause.CALL_FAILED, lastAssistantText);
                return new ToolRound(false, false, succeeded);
            }
            ToolInvocation invocation = executed.execution.invocation();
            EntryPayload.ToolCallRequest call = (EntryPayload.ToolCallRequest) calls.get(executed.index).payload();
            Entry result = state.propose(runId, turnNo, new EntryPayload.ToolResult(call.callId(),
                    invocation.status(), invocation.content(), invocation.truncated(), executed.index,
                    invocation.blobRef()));
            List<ExecutionStore.Write> writes = List.of(new ExecutionStore.AppendEntry(result),
                    new ExecutionStore.FinishToolLedger(new ToolIdempotencyKey(runId, call.callId()),
                            executed.durationMillis));
            if (!holder.commit(writes)) {
                cancelAll(inFlightFutures);
                lost();
                return new ToolRound(false, false, succeeded);
            }
            state.confirm();
            committed.add(executed.index);
            succeeded = succeeded || invocation.status() == ToolStatus.SUCCEEDED;
            signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, call.callId(),
                    call.toolName(), invocation.status()));
            kernel.telemetry().toolCall(runId, call.toolName(), invocation.status(), executed.durationMillis);
        }
        kernel.telemetry().toolBatch(runId, prepared.size(), maxInFlight, 0);
        return new ToolRound(true, false, succeeded);
    }

    /**
     * 发出一次工具调用开始事件。
     *
     * @param calls 这个回合的工具调用条目
     * @param call  马上派发的调用
     */
    private void publishToolStarted(List<Entry> calls, PreparedCall call) {
        signals.publish(new AgentEvent.ToolStarted(sessionId, calls.get(call.index).seq(), runId,
                call.call.callId(), call.call.toolName(), ToolStatus.RUNNING));
    }

    /**
     * 等在途批次任务返回并收集它们的执行结论，总等待时间受取消宽限约束；超时未返回的任务被中断。
     *
     * @param futures 在途任务
     * @return 收集到的执行结论
     */
    private List<IndexedExecution> drainInFlight(List<Future<IndexedExecution>> futures) {
        List<IndexedExecution> drained = new ArrayList<>(futures.size());
        long deadline = System.nanoTime() + kernel.cancelGrace().toNanos();
        for (Future<IndexedExecution> future : futures) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                future.cancel(true);
                continue;
            }
            try {
                drained.add(future.get(remaining, TimeUnit.NANOSECONDS));
            } catch (TimeoutException exception) {
                future.cancel(true);
            } catch (ExecutionException | CancellationException exception) {
                // 任务已异常结束或被取消，拿不到执行结论，收尾时补取消结果。
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                future.cancel(true);
            }
        }
        return drained;
    }

    /**
     * 在批次线程上执行一次已经准备好的只读调用，把异常收敛成失败结论。
     *
     * @param call 准备好的调用
     * @return 带源序号、耗时与调用结论的结果
     */
    private IndexedExecution executeIndexed(PreparedCall call) {
        long started = kernel.clock().nanoTime();
        try {
            ToolExecution execution = kernel.tools().execute(call.plan, cancellation);
            return new IndexedExecution(call.index, execution, elapsedMillis(started));
        } catch (RuntimeException exception) {
            ToolExecution failed = new ToolExecution(ToolInvocation.failed(TOOL_BATCH_FAILED + exception.getMessage()),
                    call.call.callId(), java.util.concurrent.CompletableFuture.completedFuture(null));
            return new IndexedExecution(call.index, failed, elapsedMillis(started));
        }
    }

    /**
     * 从完成队列取出一次执行结果；执行器抛出未预料异常时转成失败结论。
     *
     * @param done 已完成的任务
     * @return 带源序号的结果
     */
    private static IndexedExecution completed(Future<IndexedExecution> done) {
        try {
            return done.get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(TOOL_BATCH_INTERRUPTED, exception);
        } catch (ExecutionException exception) {
            Throwable cause = exception.getCause() == null ? exception : exception.getCause();
            ToolExecution failed = new ToolExecution(ToolInvocation.failed(TOOL_BATCH_FAILED + cause.getMessage()),
                    "", java.util.concurrent.CompletableFuture.completedFuture(null));
            return new IndexedExecution(-1, failed, 0L);
        }
    }

    /**
     * 取消全部未完成的批次任务。
     *
     * @param futures 任务
     */
    private static void cancelAll(List<Future<IndexedExecution>> futures) {
        for (Future<IndexedExecution> future : futures) {
            future.cancel(true);
        }
    }

    /**
     * 并行批次取消收尾：已经提交的结果保留，在途调用按宽限等待退出，未退出的记为遗留并保留台账，
     * 其余未提交调用补「已取消」结果，最后写终态。语义与顺序路径的取消收尾一致。
     *
     * @param run         运行中的运行
     * @param state       会话状态
     * @param holder      持有者
     * @param turnNo      工具所在回合
     * @param calls       这个回合的全部工具调用条目
     * @param committed   已经提交结果的源序号
     * @param inFlight    取消时仍在途、已经拿回执行结论的调用
     * @param parallelism 本次批次实际达到的最大并行度
     */
    private void settleCancelledParallel(Run run, SessionState state, Holder holder, int turnNo, List<Entry> calls,
            Set<Integer> committed, List<IndexedExecution> inFlight, int parallelism) {
        attempts.flush();
        long cleanupStartedNanos = kernel.clock().nanoTime();
        if (!outputStopped) {
            outputStopped = true;
            kernel.telemetry().outputStopped(runId, kernel.clock().now());
        }
        Run finishing = run.record().status() == RunStatus.FINISHING ? run : run.beginFinishing();
        kernel.telemetry().runFinishing(runId);
        if (!holder.commit(List.of(new ExecutionStore.UpdateRun(finishing.record())))) {
            lost();
            return;
        }
        signals.publish(new AgentEvent.RunFinishing(sessionId, runId, FinishCause.CANCELLED));

        Map<Integer, Long> durations = new HashMap<>(inFlight.size());
        for (IndexedExecution executed : inFlight) {
            durations.put(executed.index(), executed.durationMillis());
        }
        Set<Integer> leftovers = awaitInFlightExits(inFlight);

        List<ExecutionStore.Write> writes = new ArrayList<>(calls.size());
        List<Entry> results = new ArrayList<>(calls.size());
        List<EntryPayload.ToolCallRequest> cancelledCalls = new ArrayList<>(calls.size());
        for (int index = 0; index < calls.size(); index++) {
            if (committed.contains(index)) {
                continue;
            }
            EntryPayload.ToolCallRequest call = (EntryPayload.ToolCallRequest) calls.get(index).payload();
            Entry result = state.propose(runId, turnNo, new EntryPayload.ToolResult(call.callId(),
                    ToolStatus.CANCELLED, CANCELLED_RESULT, false, index));
            results.add(result);
            cancelledCalls.add(call);
            writes.add(new ExecutionStore.AppendEntry(result));
            if (leftovers.contains(index)) {
                continue;
            }
            writes.add(new ExecutionStore.FinishToolLedger(new ToolIdempotencyKey(runId, call.callId()),
                    durations.getOrDefault(index, 0L)));
        }
        Run finished = finishing.settle(FinishCause.CANCELLED, kernel.clock().now());
        RunRecord record = finished.record();
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(record.status(), FinishCause.CANCELLED, record.usage()));
        writes.add(new ExecutionStore.AppendEntry(entry));
        writes.add(new ExecutionStore.UpdateRun(record));
        writes.add(new ExecutionStore.UpdateProgress(""));
        writes.add(new ExecutionStore.ReleaseExecutionRight());
        if (!holder.commit(writes)) {
            lost();
            return;
        }
        state.confirm();
        for (int index = 0; index < results.size(); index++) {
            Entry result = results.get(index);
            EntryPayload.ToolCallRequest call = cancelledCalls.get(index);
            signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, call.callId(),
                    call.toolName(), ToolStatus.CANCELLED));
            kernel.telemetry().toolCall(runId, call.toolName(), ToolStatus.CANCELLED, 0L);
        }
        kernel.telemetry().toolBatch(runId, calls.size(), parallelism, calls.size() - committed.size());
        RunOutcome outcome = cancelledOutcome(record);
        signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
        signals.complete(outcome);
        long cleanupMillis = elapsedMillis(cleanupStartedNanos);
        kernel.telemetry().cleanupCompleted(runId, kernel.clock().now(), leftovers.size(), cleanupMillis);
        kernel.telemetry().runFinished(runId, record.status(), FinishCause.CANCELLED, record.usage(),
                elapsedMillis(attemptStartedNanos));
        if (!permitDeferred) {
            kernel.releaseRun(runId);
        }
        kernel.relay(sessionId);
    }

    /**
     * 等在途批次调用真正退出，总等待时间受内核取消宽限约束；未退出的记为遗留并延后归还并发许可。
     *
     * @param inFlight 取消时仍在途、已经拿回执行结论的调用
     * @return 未退出的源序号
     */
    private Set<Integer> awaitInFlightExits(List<IndexedExecution> inFlight) {
        Set<Integer> leftovers = new HashSet<>(inFlight.size());
        List<CompletableFuture<Void>> pendingExits = new ArrayList<>();
        long deadline = System.nanoTime() + kernel.cancelGrace().toNanos();
        for (IndexedExecution executed : inFlight) {
            if (awaitExit(executed.execution().exit(), deadline)) {
                continue;
            }
            leftovers.add(executed.index());
            kernel.telemetry().toolLeftBehind(runId, executed.execution().callId(), executed.durationMillis());
            pendingExits.add(executed.execution().exit().toCompletableFuture());
        }
        if (!pendingExits.isEmpty()) {
            deferPermit(CompletableFuture.allOf(pendingExits.toArray(CompletableFuture[]::new)));
        }
        return leftovers;
    }

    /**
     * 准备执行的一次只读调用：源序号、调用条目与准备结果。
     *
     * @param index 源序号
     * @param call  调用条目内容
     * @param plan  准备结果
     */
    private record PreparedCall(int index, EntryPayload.ToolCallRequest call,
            ToolCatalog.ToolCallPlan plan) {
    }

    /**
     * 一次带源序号、耗时与调用结论的批次执行结果。
     *
     * @param index          源序号
     * @param execution      调用结论与退出信号
     * @param durationMillis 执行耗时毫秒数
     */
    private record IndexedExecution(int index, ToolExecution execution, long durationMillis) {
    }

    /**
     * 逐个执行这个回合的工具调用：先发开始事件，准备调用；写工具先放行，再执行；
     * 最后把结果条目与台账结束写进同一个提交。
     *
     * 每个调用之前都检查取消令牌。取消之后当前调用与尚未派发的调用各补一条「已取消」结果，
     * 然后进入收尾；已经在途的工具由收尾过程中断并等待退出。
     *
     * @param toolTurn   写好的回合
     * @param definition 运行钉住的智能体定义
     * @param holder     持有者
     * @param state      会话状态
     * @param turnNo     这个回合的序号
     * @param truncated  模型输出是否被长度截断，截断时整批调用不执行
     * @return 这个回合的执行情况，过闸被拒或取消收尾时 completed 为 false
     */
    private ToolRound callToolsSequentially(ToolTurn toolTurn, AgentDefinition definition, Holder holder,
            SessionState state, int turnNo, boolean truncated) {
        boolean rejectedWrite = false;
        boolean succeeded = false;
        List<Entry> calls = toolTurn.calls();
        for (int index = 0; index < calls.size(); index++) {
            if (rightLost()) {
                stopAfterLost();
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            if (signals.shutdownRequested()) {
                settleShutdown(toolTurn.run(), holder, null, 0L);
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            if (cancelled()) {
                settleCancelled(toolTurn.run(), state, holder, turnNo, calls, index, null, 0L);
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            Entry callEntry = calls.get(index);
            EntryPayload.ToolCallRequest call = (EntryPayload.ToolCallRequest) callEntry.payload();
            ToolContext context = new ToolContext(callerRef, definition.key(), runId, call.callId(), cancellation);
            ToolCatalog.ToolCallPlan plan = kernel.tools().prepare(context, call.toolName(), call.arguments(),
                    kernel.effectiveToolNames(definition), truncated);
            if (rightLost()) {
                stopAfterLost();
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            if (signals.shutdownRequested()) {
                settleShutdown(toolTurn.run(), holder, null, 0L);
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            if (cancelled()) {
                settleCancelled(toolTurn.run(), state, holder, turnNo, calls, index, null, 0L);
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            ApprovalGate gate = approvalGate(call, state, holder, turnNo, plan, index);
            if (gate.state() == ApprovalGate.State.SUSPENDED) {
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            if (gate.state() == ApprovalGate.State.LOST) {
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            if (gate.state() == ApprovalGate.State.REJECTED) {
                rejectedWrite = true;
                continue;
            }
            signals.publish(new AgentEvent.ToolStarted(sessionId, callEntry.seq(), runId, call.callId(),
                    call.toolName(), ToolStatus.RUNNING));
            ToolInvocation invocation;
            long durationMillis = 0L;
            if (plan.rejection().isPresent()) {
                invocation = plan.rejection().get();
            } else {
                if (plan.requiresPermit() && !holder.commit(List.of(
                        new ExecutionStore.PermitToolLedger(context.idempotencyKey())))) {
                    lost();
                    return new ToolRound(false, rejectedWrite, succeeded);
                }
                if (rightLost()) {
                    stopAfterLost();
                    return new ToolRound(false, rejectedWrite, succeeded);
                }
                if (signals.shutdownRequested()) {
                    settleShutdown(toolTurn.run(), holder, null, 0L);
                    return new ToolRound(false, rejectedWrite, succeeded);
                }
                if (cancelled()) {
                    settleCancelled(toolTurn.run(), state, holder, turnNo, calls, index, null, 0L);
                    return new ToolRound(false, rejectedWrite, succeeded);
                }
                long started = kernel.clock().nanoTime();
                ToolExecution execution = kernel.tools().execute(plan, cancellation);
                durationMillis = elapsedMillis(started);
                if (execution.cancelled()) {
                    if (rightLost()) {
                        stopAfterLost();
                        return new ToolRound(false, rejectedWrite, succeeded);
                    }
                    if (signals.shutdownRequested()) {
                        settleShutdown(toolTurn.run(), holder, execution, durationMillis);
                        return new ToolRound(false, rejectedWrite, succeeded);
                    }
                    settleCancelled(toolTurn.run(), state, holder, turnNo, calls, index, execution, durationMillis);
                    return new ToolRound(false, rejectedWrite, succeeded);
                }
                invocation = execution.invocation();
            }
            SkillApplication skills = plan.rejection().isPresent()
                    ? new SkillApplication(invocation, List.of())
                    : applySkillLoad(call, invocation, state);
            invocation = skills.invocation();
            Entry result = state.propose(runId, turnNo, new EntryPayload.ToolResult(call.callId(),
                    invocation.status(), invocation.content(), invocation.truncated(), index,
                    invocation.blobRef()));
            List<ExecutionStore.Write> writes = new ArrayList<>(skills.entries().size() + 2);
            for (Entry skill : skills.entries()) {
                writes.add(new ExecutionStore.AppendEntry(skill));
            }
            writes.add(new ExecutionStore.AppendEntry(result));
            writes.add(new ExecutionStore.FinishToolLedger(context.idempotencyKey(), durationMillis));
            if (!holder.commit(writes)) {
                lost();
                return new ToolRound(false, rejectedWrite, succeeded);
            }
            state.confirm();
            for (String name : skills.unloaded()) {
                kernel.telemetry().skillUnloaded(runId, name, SkillTools.UNLOAD_BUDGET);
            }
            notifySkills(skills.entries());
            succeeded = succeeded || invocation.status() == ToolStatus.SUCCEEDED;
            signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, call.callId(),
                    call.toolName(), invocation.status()));
            kernel.telemetry().toolCall(runId, call.toolName(), invocation.status(), durationMillis);
        }
        return new ToolRound(true, rejectedWrite, succeeded);
    }

    /**
     * 在派发前过审批闸：不需要确认时直接放行；需要确认且还没有审批时挂起运行；
     * 已批准时补写决定条目后放行；已拒绝或已过期时补写决定与拒绝结果，不执行工具。
     *
     * 审批拒绝与过期在这里完成结果配对与台账结束，调用方只需继续下一个调用。
     *
     * @param call   工具调用条目内容
     * @param state  会话状态
     * @param holder 持有者
     * @param turnNo 调用所属回合
     * @param plan   工具准备结果
     * @param index  调用在批次里的源序号
     * @return 过闸结果
     */
    private ApprovalGate approvalGate(EntryPayload.ToolCallRequest call, SessionState state, Holder holder, int turnNo,
            ToolCatalog.ToolCallPlan plan, int index) {
        if (plan.rejection().isPresent() || plan.approvalExempt()) {
            return ApprovalGate.proceed();
        }
        ApprovalRequest request = kernel.approvals().describe(runId, call.callId(), call.toolName(),
                call.arguments(), call.riskLevel(), null, scopeRef, kernel.approvalTimeout());
        if (!kernel.approvals().requiresApproval(request)) {
            return ApprovalGate.proceed();
        }
        ApprovalRecord approval = kernel.approvals().find(runId, call.callId()).orElse(null);
        if (approval == null) {
            return suspendForApproval(holder, state, request, turnNo)
                    ? ApprovalGate.suspended() : ApprovalGate.lost();
        }
        ApprovalStatus status = ApprovalStatus.fromCode(approval.status());
        if (status == ApprovalStatus.PENDING) {
            status = expireIfDue(call.callId(), approval);
            if (status == ApprovalStatus.PENDING) {
                return suspendForExistingApproval(holder, call.callId(), approval.deadline())
                        ? ApprovalGate.suspended() : ApprovalGate.lost();
            }
            approval = kernel.approvals().find(runId, call.callId()).orElse(approval);
        }
        if (status == ApprovalStatus.APPROVED) {
            return writeDecidedEntry(holder, state, approval, turnNo)
                    ? ApprovalGate.proceed() : ApprovalGate.lost();
        }
        ToolStatus resultStatus = status == ApprovalStatus.EXPIRED ? ToolStatus.TIMEOUT : ToolStatus.REJECTED;
        String content = status == ApprovalStatus.EXPIRED
                ? APPROVAL_EXPIRED_RESULT + call.toolName() : APPROVAL_REJECTED_RESULT + call.toolName();
        return rejectApprovedCall(holder, state, call, approval, turnNo, resultStatus, content, index)
                ? ApprovalGate.rejected() : ApprovalGate.lost();
    }

    /**
     * 待确认审批已经到截止时间时过期它；没到时间时原样返回待确认。
     *
     * @param callId   调用标识
     * @param approval 当前审批记录
     * @return 过期之后的审批状态，仍待确认时为待确认
     */
    private ApprovalStatus expireIfDue(String callId, ApprovalRecord approval) {
        Instant deadline = approval.deadline();
        boolean due = deadline != null && !deadline.isAfter(kernel.clock().now());
        if (!due) {
            return ApprovalStatus.PENDING;
        }
        kernel.approvals().expire(runId, callId);
        return kernel.approvals().find(runId, callId)
                .map(record -> ApprovalStatus.fromCode(record.status()))
                .orElse(ApprovalStatus.PENDING);
    }

    /**
     * 挂起运行等审批：审批行、approval.requested 条目、等待记录与释放执行权在同一次提交里落库。
     *
     * @param holder  持有者
     * @param state   会话状态
     * @param request 审批请求
     * @param turnNo  调用所属回合
     * @return 已经挂起时为 true
     */
    private boolean suspendForApproval(Holder holder, SessionState state, ApprovalRequest request, int turnNo) {
        RunRecord current = kernel.store().run(runId).orElse(null);
        if (current == null || current.status() != RunStatus.RUNNING) {
            return false;
        }
        Instant now = kernel.clock().now();
        Run waiting = Run.restore(current).suspend();
        RunWaitRecord wait = new RunWaitRecord(runId, List.of(ApprovalService.signalKey(request.callId())),
                request.deadline(), null, APPROVAL_REASON, OPEN_STATUS, now, null);
        kernel.heartbeat().release(runId);
        try {
            kernel.approvals().requestRequired(holder, state, request, turnNo,
                    List.of(new ExecutionStore.UpdateRun(waiting.record()),
                            new ExecutionStore.OpenRunWait(wait),
                            new ExecutionStore.ReleaseExecutionRight()));
        } catch (IllegalStateException exception) {
            lost();
            return false;
        }
        publishSuspended(wait);
        return true;
    }

    /**
     * 审批已经存在但仍待确认时重新挂起：沿用原审批行，只重建等待并释放执行权。
     *
     * @param holder   持有者
     * @param callId   调用标识
     * @param deadline 审批截止时间
     * @return 已经挂起时为 true
     */
    private boolean suspendForExistingApproval(Holder holder, String callId, Instant deadline) {
        RunRecord current = kernel.store().run(runId).orElse(null);
        if (current == null || current.status() != RunStatus.RUNNING) {
            return false;
        }
        Instant now = kernel.clock().now();
        Run waiting = Run.restore(current).suspend();
        RunWaitRecord wait = new RunWaitRecord(runId, List.of(ApprovalService.signalKey(callId)), deadline, null,
                APPROVAL_REASON, OPEN_STATUS, now, null);
        kernel.heartbeat().release(runId);
        if (!holder.commit(List.of(new ExecutionStore.UpdateRun(waiting.record()),
                new ExecutionStore.OpenRunWait(wait), new ExecutionStore.ReleaseExecutionRight()))) {
            lost();
            return false;
        }
        publishSuspended(wait);
        return true;
    }

    /**
     * 发出挂起事件与遥测，归还并发许可并接力调度下一个排队中的运行。
     *
     * @param wait 等待记录
     */
    private void publishSuspended(RunWaitRecord wait) {
        signals.publish(new AgentEvent.RunSuspended(sessionId, runId, wait.signalKeys(), wait.deadline(),
                wait.reason()));
        kernel.telemetry().runSuspended(runId, wait.reason());
        kernel.releaseRun(runId);
        kernel.relay(sessionId);
    }

    /**
     * 以持有者身份补写 approval.decided 条目；已经写过时幂等跳过。
     *
     * @param holder   持有者
     * @param state    会话状态
     * @param approval 已裁决的审批记录
     * @param turnNo   调用所属回合
     * @return 提交成功或已经写过时为 true
     */
    private boolean writeDecidedEntry(Holder holder, SessionState state, ApprovalRecord approval, int turnNo) {
        if (hasDecidedEntry(state.entries(), approval.callId())) {
            return true;
        }
        Entry decided = state.propose(runId, turnNo, ApprovalService.decidedPayload(approval));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(decided)))) {
            lost();
            return false;
        }
        state.confirm();
        return true;
    }

    /**
     * 审批拒绝或过期：补写决定条目与拒绝结果，结束台账，不执行工具。
     *
     * @param holder  持有者
     * @param state   会话状态
     * @param call    工具调用条目内容
     * @param approval 已裁决的审批记录
     * @param turnNo  调用所属回合
     * @param status  结果状态
     * @param content 结果正文
     * @param index   调用在批次里的源序号
     * @return 提交成功时为 true
     */
    private boolean rejectApprovedCall(Holder holder, SessionState state, EntryPayload.ToolCallRequest call,
            ApprovalRecord approval, int turnNo, ToolStatus status, String content, int index) {
        List<ExecutionStore.Write> writes = new ArrayList<>(3);
        if (!hasDecidedEntry(state.entries(), approval.callId())) {
            writes.add(new ExecutionStore.AppendEntry(state.propose(runId, turnNo,
                    ApprovalService.decidedPayload(approval))));
        }
        Entry result = state.propose(runId, turnNo,
                new EntryPayload.ToolResult(call.callId(), status, content, false, index));
        writes.add(new ExecutionStore.AppendEntry(result));
        writes.add(new ExecutionStore.FinishToolLedger(new ToolIdempotencyKey(runId, call.callId()), 0L));
        if (!holder.commit(writes)) {
            lost();
            return false;
        }
        state.confirm();
        signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, call.callId(), call.toolName(),
                status));
        kernel.telemetry().toolCall(runId, call.toolName(), status, 0L);
        return true;
    }

    /**
     * 取消收尾：记录停止输出，进入收尾中，等在途工具在宽限时间内退出，再补齐工具结果并写终态。
     *
     * 进入收尾中之后不派发新工作。超过宽限仍未退出的工具记为遗留，并发许可留到它真正退出时再归还。
     *
     * @param run            运行中的运行
     * @param state          会话状态
     * @param holder         持有者
     * @param turnNo         工具所在回合的序号，没有工具时传 0
     * @param calls          这个回合的全部工具调用条目，没有工具时为空列表
     * @param fromIndex      从这里开始的调用尚未返回，需要补「已取消」结果
     * @param inFlight       刚被中断的在途调用，没有时为空
     * @param inFlightMillis 在途调用已经执行的毫秒数
     */
    private void settleCancelled(Run run, SessionState state, Holder holder, int turnNo, List<Entry> calls,
            int fromIndex, ToolExecution inFlight, long inFlightMillis) {
        attempts.flush();
        long cleanupStartedNanos = kernel.clock().nanoTime();
        if (!outputStopped) {
            outputStopped = true;
            kernel.telemetry().outputStopped(runId, kernel.clock().now());
        }
        Run finishing = run.record().status() == RunStatus.FINISHING ? run : run.beginFinishing();
        kernel.telemetry().runFinishing(runId);
        if (!holder.commit(List.of(new ExecutionStore.UpdateRun(finishing.record())))) {
            lost();
            return;
        }
        signals.publish(new AgentEvent.RunFinishing(sessionId, runId, FinishCause.CANCELLED));

        boolean leftover = false;
        if (inFlight != null) {
            leftover = !awaitExit(inFlight.exit());
            if (leftover) {
                kernel.telemetry().toolLeftBehind(runId, inFlight.callId(), inFlightMillis);
                deferPermit(inFlight.exit());
            }
        }

        List<ExecutionStore.Write> writes = new ArrayList<>(calls.size() * TOOL_CALL_WRITES + OPENING_CAPACITY);
        List<EntryPayload.ToolCallRequest> cancelledCalls = new ArrayList<>(calls.size() - fromIndex);
        List<Entry> results = new ArrayList<>(calls.size() - fromIndex);
        for (int index = fromIndex; index < calls.size(); index++) {
            EntryPayload.ToolCallRequest call = (EntryPayload.ToolCallRequest) calls.get(index).payload();
            Entry result = state.propose(runId, turnNo, new EntryPayload.ToolResult(call.callId(),
                    ToolStatus.CANCELLED, CANCELLED_RESULT, false, index));
            results.add(result);
            cancelledCalls.add(call);
            writes.add(new ExecutionStore.AppendEntry(result));
            boolean stillRunning = inFlight != null && index == fromIndex && leftover;
            if (!stillRunning) {
                long duration = inFlight != null && index == fromIndex ? inFlightMillis : 0L;
                writes.add(new ExecutionStore.FinishToolLedger(new ToolIdempotencyKey(runId, call.callId()),
                        duration));
            }
        }
        Run finished = finishing.settle(FinishCause.CANCELLED, kernel.clock().now());
        RunRecord record = finished.record();
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(record.status(), FinishCause.CANCELLED, record.usage()));
        writes.add(new ExecutionStore.AppendEntry(entry));
        writes.add(new ExecutionStore.UpdateRun(record));
        writes.add(new ExecutionStore.UpdateProgress(""));
        writes.add(new ExecutionStore.ReleaseExecutionRight());
        if (!holder.commit(writes)) {
            lost();
            return;
        }
        state.confirm();
        for (int index = 0; index < results.size(); index++) {
            Entry result = results.get(index);
            EntryPayload.ToolCallRequest call = cancelledCalls.get(index);
            signals.publish(new AgentEvent.ToolCompleted(sessionId, result.seq(), runId, call.callId(),
                    call.toolName(), ToolStatus.CANCELLED));
            kernel.telemetry().toolCall(runId, call.toolName(), ToolStatus.CANCELLED, 0L);
        }
        RunOutcome outcome = cancelledOutcome(record);
        signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
        signals.complete(outcome);
        Instant cleanupNow = kernel.clock().now();
        long cleanupMillis = elapsedMillis(cleanupStartedNanos);
        kernel.telemetry().cleanupCompleted(runId, cleanupNow, leftover ? 1 : 0, cleanupMillis);
        kernel.telemetry().runFinished(runId, record.status(), FinishCause.CANCELLED, record.usage(),
                elapsedMillis(attemptStartedNanos));
        if (!permitDeferred) {
            kernel.releaseRun(runId);
        }
        kernel.relay(sessionId);
    }

    /**
     * 等在途工具真正退出，最长等内核配置的宽限时间。
     *
     * @param exit 工具方法退出时完成的信号
     * @return 在宽限时间内退出时为 true
     */
    private boolean awaitExit(CompletionStage<Void> exit) {
        Duration grace = kernel.cancelGrace();
        if (grace.isZero()) {
            return exit.toCompletableFuture().isDone();
        }
        return awaitExit(exit, System.nanoTime() + grace.toNanos());
    }

    /**
     * 等在途工具真正退出，最长等到给定截止时刻。
     *
     * @param exit          工具方法退出时完成的信号
     * @param deadlineNanos 截止时刻，按单调时钟纳秒计
     * @return 在截止时刻前退出时为 true
     */
    private boolean awaitExit(CompletionStage<Void> exit, long deadlineNanos) {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0L) {
            return exit.toCompletableFuture().isDone();
        }
        try {
            exit.toCompletableFuture().get(remaining, TimeUnit.NANOSECONDS);
            return true;
        } catch (TimeoutException exception) {
            return false;
        } catch (ExecutionException exception) {
            return true;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 把并发许可交给遗留工具：工具真正退出后归还许可，并接力调度下一个排队中的运行。
     *
     * @param exit 工具方法退出时完成的信号
     */
    private void deferPermit(CompletionStage<Void> exit) {
        permitDeferred = true;
        kernel.deferRunPermit(runId, sessionId, exit);
    }

    /**
     * 取走收件箱：把全部未取走的输入落成插话用户条目，并在同一次提交里标记已取走。
     * 取走失败意味着已经失去执行权，运行停在安全点。
     *
     * @param state  会话状态
     * @param holder 持有者
     * @param turnNo 这些条目所属的回合
     * @return 取走结果
     */
    private InboxResult consumeInbox(SessionState state, Holder holder, int turnNo) {
        List<RunInputRecord> inputs = kernel.store().unconsumedRunInputs(runId);
        if (inputs.isEmpty()) {
            return InboxResult.NONE;
        }
        List<Entry> entries = proposeInterjections(state, turnNo, inputs);
        List<ExecutionStore.Write> writes = new ArrayList<>(entries.size() + 1);
        for (Entry entry : entries) {
            writes.add(new ExecutionStore.AppendEntry(entry));
        }
        writes.add(new ExecutionStore.ConsumeRunInputs(inputIds(inputs), entries.get(entries.size() - 1).seq()));
        if (!holder.commit(writes)) {
            lost();
            return InboxResult.LOST;
        }
        state.confirm();
        return InboxResult.CONSUMED;
    }

    /**
     * 为收件箱里的输入提出用户条目，标记为插话。
     *
     * @param state  会话状态
     * @param turnNo 条目所属的回合
     * @param inputs 收件箱里的输入
     * @return 提出的条目，顺序与输入一致
     */
    private List<Entry> proposeInterjections(SessionState state, int turnNo, List<RunInputRecord> inputs) {
        List<Entry> entries = new ArrayList<>(inputs.size());
        for (RunInputRecord input : inputs) {
            entries.add(state.propose(runId, turnNo, new EntryPayload.UserMessage(input.text(), true)));
        }
        return entries;
    }

    /**
     * 收件箱行的标识列表。
     *
     * @param inputs 收件箱里的输入
     * @return 标识列表
     */
    private static List<Long> inputIds(List<RunInputRecord> inputs) {
        List<Long> ids = new ArrayList<>(inputs.size());
        for (RunInputRecord input : inputs) {
            ids.add(input.id());
        }
        return ids;
    }

    /**
     * 从单调时钟读出的纳秒间隔换算成毫秒，负数按 0 处理。
     *
     * @param startedNanos 开始时的纳秒读数
     * @return 耗时毫秒数
     */
    private long elapsedMillis(long startedNanos) {
        long elapsed = kernel.clock().nanoTime() - startedNanos;
        return elapsed <= 0L ? 0L : elapsed / NANOS_PER_MILLI;
    }

    /**
     * 从受理时刻到现在的排队毫秒数，负数按 0 处理。
     *
     * @param record 运行记录
     * @return 排队毫秒数
     */
    private long queueWaitMillis(RunRecord record) {
        long millis = Duration.between(record.createdAt(), kernel.clock().now()).toMillis();
        return Math.max(0L, millis);
    }

    /**
     * 上报预算耗尽：标明是哪一道闸、已经用了多少、上限是多少。
     *
     * @param breach 预算判断结果
     */
    private void reportBudget(RunBudget.Breach breach) {
        kernel.telemetry().budgetExhausted(runId, breach.gate(), breach.used(), breach.limit());
    }

    /**
     * 收尾：进入收尾中，再按结束原因进入终态，同一次提交里让出执行权。
     *
     * @param run     运行中的运行
     * @param state   会话状态
     * @param holder  持有者
     * @param cause   结束原因
     * @param text    最终结果里的回复文本
     */
    private void settle(Run run, SessionState state, Holder holder, FinishCause cause, String text) {
        attempts.flush();
        Run finished = run.beginFinishing().settle(cause, kernel.clock().now());
        RunRecord record = finished.record();
        kernel.telemetry().runFinishing(runId);
        Entry entry = state.propose(runId, OUTSIDE_TURNS,
                new EntryPayload.RunFinished(record.status(), cause, record.usage()));
        if (!holder.commit(List.of(new ExecutionStore.AppendEntry(entry), new ExecutionStore.UpdateRun(record),
                new ExecutionStore.UpdateProgress(""), new ExecutionStore.ReleaseExecutionRight()))) {
            lost();
            return;
        }
        state.confirm();
        kernel.telemetry().runFinished(runId, record.status(), cause, record.usage(),
                elapsedMillis(attemptStartedNanos));
        RunOutcome outcome = new RunOutcome(runId, sessionId, record.status(), cause, text, record.usage());
        if (outcome.succeeded()) {
            signals.publish(new AgentEvent.RunCompleted(sessionId, entry.seq(), runId, outcome));
        } else {
            signals.publish(new AgentEvent.RunFailed(sessionId, entry.seq(), runId, outcome));
        }
        signals.complete(outcome);
        kernel.releaseRun(runId);
        kernel.relay(sessionId);
    }

    /**
     * 让出执行权，成功之后归还并发许可并交给内核接力。
     *
     * @param token 获取执行权时写入的令牌
     */
    private void release(HolderToken token) {
        Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(), reason -> {
        }, kernel.commitObserver());
        if (holder.commit(List.of(new ExecutionStore.ReleaseExecutionRight()))) {
            kernel.releaseRun(runId);
            kernel.relay(sessionId);
        }
    }

    /**
     * 安全点检查取消：先看内存令牌，没有再看运行行上的取消标志。运行行上的标志是跨实例的持久信号，
     * 广播丢了，最晚在下一个安全点也会发现。
     *
     * @return 已请求取消时为 true
     */
    private boolean cancelled() {
        if (cancellation.isCancelled()) {
            return true;
        }
        if (kernel.store().cancelRequested(runId)) {
            cancellation.cancel(null, kernel.clock().now());
            return true;
        }
        return false;
    }

    /**
     * 是否已经在心跳里失去执行权。
     *
     * @return 已经失去时为 true
     */
    private boolean rightLost() {
        return executionRightLost;
    }

    /**
     * 心跳报告失去执行权：置标志并取消内存令牌，让模型流与工具循环尽快在安全点退出。
     */
    private void leaseLost() {
        executionRightLost = true;
        cancellation.cancel(LEASE_LOST, kernel.clock().now());
    }

    /**
     * 失去执行权后自停：不再提交，只把句柄以异常结束。运行行保持已经落库的状态，由接管方处理。
     */
    private void stopAfterLost() {
        if (!signals.terminal()) {
            signals.fail(new IllegalStateException(RIGHT_LOST));
        }
    }

    /**
     * 优雅停机收尾：等在途工具在宽限时间内退出，把运行写回排队并在同一事务里释放执行权，然后交还并发许可。
     * 不写终态、不接力，运行由别的实例在下一个巡检周期接手。
     *
     * @param run            运行中的运行
     * @param holder         持有者
     * @param inFlight       刚被中断的在途调用，没有时为空
     * @param inFlightMillis 在途调用已经执行的毫秒数
     */
    private void settleShutdown(Run run, Holder holder, ToolExecution inFlight, long inFlightMillis) {
        attempts.flush();
        if (inFlight != null && !awaitExit(inFlight.exit())) {
            kernel.telemetry().toolLeftBehind(runId, inFlight.callId(), inFlightMillis);
        }
        List<ExecutionStore.Write> writes;
        if (run.record().status() == RunStatus.RUNNING) {
            writes = List.of(new ExecutionStore.UpdateRun(run.requeue().record()),
                    new ExecutionStore.ReleaseExecutionRight());
        } else {
            writes = List.of(new ExecutionStore.ReleaseExecutionRight());
        }
        if (!holder.commit(writes)) {
            lost();
            return;
        }
        kernel.abandonRun(runId);
        kernel.releaseRun(runId);
    }

    /**
     * 过闸被拒：本实例已经失去执行权，停在这里。若失权的原因是排队中的运行已被取消，
     * 以已取消结束句柄，而不是报告异常。
     */
    private void lost() {
        if (signals.terminal()) {
            return;
        }
        RunRecord current = kernel.store().run(runId).orElse(null);
        if (current != null && current.status() == RunStatus.CANCELLED) {
            RunOutcome outcome = cancelledOutcome(current);
            signals.publish(new AgentEvent.RunCancelled(sessionId, runId, outcome));
            signals.complete(outcome);
            return;
        }
        signals.fail(new IllegalStateException(RIGHT_LOST));
    }

    /**
     * 用运行记录构造已取消的最终结果。
     *
     * @param record 运行记录，状态是已取消
     * @return 最终结果
     */
    private RunOutcome cancelledOutcome(RunRecord record) {
        return new RunOutcome(runId, sessionId, RunStatus.CANCELLED, FinishCause.CANCELLED, lastAssistantText,
                record.usage());
    }

    /**
     * 审批闸的结果：继续执行、已挂起、已拒绝或已经失去执行权。
     *
     * @param state 闸的状态
     * @author liushuo
     * @date 2026/12/08
     */
    private record ApprovalGate(State state) {

        /**
         * 可以继续执行。
         *
         * @return 继续执行
         */
        static ApprovalGate proceed() {
            return new ApprovalGate(State.PROCEED);
        }

        /**
         * 运行已经挂起等待审批。
         *
         * @return 已挂起
         */
        static ApprovalGate suspended() {
            return new ApprovalGate(State.SUSPENDED);
        }

        /**
         * 审批拒绝或过期，结果已经配给调用。
         *
         * @return 已拒绝
         */
        static ApprovalGate rejected() {
            return new ApprovalGate(State.REJECTED);
        }

        /**
         * 过闸被拒，本实例已经失去执行权。
         *
         * @return 已失去执行权
         */
        static ApprovalGate lost() {
            return new ApprovalGate(State.LOST);
        }

        /**
         * 审批闸的状态。
         */
        enum State {

            /** 可以继续执行。 */
            PROCEED,

            /** 运行已挂起等待审批。 */
            SUSPENDED,

            /** 审批拒绝或过期，调用没有执行。 */
            REJECTED,

            /** 过闸被拒，已经失去执行权。 */
            LOST
        }
    }

    /**
     * 一次工具调用回合写好的事实：累计回合后的运行与工具调用条目。
     *
     * @param run   累计回合后的运行
     * @param calls 工具调用条目，按模型给出的顺序
     * @author liushuo
     * @date 2026/12/06
     */
    private record ToolTurn(Run run, List<Entry> calls) {
    }

    /**
     * 一个工具回合的执行情况：是否全部写完、是否有写调用被确认策略拒绝、是否有工具成功返回。
     *
     * @param completed     全部结果写完时为 true
     * @param rejectedWrite 有写调用因需要确认被拒绝
     * @param anySucceeded  至少有一个工具成功返回
     * @author liushuo
     * @date 2026/12/06
     */
    private record ToolRound(boolean completed, boolean rejectedWrite, boolean anySucceeded) {
    }

    /**
     * 一次技能加载处理的结果：调整后的工具结论、要追加的技能条目与被 LRU 卸载的技能名。
     *
     * @param invocation 调整后的工具结论
     * @param entries    要追加的技能条目
     * @param unloaded   被 LRU 卸载的技能名
     */
    private record SkillApplication(ToolInvocation invocation, List<Entry> entries, List<String> unloaded) {

        /**
         * 不带卸载的技能加载结果。
         *
         * @param invocation 工具结论
         * @param entries    技能条目
         */
        private SkillApplication(ToolInvocation invocation, List<Entry> entries) {
            this(invocation, entries, List.of());
        }
    }
    /**
     * 写一条最终回复的结果：累计后的运行、是否取走了插话、是否已经因预算耗尽收尾。
     *
     * @param run           累计后的运行
     * @param interjections 是否取走了插话
     * @param settled       是否已经收尾
     */
    private record ReplyWritten(Run run, boolean interjections, boolean settled) {
    }

    /**
     * 一次阶段执行的结果：累计后的运行、下一个回合序号、是否已收尾、门槛决策与写调用拒绝标记。
     *
     * @param run           累计后的运行
     * @param turnNo        下一个回合序号
     * @param settled       运行是否已经结束或停在安全点
     * @param decision      门槛决策，已收尾时为空
     * @param rejectedWrite 阶段内是否有写调用被拒绝
     */
    private record StageOutcome(Run run, int turnNo, boolean settled, StageGateDecision decision,
            boolean rejectedWrite) {

        /**
         * 运行已经结束或停在安全点时的结果。
         *
         * @param run           累计后的运行
         * @param turnNo        下一个回合序号
         * @param rejectedWrite 阶段内是否有写调用被拒绝
         * @return 收尾结果
         */
        static StageOutcome settled(Run run, int turnNo, boolean rejectedWrite) {
            return new StageOutcome(run, turnNo, true, null, rejectedWrite);
        }
    }

    /**
     * 门槛判定的结果：累计后的运行、是否已收尾与最终决策。
     *
     * @param run      累计后的运行
     * @param settled  是否已经收尾
     * @param decision 门槛决策，已收尾时为空
     */
    private record GateOutcome(Run run, boolean settled, StageGateDecision decision) {
    }

    /**
     * 一次门槛模型调用的结果：累计用量后的运行、模型输出文本与是否已经收尾。
     *
     * @param run     累计用量后的运行
     * @param text    模型输出文本，收尾时为空
     * @param settled 是否已经收尾
     */
    private record GateCall(Run run, String text, boolean settled) {
    }

    /**
     * 取走收件箱的结果。
     */
    private enum InboxResult {

        /** 没有待取走的输入。 */
        NONE,

        /** 取走了输入并落成条目。 */
        CONSUMED,

        /** 提交被拒，运行停在安全点。 */
        LOST
    }

    /**
     * 一次压缩尝试的结果。
     */
    private enum CompactStatus {

        /** 估算规模没有超过触发阈值，不需要压缩。 */
        NOT_NEEDED,

        /** 至少生成了一条摘要并落库。 */
        COMPACTED,

        /** 超过阈值但没有可压缩的切点。 */
        NOTHING,

        /** 摘要调用失败。 */
        FAILED,

        /** 摘要调用期间运行被取消。 */
        CANCELLED,

        /** 落库时过闸被拒。 */
        LOST
    }

    /**
     * 压缩尝试的结果：状态与压缩之后的运行。
     *
     * @param status 结果状态
     * @param run    压缩之后的运行
     */
    private record CompactResult(CompactStatus status, Run run) {
    }

    /**
     * 恢复时处理台账里未结调用的结果。
     *
     * @param proceed       是否继续重建并续跑
     * @param rejectedWrite 重跑时有写调用因需要确认被拒绝
     * @author liushuo
     * @date 2026/12/06
     */
    private record ToolReplay(boolean proceed, boolean rejectedWrite) {
    }

    /**
     * 接管时的重建计划：可以继续时带上需要重新处理的调用。
     *
     * @param proceed 是否继续重建并续跑
     * @param calls   需要重新处理的未结调用，按原来的顺序
     * @author liushuo
     * @date 2026/12/06
     */
    private record RecoveryPlan(boolean proceed, List<RecoveryCall> calls) {
    }

    /**
     * 一个未结调用及它的处理方式。
     *
     * @param entry     原来的工具调用条目
     * @param call      调用内容
     * @param ledger    台账行
     * @param handBack  结果未知且声明回传模型，是否只写成错误结果、不重新执行
     * @param truncated 模型输出被长度截断，整批调用不得执行
     * @author liushuo
     * @date 2026/12/06
     */
    private record RecoveryCall(Entry entry, EntryPayload.ToolCallRequest call, ToolLedgerRecord ledger,
            boolean handBack, boolean truncated) {
    }

    /**
     * 回合末检查的结果。
     *
     * @param run     检查之后的运行
     * @param proceed 是否继续下一个回合
     */
    private record TurnCheck(Run run, boolean proceed) {
    }

    /**
     * 摘要调用的观察者：不推送增量，只把取消令牌交给模型调用。
     */
    private static final class QuietObserver implements ModelStreamObserver {

        /** 这个运行的取消令牌。 */
        private final CancellationToken cancellation;

        /** 模型尝试的记账接缝。 */
        private final ModelAttemptMonitor monitor;

        /** 这次摘要尝试的记录。 */
        private final RunAttemptRecorder.Attempt attempt;

        /**
         * 用取消令牌、尝试记账与尝试记录构造。
         *
         * @param cancellation 取消令牌
         * @param monitor      模型尝试的记账接缝
         * @param attempt      这次尝试的记录
         */
        QuietObserver(CancellationToken cancellation, ModelAttemptMonitor monitor,
                RunAttemptRecorder.Attempt attempt) {
            this.cancellation = cancellation;
            this.monitor = monitor;
            this.attempt = attempt;
        }

        /**
         * 摘要内容不推送给订阅者，但要收进尝试记录。
         *
         * @param text 文本增量
         */
        @Override
        public void onDelta(String text) {
            attempt.append(text);
        }

        /**
         * 摘要调用不需要定时唤醒。
         *
         * @return 零
         */
        @Override
        public long idleMillis() {
            return 0L;
        }

        /**
         * 摘要调用不落进度。
         */
        @Override
        public void onIdle() {
        }

        /**
         * 运行是否已经请求取消。接口说明见模型流观察者。
         *
         * @return 已请求取消时为 true
         */
        @Override
        public boolean cancelled() {
            return cancellation.isCancelled();
        }

        /**
         * 这一次模型调用的三种超时。接口说明见模型流观察者。
         *
         * @return 超时配置
         */
        @Override
        public ModelCallLimits limits() {
            return monitor.limits();
        }

        /**
         * 内核的单调时钟读数。接口说明见模型流观察者。
         *
         * @return 纳秒数
         */
        @Override
        public long nanoTime() {
            return monitor.nanoTime();
        }

        /**
         * 一次模型尝试结束。接口说明见模型流观察者。
         *
         * @param report 尝试记账
         */
        @Override
        public void attemptFinished(ModelCallReport report) {
            attempt.finish(report);
            monitor.attemptFinished(report);
        }
    }

    /**
     * 一个只读节点准备好的执行：工作线程任务，或准备阶段的失败说明。
     *
     * @param worker  工作线程任务，失败时为空
     * @param failure 准备阶段的失败说明，成功时为空
     * @author liushuo
     * @date 2026/12/09
     */
    private record DagPrepared(Callable<DagNodeResult> worker, String failure) {
    }

    /**
     * 一个 DAG 节点的执行结果，由工作线程产生，只回到调度线程才提交。
     *
     * @param nodeId         节点标识
     * @param status         节点终态
     * @param output         输出正文
     * @param usage          节点用量
     * @param error          错误说明
     * @param durationMillis 执行耗时毫秒数
     * @param retryable      失败是否还能按节点重试策略重试；不可重试的失败直接进入终态
     * @author liushuo
     * @date 2026/12/09
     */
    private record DagNodeResult(String nodeId, ToolStatus status, String output, Usage usage, String error,
            long durationMillis, boolean retryable) {

        /**
         * 一次成功的节点结果。
         *
         * @param nodeId         节点标识
         * @param output         输出正文
         * @param usage          节点用量
         * @param durationMillis 执行耗时毫秒数
         * @return 成功结果
         */
        static DagNodeResult succeeded(String nodeId, String output, Usage usage, long durationMillis) {
            return new DagNodeResult(nodeId, ToolStatus.SUCCEEDED, output, usage, "", durationMillis, false);
        }
    }

    /**
     * 一个在途只读节点：任务凭据与它自己的取消令牌。
     *
     * @param future 任务凭据
     * @param token  节点取消令牌
     * @author liushuo
     * @date 2026/12/09
     */
    private record DagFlight(Future<DagNodeResult> future, DagNodeCancellation token) {
    }

    /**
     * 在写节点之前收完在途只读节点的结果：累计后的运行与是否失去执行权。
     *
     * @param run  累计后的运行
     * @param lost 是否在提交时失去执行权
     * @author liushuo
     * @date 2026/12/09
     */
    private record DagDrain(Run run, boolean lost) {
    }

    /**
     * 一个写节点的执行结果：累计后的运行、是否失去执行权与是否已经挂起收尾。
     *
     * @param run     累计后的运行
     * @param lost    是否在提交时失去执行权
     * @param settled 是否已经挂起或收尾，不再继续调度
     * @author liushuo
     * @date 2026/12/09
     */
    private record DagWritten(Run run, boolean lost, boolean settled) {
    }

    /**
     * 写节点的审批闸结果：继续执行、已挂起、已拒绝、已过期或已经失去执行权。
     *
     * @param state    闸的状态
     * @param approval 已裁决的审批，拒绝与过期时非空
     * @author liushuo
     * @date 2026/12/09
     */
    private record DagGate(State state, ApprovalRecord approval) {

        /**
         * 可以继续执行。
         *
         * @return 继续执行
         */
        static DagGate proceed() {
            return new DagGate(State.PROCEED, null);
        }

        /**
         * 运行已经挂起等待审批。
         *
         * @return 已挂起
         */
        static DagGate suspended() {
            return new DagGate(State.SUSPENDED, null);
        }

        /**
         * 审批拒绝，节点不执行。
         *
         * @param approval 已拒绝的审批
         * @return 已拒绝
         */
        static DagGate rejected(ApprovalRecord approval) {
            return new DagGate(State.REJECTED, approval);
        }

        /**
         * 审批过期，节点不执行。
         *
         * @param approval 已过期的审批
         * @return 已过期
         */
        static DagGate expired(ApprovalRecord approval) {
            return new DagGate(State.EXPIRED, approval);
        }

        /**
         * 过闸被拒，已经失去执行权。
         *
         * @return 已失去执行权
         */
        static DagGate lost() {
            return new DagGate(State.LOST, null);
        }

        /**
         * 写节点审批闸的状态。
         */
        enum State {

            /** 可以继续执行。 */
            PROCEED,

            /** 运行已挂起等待审批。 */
            SUSPENDED,

            /** 审批拒绝，节点没有执行。 */
            REJECTED,

            /** 审批过期，节点没有执行。 */
            EXPIRED,

            /** 过闸被拒，已经失去执行权。 */
            LOST
        }
    }

    /**
     * 一个 DAG 节点的取消令牌：自己的批次可以取消，运行取消也会立即让它看到。
     */
    private static final class DagNodeCancellation implements CancellationToken {

        /** 所属运行或批次是否已经取消。 */
        private volatile boolean cancelled;

        /** 运行级取消令牌。 */
        private final CancellationToken parent;

        /**
         * 用运行级取消令牌构造。
         *
         * @param parent 运行级取消令牌
         */
        DagNodeCancellation(CancellationToken parent) {
            this.parent = Objects.requireNonNull(parent, "取消令牌不能为空");
        }

        /**
         * 取消这个节点自己的执行。重复调用无副作用。
         */
        void cancel() {
            cancelled = true;
        }

        /**
         * 是否已经请求取消。接口说明见取消令牌。
         *
         * @return 已请求取消时为 true
         */
        @Override
        public boolean isCancelled() {
            return cancelled || parent.isCancelled();
        }

        /**
         * 取消原因。接口说明见取消令牌。
         *
         * @return 原因，没有时为空
         */
        @Override
        public Optional<String> reason() {
            return parent.reason();
        }
    }

    /**
     * DAG 模型节点的观察者：不推送增量与进度，只把取消令牌、超时与单调时钟交给模型调用。
     */
    private static final class DagNodeObserver implements ModelStreamObserver {

        /** 这个节点的取消令牌。 */
        private final CancellationToken cancellation;

        /** 模型调用的三种超时。 */
        private final ModelCallLimits limits;

        /** 内核时钟。 */
        private final Clock clock;

        /** 模型尝试的记账接缝。 */
        private final ModelAttemptMonitor monitor;

        /**
         * 用取消令牌、超时、时钟与尝试记账构造。
         *
         * @param cancellation 取消令牌
         * @param limits       模型调用的三种超时
         * @param clock        内核时钟
         * @param monitor      模型尝试的记账接缝
         */
        DagNodeObserver(CancellationToken cancellation, ModelCallLimits limits, Clock clock,
                ModelAttemptMonitor monitor) {
            this.cancellation = cancellation;
            this.limits = limits;
            this.clock = clock;
            this.monitor = monitor;
        }

        /**
         * DAG 模型节点不向宿主推送文本增量。
         *
         * @param text 文本增量
         */
        @Override
        public void onDelta(String text) {
        }

        /**
         * 不需要定时唤醒。
         *
         * @return 零
         */
        @Override
        public long idleMillis() {
            return 0L;
        }

        /**
         * 不落生成中进度。
         */
        @Override
        public void onIdle() {
        }

        /**
         * 节点是否已经请求取消。接口说明见模型流观察者。
         *
         * @return 已请求取消时为 true
         */
        @Override
        public boolean cancelled() {
            return cancellation.isCancelled();
        }

        /**
         * 这一次模型调用的三种超时。接口说明见模型流观察者。
         *
         * @return 超时配置
         */
        @Override
        public ModelCallLimits limits() {
            return limits;
        }

        /**
         * 内核的单调时钟读数。接口说明见模型流观察者。
         *
         * @return 纳秒数
         */
        @Override
        public long nanoTime() {
            return clock.nanoTime();
        }

        /**
         * 一次模型尝试结束：折算成本并发出遥测。接口说明见模型流观察者。
         *
         * @param report 尝试记账
         */
        @Override
        public void attemptFinished(ModelCallReport report) {
            monitor.attemptFinished(report);
        }
    }
}
