package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.TaskClient;
import io.github.ggbnffj.holdfast.TaskHandle;
import io.github.ggbnffj.holdfast.TaskReplay;
import io.github.ggbnffj.holdfast.TaskSpec;
import io.github.ggbnffj.holdfast.TaskView;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.ReconciliationRecord;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.TaskRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * 任务门面的实现：在现有会话与运行路径之上建立任务头，并从运行派生任务视图。
 *
 * 职责说明：
 * 创建任务先打开会话，再在会话上绑定任务；发消息复用会话受理，取消先登记任务关闭，再逐个取消活动与排队中的运行。
 * 任务没有独立状态机，视图状态按已取消、失败、活跃、已完成的优先级从运行派生，历史运行不改写。
 *
 * 约束说明：
 * 只在门面层做组合，不另开执行路径。按作用域查询必须带作用域，不提供全库列表。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public final class TaskService implements TaskClient {

    /** 一个任务视图最多回看的运行数。 */
    private static final int VIEW_RUN_LIMIT = 200;

    /** 任务标识不存在时报告的原因。 */
    private static final String TASK_ABSENT = "任务不存在：";

    /** 任务没有失败运行时报告的原因。 */
    private static final String NO_FAILED_RUN = "任务没有失败的运行可回放：";

    /** 任务作用域与失败运行作用域不一致时报告的原因。 */
    private static final String SCOPE_MISMATCH = "任务作用域与失败运行的作用域不一致";

    /** 管理类查询缺少作用域时报告的原因。 */
    private static final String SCOPE_REQUIRED = "任务查询必须带作用域引用";

    /** 返回条数不是正数时报告的原因。 */
    private static final String LIMIT_INVALID = "最多返回几个必须是正数，实际是 ";

    /** 内核，任务的会话与运行都从这里进入。 */
    private final Kernel kernel;

    /**
     * 用内核构造。
     *
     * @param kernel 内核
     */
    public TaskService(Kernel kernel) {
        this.kernel = Objects.requireNonNull(kernel, "内核不能为空");
    }

    /**
     * 创建任务：先打开会话，再在会话上绑定任务。接口说明见任务门面。
     */
    @Override
    public TaskHandle open(TaskSpec spec) {
        Objects.requireNonNull(spec, "任务规格不能为空");
        AgentSession session = kernel.open(SessionSpec.of(spec.agentKey(), spec.callerRef()));
        Instant now = kernel.clock().now();
        TaskRecord task = kernel.store().createTask(session.sessionId(), spec.agentKey(), spec.callerRef(),
                spec.scopeRef(), spec.goal(), spec.acceptance(), now);
        return new DefaultTaskHandle(this, task);
    }

    /**
     * 按任务标识取句柄。接口说明见任务门面。
     */
    @Override
    public TaskHandle task(String taskId) {
        return new DefaultTaskHandle(this, requireTask(taskId));
    }

    /**
     * 按作用域查询任务视图。接口说明见任务门面。
     */
    @Override
    public List<TaskView> views(String scopeRef, int limit) {
        String scope = requireScope(scopeRef);
        if (limit < 1) {
            throw new IllegalArgumentException(LIMIT_INVALID + limit);
        }
        List<TaskRecord> tasks = kernel.store().tasks(scope, limit);
        List<TaskView> views = new ArrayList<>(tasks.size());
        for (TaskRecord task : tasks) {
            views.add(view(task));
        }
        return views;
    }

    /**
     * 读取一个任务的视图。
     *
     * @param taskId 任务标识
     * @return 任务视图
     * @throws NoSuchElementException 任务不存在
     */
    TaskView view(String taskId) {
        return view(requireTask(taskId));
    }

    /**
     * 取消一个任务：登记任务关闭，再取消活动与排队中的运行。重复调用是幂等的。
     *
     * @param taskId 任务标识
     * @param reason 取消原因
     * @return 取消后的任务视图
     * @throws NoSuchElementException 任务不存在
     */
    TaskView cancel(String taskId, String reason) {
        Objects.requireNonNull(reason, "取消原因不能为空");
        TaskRecord task = requireTask(taskId);
        kernel.store().closeTask(task.taskId(), kernel.clock().now());
        for (RunRecord run : kernel.store().runsBySession(task.sessionId(), VIEW_RUN_LIMIT)) {
            if (!run.status().terminal()) {
                kernel.cancel(run.runId(), reason);
            }
        }
        return view(task);
    }

    /**
     * 回放任务最近失败的运行。
     *
     * @param taskId 任务标识
     * @param mode   回放模式
     * @return 回放后的任务视图与回放报告
     * @throws NoSuchElementException 任务不存在，或任务没有失败的运行可回放
     */
    TaskReplay replay(String taskId, ReplayMode mode) {
        Objects.requireNonNull(mode, "回放模式不能为空");
        TaskRecord task = requireTask(taskId);
        TaskView before = view(task);
        RunRecord failed = before.latestFailedRun();
        if (failed == null) {
            throw new NoSuchElementException(NO_FAILED_RUN + taskId);
        }
        String taskScope = task.scopeRef();
        if (taskScope != null && !taskScope.isBlank() && !taskScope.equals(failed.scopeRef())) {
            throw new IllegalArgumentException(SCOPE_MISMATCH);
        }
        ReplayReport report = kernel.replay(failed.runId(), mode);
        return new TaskReplay(view(requireTask(taskId)), report);
    }

    /**
     * 由任务记录派生视图。
     *
     * @param task 任务记录
     * @return 任务视图
     */
    private TaskView view(TaskRecord task) {
        List<RunRecord> runs = kernel.store().runsBySession(task.sessionId(), VIEW_RUN_LIMIT);
        RunRecord current = null;
        RunRecord latestFailed = null;
        List<RunRecord> queued = new ArrayList<>();
        int pendingApprovals = 0;
        int pendingReconciliations = 0;
        for (RunRecord run : runs) {
            if (current == null && (run.status() == RunStatus.RUNNING || run.status() == RunStatus.WAITING)) {
                current = run;
            }
            if (latestFailed == null && run.status() == RunStatus.FAILED) {
                latestFailed = run;
            }
            if (run.status() == RunStatus.QUEUED) {
                queued.add(run);
            }
            pendingApprovals += pendingApprovals(run.runId());
            if (awaitingReconciliation(run)) {
                pendingReconciliations++;
            }
        }
        for (int low = 0, high = queued.size() - 1; low < high; low++, high--) {
            RunRecord swap = queued.get(low);
            queued.set(low, queued.get(high));
            queued.set(high, swap);
        }
        RunId replayRunId = latestFailed == null ? null : latestFailed.runId();
        return new TaskView(task, status(task, runs), current, queued, latestFailed, replayRunId, runs,
                pendingApprovals, pendingReconciliations);
    }

    /**
     * 一次运行的待确认审批数。
     *
     * @param runId 运行标识
     * @return 待确认审批数
     */
    private int pendingApprovals(RunId runId) {
        int pending = 0;
        for (ApprovalRecord approval : kernel.store().approvals(runId)) {
            if (ApprovalStatus.fromCode(approval.status()) == ApprovalStatus.PENDING) {
                pending++;
            }
        }
        return pending;
    }

    /**
     * 一次运行是否还在等人工对账。
     *
     * @param run 运行记录
     * @return 等待人工对账时为 true
     */
    private boolean awaitingReconciliation(RunRecord run) {
        if (run.status() != RunStatus.FAILED || run.finishCause() != FinishCause.RECONCILIATION_REQUIRED) {
            return false;
        }
        List<ReconciliationRecord> decisions = kernel.store().reconciliations(run.runId());
        for (ToolLedgerRecord ledger : kernel.store().toolCalls(run.runId())) {
            if (ledger.status() != ToolLedgerStatus.DISPATCHING || ledger.riskLevel() == RiskLevel.READ_ONLY
                    || ledger.replaySafe() || decided(decisions, ledger.callId())) {
                continue;
            }
            return true;
        }
        return false;
    }

    /**
     * 这次调用是否已经有人工裁决。
     *
     * @param decisions 已有的裁决
     * @param callId    调用标识
     * @return 已有裁决时为 true
     */
    private static boolean decided(List<ReconciliationRecord> decisions, String callId) {
        for (ReconciliationRecord decision : decisions) {
            if (decision.callId().equals(callId)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 按固定优先级派生任务状态：已取消、失败、活跃、已完成。
     *
     * 任务关闭时直接是已取消；否则取最近一次运行，按它的状态派生，历史失败的运行不会让任务永久失败。
     *
     * @param task 任务记录
     * @param runs 任务的运行，按受理时间倒序
     * @return 派生状态
     */
    private static TaskView.Status status(TaskRecord task, List<RunRecord> runs) {
        if (task.closedAt() != null) {
            return TaskView.Status.CANCELLED;
        }
        if (runs.isEmpty()) {
            return TaskView.Status.ACTIVE;
        }
        RunRecord latest = runs.get(0);
        return switch (latest.status()) {
            case CANCELLED -> TaskView.Status.CANCELLED;
            case FAILED -> TaskView.Status.FAILED;
            case COMPLETED -> TaskView.Status.COMPLETED;
            default -> TaskView.Status.ACTIVE;
        };
    }

    /**
     * 按标识读任务记录。
     *
     * @param taskId 任务标识
     * @return 任务记录
     * @throws NoSuchElementException 任务不存在
     */
    private TaskRecord requireTask(String taskId) {
        Objects.requireNonNull(taskId, "任务标识不能为空");
        return kernel.store().task(taskId)
                .orElseThrow(() -> new NoSuchElementException(TASK_ABSENT + taskId));
    }

    /**
     * 校验管理类查询的作用域。
     *
     * @param scopeRef 作用域引用
     * @return 原样的作用域引用
     * @throws IllegalArgumentException 作用域缺失或为空白
     */
    private static String requireScope(String scopeRef) {
        if (scopeRef == null || scopeRef.isBlank()) {
            throw new IllegalArgumentException(SCOPE_REQUIRED);
        }
        return scopeRef;
    }

    /**
     * 默认任务句柄：持有任务记录，发消息与取消都回到任务服务。
     *
     * @author liushuo
     * @date 2026/12/08
     */
    private static final class DefaultTaskHandle implements TaskHandle {

        /** 任务服务。 */
        private final TaskService service;

        /** 任务记录。 */
        private final TaskRecord task;

        /**
         * 用任务服务与任务记录构造。
         *
         * @param service 任务服务
         * @param task    任务记录
         */
        private DefaultTaskHandle(TaskService service, TaskRecord task) {
            this.service = service;
            this.task = task;
        }

        /**
         * 任务标识。接口说明见任务句柄。
         */
        @Override
        public String taskId() {
            return task.taskId();
        }

        /**
         * 任务绑定的会话标识。接口说明见任务句柄。
         */
        @Override
        public SessionId sessionId() {
            return task.sessionId();
        }

        /**
         * 向任务发一条消息。接口说明见任务句柄。
         */
        @Override
        public RunHandle send(Message message) {
            Objects.requireNonNull(message, "消息不能为空");
            SessionRecord session = service.kernel.session(task.sessionId());
            return service.kernel.admit(session, message.text(), message.requestId(), message.whenBusy(),
                    task.scopeRef());
        }

        /**
         * 取消任务。接口说明见任务句柄。
         */
        @Override
        public TaskView cancel(String reason) {
            return service.cancel(task.taskId(), reason);
        }

        /**
         * 读取任务视图。接口说明见任务句柄。
         */
        @Override
        public TaskView view() {
            return service.view(task.taskId());
        }

        /**
         * 回放任务最近失败的运行。接口说明见任务句柄。
         */
        @Override
        public TaskReplay replay(ReplayMode mode) {
            return service.replay(task.taskId(), mode);
        }
    }
}
