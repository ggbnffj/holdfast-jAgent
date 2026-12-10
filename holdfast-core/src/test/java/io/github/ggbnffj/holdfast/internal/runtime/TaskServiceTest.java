package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.TaskHandle;
import io.github.ggbnffj.holdfast.TaskReplay;
import io.github.ggbnffj.holdfast.TaskSpec;
import io.github.ggbnffj.holdfast.TaskView;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 任务门面的运行时契约：创建、查询、取消、视图派生与作用域隔离。
 *
 * 测试接缝说明：
 * 手动执行器掌握运行时机，内存存储与虚拟时钟让视图的派生不依赖真实时延。任务只组合会话与运行，
 * 这里断言的是门面把任务头、运行状态与作用域正确串起来的外部行为。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Timeout(30)
class TaskServiceTest {

    /** 智能体键。 */
    private static final String AGENT_KEY = "assistant";

    /** 调用者。 */
    private static final String CALLER = "alice";

    /** 模型渠道。 */
    private static final String CHANNEL = "default";

    /** 用户输入。 */
    private static final String QUESTION = "你好";

    /** 目标。 */
    private static final String GOAL = "完成一次问答";

    /** 验收条件。 */
    private static final String ACCEPTANCE = "回答存在且可读";

    /** 作用域一。 */
    private static final String TENANT_A = "tenant-a";

    /** 作用域二。 */
    private static final String TENANT_B = "tenant-b";

    /** 回答。 */
    private static final String ANSWER = "回答";

    /** 取消原因。 */
    private static final String CANCEL_REASON = "改主意了";

    /** 墙钟预算。 */
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);

    /** token 预算。 */
    private static final long TOKEN_BUDGET = 40000L;

    /** 回合上限。 */
    private static final int MAX_TURNS = 12;

    /** 工具调用上限。 */
    private static final int MAX_TOOL_CALLS = 40;

    /** 查询上限。 */
    private static final int VIEW_LIMIT = 10;

    /** 虚拟时钟。 */
    private final VirtualClock clock = new VirtualClock();

    /** 手动执行器。 */
    private final ManualExecutor executor = new ManualExecutor();

    /** 假模型。 */
    private final ScriptedFakeModel model = new ScriptedFakeModel();

    /** 内存执行存储。 */
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    /** 智能体定义。 */
    private final AgentDefinition definition = AgentDefinition.builder()
            .key(AGENT_KEY)
            .systemPrompt("你是助理。")
            .modelChannel(CHANNEL)
            .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
            .build();

    @Test
    void shouldCreateAOneToOneTaskAndDeriveCompletedStatus() {
        model.willReply(ANSWER, new Usage(2, 3));
        Kernel kernel = kernel();
        try {
            TaskService tasks = new TaskService(kernel);
            TaskHandle handle = tasks.open(new TaskSpec(AGENT_KEY, CALLER, GOAL, ACCEPTANCE, TENANT_A));

            assertThat(handle.taskId()).isNotBlank();
            assertThat(store.taskBySession(handle.sessionId())).isPresent();
            handle.send(Message.of(QUESTION));
            executor.runAll();

            TaskView view = handle.view();
            assertThat(view.status()).isEqualTo(TaskView.Status.COMPLETED);
            assertThat(view.currentRun()).isNull();
            assertThat(view.queuedRuns()).isEmpty();
            assertThat(view.latestFailedRun()).isNull();
            assertThat(view.replayRunId()).isNull();
            assertThat(view.recentRuns()).hasSize(1);
            assertThat(view.pendingApprovals()).isZero();
            assertThat(view.pendingReconciliations()).isZero();
            assertThat(tasks.task(handle.taskId()).sessionId()).isEqualTo(handle.sessionId());
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldDeriveActiveForAQueuedRunAndCancelTheTask() {
        Kernel kernel = kernel();
        try {
            TaskService tasks = new TaskService(kernel);
            TaskHandle handle = tasks.open(new TaskSpec(AGENT_KEY, CALLER, GOAL, ACCEPTANCE, TENANT_A));
            handle.send(Message.of(QUESTION));
            handle.send(Message.of(QUESTION));

            TaskView queued = handle.view();
            assertThat(queued.status()).isEqualTo(TaskView.Status.ACTIVE);
            assertThat(queued.queuedRuns()).hasSize(2);
            assertThat(queued.queuedRuns()).extracting(RunRecord::status)
                    .containsOnly(RunStatus.QUEUED);

            TaskView cancelled = handle.cancel(CANCEL_REASON);
            assertThat(cancelled.status()).isEqualTo(TaskView.Status.CANCELLED);
            assertThat(cancelled.queuedRuns()).isEmpty();
            assertThat(store.taskBySession(handle.sessionId()).orElseThrow().closedAt()).isNotNull();
            assertThat(store.runsBySession(handle.sessionId(), VIEW_LIMIT))
                    .extracting(RunRecord::status).containsOnly(RunStatus.CANCELLED);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldPreferFailedOverCompletedAndExposeTheReplayEntry() {
        model.willReply(ANSWER).willFail(ModelErrorCategory.INVALID_REQUEST);
        Kernel kernel = kernel();
        try {
            TaskService tasks = new TaskService(kernel);
            TaskHandle handle = tasks.open(new TaskSpec(AGENT_KEY, CALLER, GOAL, ACCEPTANCE, TENANT_A));
            handle.send(Message.of(QUESTION));
            executor.runAll();
            handle.send(Message.of(QUESTION));
            executor.runAll();

            TaskView view = handle.view();
            assertThat(view.status()).isEqualTo(TaskView.Status.FAILED);
            assertThat(view.latestFailedRun()).isNotNull();
            assertThat(view.replayRunId()).isEqualTo(view.latestFailedRun().runId());
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldIsolateTasksByScope() {
        Kernel kernel = kernel();
        try {
            TaskService tasks = new TaskService(kernel);
            TaskHandle first = tasks.open(new TaskSpec(AGENT_KEY, CALLER, GOAL, ACCEPTANCE, TENANT_A));
            TaskHandle second = tasks.open(new TaskSpec(AGENT_KEY, CALLER, GOAL, ACCEPTANCE, TENANT_B));

            assertThat(tasks.views(TENANT_A, VIEW_LIMIT)).extracting(TaskView::task)
                    .extracting(task -> task.taskId()).containsExactly(first.taskId());
            assertThat(tasks.views(TENANT_B, VIEW_LIMIT)).extracting(TaskView::task)
                    .extracting(task -> task.taskId()).containsExactly(second.taskId());
            assertThatThrownBy(() -> tasks.views(" ", VIEW_LIMIT)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> tasks.task("missing")).isInstanceOf(NoSuchElementException.class);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldCarryTheTaskScopeIntoEveryRun() {
        model.willReply(ANSWER, new Usage(2, 3));
        Kernel kernel = kernel();
        try {
            TaskService tasks = new TaskService(kernel);
            TaskHandle handle = tasks.open(new TaskSpec(AGENT_KEY, CALLER, GOAL, ACCEPTANCE, TENANT_A));
            handle.send(Message.of(QUESTION));
            executor.runAll();

            assertThat(store.runsBySession(handle.sessionId(), VIEW_LIMIT))
                    .extracting(RunRecord::scopeRef).containsOnly(TENANT_A);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldDeriveStatusFromTheLatestRunInsteadOfHistoricalFailures() {
        model.willReply(ANSWER).willFail(ModelErrorCategory.INVALID_REQUEST).willReply(ANSWER);
        Kernel kernel = kernel();
        try {
            TaskService tasks = new TaskService(kernel);
            TaskHandle handle = tasks.open(new TaskSpec(AGENT_KEY, CALLER, GOAL, ACCEPTANCE, TENANT_A));
            handle.send(Message.of(QUESTION));
            executor.runAll();
            handle.send(Message.of(QUESTION));
            executor.runAll();
            handle.send(Message.of(QUESTION));
            executor.runAll();

            TaskView view = handle.view();
            assertThat(view.status()).isEqualTo(TaskView.Status.COMPLETED);
            assertThat(view.latestFailedRun()).isNotNull();
            assertThat(view.replayRunId()).isEqualTo(view.latestFailedRun().runId());
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldReturnNoQueuedRunsWhenTheTaskIsEmpty() {
        Kernel kernel = kernel();
        try {
            TaskService tasks = new TaskService(kernel);
            TaskView view = tasks.open(new TaskSpec(AGENT_KEY, CALLER, GOAL, ACCEPTANCE, TENANT_A)).view();

            assertThat(view.status()).isEqualTo(TaskView.Status.ACTIVE);
            assertThat(view.currentRun()).isNull();
            assertThat(view.queuedRuns()).isEmpty();
            assertThat(view.latestFailedRun()).isNull();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldReplayTheLatestFailedRunAndKeepTaskHistoryOutsideTheReplaySession() {
        model.willReply(ANSWER, new Usage(2, 3)).willFail(ModelErrorCategory.INVALID_REQUEST);
        Kernel kernel = kernel();
        try {
            TaskService tasks = new TaskService(kernel);
            TaskHandle handle = tasks.open(new TaskSpec(AGENT_KEY, CALLER, GOAL, ACCEPTANCE, TENANT_A));
            handle.send(Message.of(QUESTION));
            executor.runAll();
            handle.send(Message.of(QUESTION));
            executor.runAll();
            RunRecord failed = handle.view().latestFailedRun();

            TaskReplay replay = handle.replay(ReplayMode.FULL);

            assertThat(replay.report().completed()).isTrue();
            assertThat(replay.report().originalRunId()).isEqualTo(failed.runId());
            assertThat(replay.report().status()).isEqualTo(RunStatus.FAILED);
            assertThat(replay.report().entriesMatch()).isTrue();
            assertThat(replay.view().recentRuns()).hasSize(2);
            assertThat(replay.view().recentRuns()).extracting(RunRecord::runId).contains(failed.runId());
            assertThat(replay.view().latestFailedRun().runId()).isEqualTo(failed.runId());
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRejectTaskReplayWhenTheFailedRunScopeDiffersFromTheTaskScope() {
        model.willFail(ModelErrorCategory.INVALID_REQUEST);
        Kernel kernel = kernel();
        try {
            TaskService tasks = new TaskService(kernel);
            TaskHandle handle = tasks.open(new TaskSpec(AGENT_KEY, CALLER, GOAL, ACCEPTANCE, TENANT_A));
            kernel.admit(kernel.session(handle.sessionId()), QUESTION, null, BusyPolicy.FOLLOW_UP, TENANT_B);
            executor.runAll();
            assertThat(handle.view().latestFailedRun()).isNotNull();

            assertThatThrownBy(() -> handle.replay(ReplayMode.FULL))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("作用域");
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRejectTaskReplayWhenNoRunHasFailed() {
        Kernel kernel = kernel();
        try {
            TaskHandle handle = new TaskService(kernel)
                    .open(new TaskSpec(AGENT_KEY, CALLER, GOAL, ACCEPTANCE, TENANT_A));

            assertThatThrownBy(() -> handle.replay(ReplayMode.FULL))
                    .isInstanceOf(NoSuchElementException.class)
                    .hasMessageContaining("没有失败的运行");
        } finally {
            kernel.shutdown();
        }
    }

    /**
     * 构造一个不自动巡检、由手动执行器推进的内核。
     *
     * @return 内核
     */
    private Kernel kernel() {
        return Kernel.builder()
                .executionStore(store)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL, model)
                .agent(definition)
                .build();
    }
}
