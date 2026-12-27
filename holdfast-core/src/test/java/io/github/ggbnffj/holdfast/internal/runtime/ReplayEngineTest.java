package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.approval.ApprovalNotifier;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalRequest;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 回放器的端到端测试：三种模式、写工具阻断、材料校验、临时会话隔离与不占配额、不触发通知。
 *
 * 测试接缝说明：
 * 从门面驱动一次原运行，再直接调用内核内部的回放入口，断言报告与存储事实。模型与工具都用脚本替身，
 * 执行器同步运行，所以不需要等待真实时延；配额用量与审批通知用存储与通知器的事实核对。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Timeout(30)
class ReplayEngineTest {

    /** 智能体键。 */
    private static final String AGENT_KEY = "assistant";

    /** 调用者标识。 */
    private static final String CALLER = "alice";

    /** 模型渠道。 */
    private static final String CHANNEL = "default";

    /** 用户问题。 */
    private static final String QUESTION = "查一下";

    /** 最终回答。 */
    private static final String ANSWER = "最终回答";

    /** 第一回合的用量。 */
    private static final Usage FIRST_USAGE = new Usage(5, 2);

    /** 第二回合的用量。 */
    private static final Usage SECOND_USAGE = new Usage(7, 3);

    /** 回显工具的参数。 */
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";

    /** 一次运行的墙钟时限。 */
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);

    /** 每会话排队上限。 */
    private static final int QUEUE_LIMIT = 8;

    /** 最大回合数。 */
    private static final int MAX_TURNS = 12;

    /** 最大工具调用数。 */
    private static final int MAX_TOOL_CALLS = 40;

    /** token 预算。 */
    private static final long TOKEN_BUDGET = 40000L;

    /** 启用的配额策略。 */
    private static final QuotaPolicy QUOTA_POLICY = new QuotaPolicy(true, Duration.ofDays(1), 100, 1_000_000L,
            10, 1024L, Duration.ofDays(90), false);

    /** 虚拟时钟。 */
    private final VirtualClock clock = new VirtualClock();

    /** 内存执行存储。 */
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    /** 假工具。 */
    private final FakeTools tools = new FakeTools();

    /** 脚本化假模型。 */
    private final ScriptedFakeModel model = new ScriptedFakeModel();

    /** 计数通知器。 */
    private final CountingNotifier notifier = new CountingNotifier();

    /** 记录回放标记的遥测。 */
    private final RecordingTelemetry telemetry = new RecordingTelemetry();

    /** 记录预占与结算的配额存储。 */
    private final RecordingQuotaStore quotaStore = new RecordingQuotaStore();

    /** 智能体定义。 */
    private final AgentDefinition definition = definition();

    /** 本次用例的内核。 */
    private Kernel kernel;

    /** 原会话。 */
    private AgentSession session;

    /**
     * 建内核并打开一个会话。
     */
    @BeforeEach
    void startKernel() {
        kernel = buildKernel(null);
        session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
    }

    /**
     * 用给定审批策略构建内核；策略为空时使用内核默认策略。
     *
     * @param policy 审批策略，可空
     * @return 内核
     */
    private Kernel buildKernel(ApprovalPolicy policy) {
        Kernel.Builder builder = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(Runnable::run)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .approvalNotifier(notifier)
                .telemetry(telemetry)
                .quota(QUOTA_POLICY, quotaStore)
                .model(CHANNEL, model)
                .agent(definition);
        if (policy != null) {
            builder.approvalPolicy(policy);
        }
        return builder.build();
    }

    /**
     * 关掉内核。
     */
    @AfterEach
    void stopKernel() {
        if (kernel != null) {
            kernel.shutdown();
        }
    }

    @Test
    void shouldReplayFullModeWithRecordedOutputsAndKeepOriginalUntouched() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        RunHandle original = send();
        List<Entry> originalEntries = session.entries(0L);
        RunRecord originalRecord = store.run(original.runId()).orElseThrow();
        int modelRequests = model.requests().size();

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isTrue();
        assertThat(report.mode()).isEqualTo(ReplayMode.FULL);
        assertThat(report.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(report.finishCause()).isEqualTo(FinishCause.GOAL_REACHED);
        assertThat(report.usage()).isEqualTo(FIRST_USAGE.plus(SECOND_USAGE));
        assertThat(report.entriesMatch()).isTrue();
        assertThat(report.entryDifferences()).isEmpty();
        assertThat(report.toolCalls()).singleElement().satisfies(replayed -> {
            assertThat(replayed.source()).isEqualTo(ReplayReport.ToolResultSource.RECORDED);
            assertThat(replayed.recordedStatus()).isEqualTo(ToolStatus.SUCCEEDED);
            assertThat(replayed.replayedStatus()).isEqualTo(ToolStatus.SUCCEEDED);
            assertThat(replayed.paired()).isTrue();
        });
        assertThat(tools.calls()).isEqualTo(1);
        assertThat(model.requests()).hasSize(modelRequests);
        assertThat(session.entries(0L)).isEqualTo(originalEntries);
        assertThat(store.run(original.runId())).contains(originalRecord);
        SessionRecord replaySession = store.session(report.replaySessionId()).orElseThrow();
        assertThat(replaySession.ownerRef()).startsWith(ReplayEngine.MARK);
        RunRecord replayRun = store.run(report.replayRunId()).orElseThrow();
        assertThat(replayRun.scopeRef()).startsWith(ReplayEngine.MARK);
        assertThat(replayRun.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(store.entries(report.replaySessionId(), 0L)).allSatisfy(entry ->
                assertThat(entry.runId()).isEqualTo(report.replayRunId()));
    }

    @Test
    void shouldReplayASecondRunInTheSameSessionWithoutSessionEntryNoise() {
        model.willReply("第一次", FIRST_USAGE);
        send();
        model.willReply("第二次", SECOND_USAGE);
        RunHandle second = send();

        ReplayReport report = kernel.replay(second.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isTrue();
        assertThat(report.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(report.entriesMatch()).isTrue();
        assertThat(report.entryDifferences()).isEmpty();
        assertThat(session.entries(0L)).filteredOn(entry -> entry.runId().equals(second.runId()))
                .extracting(Entry::type).doesNotContain(EntryType.SESSION_CREATED);
    }

    @Test
    void shouldReplayHalfModeWithRealModelAndRecordedToolResults() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        RunHandle original = send();
        int toolCalls = tools.calls();
        int modelRequests = model.requests().size();
        model.willCallTools(List.of(call("live-1", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.HALF);

        assertThat(report.completed()).isTrue();
        assertThat(report.mode()).isEqualTo(ReplayMode.HALF);
        assertThat(report.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(report.toolCalls()).singleElement().satisfies(replayed -> {
            assertThat(replayed.callId()).isEqualTo("live-1");
            assertThat(replayed.source()).isEqualTo(ReplayReport.ToolResultSource.RECORDED);
            assertThat(replayed.recordedStatus()).isEqualTo(ToolStatus.SUCCEEDED);
            assertThat(replayed.replayedStatus()).isEqualTo(ToolStatus.SUCCEEDED);
            assertThat(replayed.paired()).isTrue();
        });
        assertThat(tools.calls()).isEqualTo(toolCalls);
        assertThat(model.requests()).hasSize(modelRequests + 2);
        assertThat(report.entriesMatch()).isFalse();
    }

    @Test
    void shouldReplayARecordedWriteWithoutExecutingIt() {
        model.willCallTools(List.of(call("w1", "writeFree", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        RunHandle original = send();
        assertThat(tools.calls()).isEqualTo(1);

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isTrue();
        assertThat(report.entriesMatch()).isTrue();
        assertThat(report.toolCalls()).singleElement().satisfies(replayed -> {
            assertThat(replayed.toolName()).isEqualTo("writeFree");
            assertThat(replayed.source()).isEqualTo(ReplayReport.ToolResultSource.RECORDED);
            assertThat(replayed.recordedStatus()).isEqualTo(ToolStatus.SUCCEEDED);
        });
        assertThat(tools.calls()).isEqualTo(1);
    }

    @Test
    void shouldBlockWriteToolsInReadOnlyLiveReplay() {
        model.willReply(ANSWER, FIRST_USAGE);
        RunHandle original = send();
        int toolCalls = tools.calls();
        model.willCallTools(List.of(call("read-1", "echo", ARGUMENTS), call("write-1", "write", ARGUMENTS)),
                SECOND_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.READ_ONLY_LIVE);

        assertThat(report.completed()).isTrue();
        assertThat(report.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(report.toolCalls()).hasSize(2);
        ReplayReport.ToolReplay read = report.toolCalls().get(0);
        assertThat(read.source()).isEqualTo(ReplayReport.ToolResultSource.EXECUTED);
        assertThat(read.replayedStatus()).isEqualTo(ToolStatus.SUCCEEDED);
        ReplayReport.ToolReplay write = report.toolCalls().get(1);
        assertThat(write.source()).isEqualTo(ReplayReport.ToolResultSource.BLOCKED);
        assertThat(write.replayedStatus()).isEqualTo(ToolStatus.FAILED);
        assertThat(tools.calls()).isEqualTo(toolCalls + 1);
        assertThat(notifier.requestedCount()).isZero();
        assertThat(blockedResult(report)).contains("回放阻断");
    }

    @Test
    void shouldFailWhenReplayMaterialIsMissing() {
        SessionRecord foreign = store.createSession(AGENT_KEY, "bob", clock.now());
        RunId runId = store.admitRun(foreign.sessionId(), new ExecutionStore.RunDraft("bob", null,
                new ConfigSnapshotHash("missing-config"), QUESTION, clock.now()), QUEUE_LIMIT).run().runId();

        ReplayReport report = kernel.replay(runId, ReplayMode.FULL);

        assertThat(report.completed()).isFalse();
        assertThat(report.status()).isEqualTo(RunStatus.FAILED);
        assertThat(report.failureReason()).contains("配置快照缺失");
        assertThat(report.replayRunId()).isNull();
    }

    @Test
    void shouldFailWhenConfigHashDoesNotMatch() {
        model.willReply(ANSWER, FIRST_USAGE);
        RunHandle original = send();
        store.appendRunAttempt(new RunAttemptRecord(original.runId(), 90, CHANNEL, null, Usage.NONE,
                "other-config", null, Instant.EPOCH, Instant.EPOCH, null, "", false));

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isFalse();
        assertThat(report.configHashMatched()).isTrue();
        assertThat(report.failureReason()).contains("配置快照哈希不一致");
    }

    @Test
    void shouldFailWhenSkillHashDoesNotMatch() {
        model.willReply(ANSWER, FIRST_USAGE);
        RunHandle original = send();
        ConfigSnapshotHash hash = store.run(original.runId()).orElseThrow().configHash();
        store.appendRunAttempt(new RunAttemptRecord(original.runId(), 90, CHANNEL, null, Usage.NONE, hash.value(),
                "skill-v1", Instant.EPOCH, Instant.EPOCH, null, "", false));

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isFalse();
        assertThat(report.skillHashMatched()).isFalse();
        assertThat(report.failureReason()).contains("技能哈希不一致");
    }

    @Test
    void shouldMarkReplaySessionAndNotConsumeQuota() {
        model.willReply(ANSWER, FIRST_USAGE);
        RunHandle original = send();

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isTrue();
        assertThat(store.session(report.replaySessionId()).orElseThrow().ownerRef())
                .isEqualTo(ReplayEngine.MARK + CALLER);
        assertThat(store.quotaUsage(ReplayEngine.MARK, clock.now())).isEmpty();
    }

    @Test
    void shouldNotReserveOrSettleQuotaWhenQuotaIsEnabled() {
        model.willReply(ANSWER, FIRST_USAGE);
        RunHandle original = send();
        quotaStore.reset();

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isTrue();
        assertThat(quotaStore.reserveCalls()).isZero();
        assertThat(quotaStore.settleCalls()).isZero();
    }

    @Test
    void shouldBlockAReadOnlyCallThatNeedsApprovalWithoutNotifyingInReadOnlyLiveReplay() {
        model.willReply(ANSWER, FIRST_USAGE);
        RunHandle original = send();
        int toolCalls = tools.calls();
        kernel.shutdown();
        kernel = buildKernel(new RequireApprovalPolicy());
        session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        model.willCallTools(List.of(call("read-1", "echo", ARGUMENTS)), SECOND_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.READ_ONLY_LIVE);

        assertThat(report.completed()).isTrue();
        assertThat(report.toolCalls()).singleElement().satisfies(replayed -> {
            assertThat(replayed.source()).isEqualTo(ReplayReport.ToolResultSource.BLOCKED);
            assertThat(replayed.replayedStatus()).isEqualTo(ToolStatus.FAILED);
        });
        assertThat(tools.calls()).isEqualTo(toolCalls);
        assertThat(notifier.requestedCount()).isZero();
    }

    @Test
    void shouldEmitReplayTelemetryMark() {
        model.willReply(ANSWER, FIRST_USAGE);
        RunHandle original = send();

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isTrue();
        assertThat(telemetry.replays()).containsExactly(ReplayMode.FULL);
        assertThat(telemetry.originalRunId()).isEqualTo(original.runId());
    }

    @Test
    void shouldReplayAFailedModelAttemptWithoutMarkingTheReplayAsFailed() {
        model.willFail(ModelErrorCategory.CONTENT_FILTERED);
        RunHandle original = send();

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isTrue();
        assertThat(report.status()).isEqualTo(RunStatus.FAILED);
        assertThat(report.finishCause()).isEqualTo(FinishCause.CALL_FAILED);
        assertThat(report.entriesMatch()).isTrue();
        assertThat(report.failureReason()).isNull();
    }

    @Test
    void shouldFailClearlyWhenHalfReplayHasNoRecordedResultForTheLiveCall() {
        model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);
        RunHandle original = send();
        int toolCalls = tools.calls();
        model.willCallTools(List.of(call("live-1", "echo", "{\"text\":\"不同的参数\"}")), FIRST_USAGE);
        model.willReply(ANSWER, SECOND_USAGE);

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.HALF);

        assertThat(report.completed()).isFalse();
        assertThat(report.status()).isEqualTo(RunStatus.FAILED);
        assertThat(report.finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
        assertThat(report.failureReason()).contains("回放材料缺失");
        assertThat(tools.calls()).isEqualTo(toolCalls);
    }

    @Test
    void shouldFailBeforeCreatingAReplayRunWhenOriginalIsNotTerminal() {
        model.willReply(ANSWER, FIRST_USAGE);
        RunHandle original = send();
        ConfigSnapshotHash configHash = store.run(original.runId()).orElseThrow().configHash();
        RunId queued = store.admitRun(session.sessionId(), new ExecutionStore.RunDraft(CALLER, null, configHash,
                QUESTION, clock.now(), null), QUEUE_LIMIT).run().runId();

        ReplayReport report = kernel.replay(queued, ReplayMode.FULL);

        assertThat(report.completed()).isFalse();
        assertThat(report.status()).isEqualTo(RunStatus.FAILED);
        assertThat(report.failureReason()).contains("原运行尚未结束");
        assertThat(report.replayRunId()).isNull();
        assertThat(report.replaySessionId()).isNull();
    }

    @Test
    void shouldKeepReplayTrafficOutOfRealRunTelemetry() {
        model.willReply(ANSWER, FIRST_USAGE);
        RunHandle original = send();
        telemetry.reset();

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isTrue();
        assertThat(telemetry.realEvents()).isZero();
        assertThat(telemetry.replays()).containsExactly(ReplayMode.FULL);
        assertThat(telemetry.finished()).singleElement().satisfies(finished -> {
            assertThat(finished.entriesMatch()).isTrue();
            assertThat(finished.completed()).isTrue();
            assertThat(finished.skillHashMatched()).isTrue();
            assertThat(finished.status()).isEqualTo(RunStatus.COMPLETED);
        });
    }

    @Test
    void shouldMarkEveryReplayEntryThroughItsRun() {
        model.willReply(ANSWER, FIRST_USAGE);
        RunHandle original = send();

        ReplayReport report = kernel.replay(original.runId(), ReplayMode.FULL);

        assertThat(store.entries(report.replaySessionId(), 0L)).allSatisfy(entry -> {
            RunRecord record = store.run(entry.runId()).orElseThrow();
            assertThat(record.scopeRef()).startsWith(ReplayEngine.MARK);
            assertThat(record.sessionId()).isEqualTo(report.replaySessionId());
        });
    }

    /**
     * 发一条消息并等它结束。
     *
     * @return 运行句柄
     */
    private RunHandle send() {
        RunHandle handle = session.send(Message.of(QUESTION));
        await(handle);
        return handle;
    }

    /**
     * 同步执行器下运行已经结束，这里再等一次结果，保证断言之前终态已就绪。
     *
     * @param handle 运行句柄
     */
    private static void await(RunHandle handle) {
        try {
            handle.outcome().toCompletableFuture().get();
        } catch (Exception exception) {
            throw new IllegalStateException("等待运行结束失败", exception);
        }
    }

    /**
     * 取回放会话里被阻断的写工具结果正文。
     *
     * @param report 回放报告
     * @return 结果正文
     */
    private String blockedResult(ReplayReport report) {
        return store.entries(report.replaySessionId(), 0L).stream()
                .filter(entry -> entry.payload() instanceof EntryPayload.ToolResult result
                        && result.callId().equals("write-1"))
                .map(entry -> ((EntryPayload.ToolResult) entry.payload()).content())
                .findFirst().orElseThrow();
    }

    /**
     * 构造一次工具调用。
     *
     * @param callId    调用标识
     * @param toolName  工具名
     * @param arguments 参数 JSON 文本
     * @return 工具调用
     */
    private static ToolCall call(String callId, String toolName, String arguments) {
        return new ToolCall(callId, toolName, arguments);
    }

    /**
     * 测试使用的智能体定义。
     *
     * @return 智能体定义
     */
    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("echo", "write", "writeFree")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 要求所有调用都人工确认的审批策略，用来验证只读实跑不会因此执行工具或推送审批。
     */
    private static final class RequireApprovalPolicy implements ApprovalPolicy {

        /**
         * 任何调用都需要确认。接口说明见审批策略。
         *
         * @param request 审批请求
         * @return 总是 true
         */
        @Override
        public boolean requiresApproval(ApprovalRequest request) {
            return true;
        }

        /**
         * 任何审批人都可以裁决。接口说明见审批策略。
         *
         * @param request     审批请求
         * @param approverRef 审批人标识
         * @return 总是 true
         */
        @Override
        public boolean canDecide(ApprovalRequest request, String approverRef) {
            return true;
        }

        /**
         * 超时拒绝并继续。接口说明见审批策略。
         *
         * @param request 审批请求
         * @return 拒绝并继续
         */
        @Override
        public TimeoutAction onTimeout(ApprovalRequest request) {
            return TimeoutAction.REJECT_AND_CONTINUE;
        }
    }

    /**
     * 记录预占与结算次数的配额存储，总是放行，用来验证回放不占配额。
     */
    private static final class RecordingQuotaStore implements QuotaStore {

        /** 预占次数。 */
        private final AtomicInteger reserves = new AtomicInteger();

        /** 结算次数。 */
        private final AtomicInteger settles = new AtomicInteger();

        /**
         * 记录一次预占并放行。接口说明见配额存储。
         *
         * @param request 预占请求
         * @return 放行结论
         */
        @Override
        public Decision reserve(Request request) {
            reserves.incrementAndGet();
            return Decision.granted(new Reservation(request.reservationId(), request.scopeRef(),
                    request.callerRef(), request.periodStart(), request.estimatedTokens()), null);
        }

        /**
         * 绑定预占，测试不记录。接口说明见配额存储。
         *
         * @param reservationId 临时预占凭据
         * @param runId         运行标识
         */
        @Override
        public void bind(String reservationId, String runId) {
        }

        /**
         * 声明具备临时预占过期回收能力，让启用配额的受理通过内核的能力检查；这个替身不保存凭据，
         * 没有过期凭据可回收，接口默认的空列表与不退还正好符合它的语义。
         *
         * @return 总是为 true
         */
        @Override
        public boolean supportsTemporaryExpiry() {
            return true;
        }

        /**
         * 记录一次结算。接口说明见配额存储。
         *
         * @param reservationId 预占凭据
         * @param scopeRef      作用域引用
         * @param periodStart   周期起点
         * @param actualTokens  实际 token 数
         * @return 没有配额记录
         */
        @Override
        public Optional<QuotaUsage> settle(String reservationId, String scopeRef, Instant periodStart,
                long actualTokens) {
            settles.incrementAndGet();
            return Optional.empty();
        }

        /**
         * 释放预占，测试不记录。接口说明见配额存储。
         *
         * @param reservationId 预占凭据
         * @param scopeRef      作用域引用
         * @param periodStart   周期起点
         */
        @Override
        public void release(String reservationId, String scopeRef, Instant periodStart) {
        }

        /**
         * 读配额用量，测试总是为空。接口说明见配额存储。
         *
         * @param scopeRef    作用域引用
         * @param periodStart 周期起点
         * @return 空
         */
        @Override
        public Optional<QuotaUsage> usage(String scopeRef, Instant periodStart) {
            return Optional.empty();
        }

        /**
         * 删除旧配额数据，测试不删除。接口说明见配额存储。
         *
         * @param cutoff 截止时刻
         * @return 0
         */
        @Override
        public int deleteUsageBefore(Instant cutoff) {
            return 0;
        }

        /**
         * 清空计数。
         */
        private void reset() {
            reserves.set(0);
            settles.set(0);
        }

        /**
         * 预占次数。
         *
         * @return 次数
         */
        private int reserveCalls() {
            return reserves.get();
        }

        /**
         * 结算次数。
         *
         * @return 次数
         */
        private int settleCalls() {
            return settles.get();
        }
    }

    /**
     * 记录待确认审批次数的通知器。
     */
    private static final class CountingNotifier implements ApprovalNotifier {

        /** 待确认审批次数。 */
        private final AtomicInteger requested = new AtomicInteger();

        /**
         * 记一次待确认审批。接口说明见审批通知。
         *
         * @param request 审批请求
         */
        @Override
        public void requested(ApprovalRequest request) {
            requested.incrementAndGet();
        }

        /**
         * 待确认审批次数。
         *
         * @return 次数
         */
        private int requestedCount() {
            return requested.get();
        }
    }

    /**
     * 记录回放标记的遥测。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        /** 回放模式，按发生顺序。 */
        private final List<ReplayMode> replays = new CopyOnWriteArrayList<>();

        /** 回放结束摘要，按发生顺序。 */
        private final List<Finished> finished = new CopyOnWriteArrayList<>();

        /** 真实运行事件数，回放不得增加。 */
        private final AtomicInteger realEvents = new AtomicInteger();

        /** 最近一次回放对应的原运行标识。 */
        private volatile RunId originalRunId;

        /**
         * 记一次回放开始。接口说明见运行遥测。
         *
         * @param replayRunId   回放运行标识
         * @param originalRunId 原运行标识
         * @param mode          回放模式
         */
        @Override
        public void replayStarted(RunId replayRunId, RunId originalRunId, ReplayMode mode) {
            replays.add(mode);
            this.originalRunId = originalRunId;
        }

        /**
         * 记一次回放结束。接口说明见运行遥测。
         *
         * @param replayRunId      回放运行标识
         * @param originalRunId    原运行标识
         * @param mode             回放模式
         * @param status           回放运行终态
         * @param cause            回放结束原因
         * @param usage            回放累计用量
         * @param elapsedMillis    回放耗时毫秒数
         * @param entriesMatch     执行条目序列是否一致
         * @param completed        回放是否完整执行完成
         * @param skillHashMatched 技能哈希是否与配置快照一致
         */
        @Override
        public void replayFinished(RunId replayRunId, RunId originalRunId, ReplayMode mode, RunStatus status,
                FinishCause cause, Usage usage, long elapsedMillis, boolean entriesMatch, boolean completed,
                boolean skillHashMatched) {
            finished.add(new Finished(status, entriesMatch, completed, skillHashMatched));
        }

        /**
         * 记一次真实运行排队。接口说明见运行遥测。
         *
         * @param runId      运行标识
         * @param configHash 配置快照哈希
         */
        @Override
        public void runQueued(RunId runId, ConfigSnapshotHash configHash) {
            realEvents.incrementAndGet();
        }

        /**
         * 记一次真实运行开始。接口说明见运行遥测。
         *
         * @param runId           运行标识
         * @param queueWaitMillis 排队毫秒数
         */
        @Override
        public void runStarted(RunId runId, long queueWaitMillis) {
            realEvents.incrementAndGet();
        }

        /**
         * 记一次真实运行收尾。接口说明见运行遥测。
         *
         * @param runId 运行标识
         */
        @Override
        public void runFinishing(RunId runId) {
            realEvents.incrementAndGet();
        }

        /**
         * 记一次真实运行结束。接口说明见运行遥测。
         *
         * @param runId          运行标识
         * @param status         终态
         * @param cause          结束原因
         * @param usage          累计用量
         * @param responseMillis 响应毫秒数
         */
        @Override
        public void runFinished(RunId runId, RunStatus status, FinishCause cause, Usage usage, long responseMillis) {
            realEvents.incrementAndGet();
        }

        /**
         * 记一次真实工具调用。接口说明见运行遥测。
         *
         * @param runId          运行标识
         * @param toolName       工具名
         * @param status         结果状态
         * @param durationMillis 耗时毫秒数
         */
        @Override
        public void toolCall(RunId runId, String toolName, ToolStatus status, long durationMillis) {
            realEvents.incrementAndGet();
        }

        /**
         * 记一次真实存储提交。接口说明见运行遥测。
         *
         * @param durationMillis 提交耗时毫秒数
         * @param committed      是否过闸成功
         */
        @Override
        public void storeCommit(long durationMillis, boolean committed) {
            realEvents.incrementAndGet();
        }

        /**
         * 清空已记录的事件。
         */
        private void reset() {
            replays.clear();
            finished.clear();
            realEvents.set(0);
            originalRunId = null;
        }

        /**
         * 回放模式列表。
         *
         * @return 列表
         */
        private List<ReplayMode> replays() {
            return new ArrayList<>(replays);
        }

        /**
         * 回放结束摘要列表。
         *
         * @return 列表
         */
        private List<Finished> finished() {
            return new ArrayList<>(finished);
        }

        /**
         * 真实运行事件数。
         *
         * @return 事件数
         */
        private int realEvents() {
            return realEvents.get();
        }

        /**
         * 最近一次回放的原运行标识。
         *
         * @return 原运行标识
         */
        private RunId originalRunId() {
            return originalRunId;
        }

        /**
         * 一次回放的结束摘要。
         *
         * @param status           终态
         * @param entriesMatch     条目是否一致
         * @param completed        是否完整完成
         * @param skillHashMatched 技能哈希是否与配置快照一致
         */
        private record Finished(RunStatus status, boolean entriesMatch, boolean completed, boolean skillHashMatched) {
        }
    }
}
