package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.InMemoryReplayReportStore;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.replay.ReplayReportStore;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 管理类操作门面的分页契约：不透明游标在同一创建时间下不漏不重，非法游标被拒绝。
 *
 * 测试接缝说明：
 * 用内存执行存储直接铺三条同一创建时间的审批，再经门面按页读取。这里断言的是游标编解码与排序键的配合，
 * 不依赖 HTTP，也不依赖真实时延。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Timeout(30)
class OperationsFacadeTest {

    /** 智能体键。 */
    private static final String AGENT_KEY = "assistant";

    /** 模型渠道。 */
    private static final String CHANNEL = "default";

    /** 调用者。 */
    private static final String CALLER = "alice";

    /** 作用域。 */
    private static final String SCOPE = "tenant-a";

    /** 会话队列上限。 */
    private static final int QUEUE_LIMIT = 8;

    /** 租约时长。 */
    private static final Duration LEASE = Duration.ofSeconds(30);

    /** 用户输入。 */
    private static final String QUESTION = "查一下订单";

    /** 回答。 */
    private static final String ANSWER = "订单正常";

    /** 虚拟时钟。 */
    private final VirtualClock clock = new VirtualClock();

    /** 内存执行存储。 */
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    /** 测试里额外创建的内核，结束时一并停机。 */
    private final List<Kernel> extraKernels = new ArrayList<>();

    /** 内核。 */
    private Kernel kernel;

    /** 管理类操作门面。 */
    private OperationsFacade facade;

    @BeforeEach
    void setUp() {
        kernel = Kernel.builder()
                .executionStore(store)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .model(CHANNEL, new ScriptedFakeModel())
                .agent(AgentDefinition.builder()
                        .key(AGENT_KEY)
                        .systemPrompt("你是助理。")
                        .modelChannel(CHANNEL)
                        .budget(new Budget(12, 40, 40000L, Duration.ofMinutes(5)))
                        .build())
                .build();
        facade = new OperationsFacade(kernel);
    }

    @AfterEach
    void tearDown() {
        for (Kernel extra : extraKernels) {
            extra.shutdown();
        }
        kernel.shutdown();
    }

    @Test
    void shouldPageApprovalsWithAnOpaqueCursorAcrossTheSameCreatedAt() {
        seedApprovals("c1", "c2", "c3");

        OperationsClient.ApprovalPage first = facade.approvals(SCOPE, ApprovalStatus.PENDING, null, null, null, null,
                1);
        OperationsClient.ApprovalPage second = facade.approvals(SCOPE, ApprovalStatus.PENDING, null, null, null,
                first.nextCursor(), 1);
        OperationsClient.ApprovalPage third = facade.approvals(SCOPE, ApprovalStatus.PENDING, null, null, null,
                second.nextCursor(), 1);
        OperationsClient.ApprovalPage fourth = facade.approvals(SCOPE, ApprovalStatus.PENDING, null, null, null,
                third.nextCursor(), 1);

        assertThat(first.items()).extracting(ApprovalRecord::callId).containsExactly("c1");
        assertThat(first.nextCursor()).isNotBlank();
        assertThat(second.items()).extracting(ApprovalRecord::callId).containsExactly("c2");
        assertThat(second.nextCursor()).isNotBlank();
        assertThat(third.items()).extracting(ApprovalRecord::callId).containsExactly("c3");
        assertThat(third.nextCursor()).isNotBlank();
        assertThat(fourth.items()).isEmpty();
        assertThat(fourth.nextCursor()).isNull();
    }

    @Test
    void shouldRejectAnInvalidCursorAndAMissingScope() {
        assertThatThrownBy(() -> facade.approvals(SCOPE, null, null, null, null, "not a cursor!", 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> facade.approvals(" ", null, null, null, null, null, 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> facade.reconciliations(SCOPE, null, null, "not a cursor!", 10))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldShareReplayReportsAndIdempotencyAcrossTwoFacades() {
        ScriptedFakeModel model = new ScriptedFakeModel();
        model.willReply(ANSWER, new Usage(3, 4));
        InMemoryReplayReportStore reports = new InMemoryReplayReportStore();
        Kernel first = newKernel(reports, model);
        Kernel second = newKernel(reports, new ScriptedFakeModel());
        OperationsFacade firstFacade = new OperationsFacade(first);
        OperationsFacade secondFacade = new OperationsFacade(second);
        RunRecord original = run(first);

        ReplayReport report = firstFacade.replay(original.runId(), ReplayMode.FULL, SCOPE, "shared-key");
        ReplayReport repeated = secondFacade.replay(original.runId(), ReplayMode.FULL, SCOPE, "shared-key");

        assertThat(repeated.replayRunId()).isEqualTo(report.replayRunId());
        assertThat(store.runsBySession(report.replaySessionId(), 10)).hasSize(1);
        assertThat(secondFacade.replayReport(report.replayRunId())).isEqualTo(report);
    }

    @Test
    void shouldKeepInMemoryIdempotencyWhenNoReportStoreIsConfigured() {
        ScriptedFakeModel model = new ScriptedFakeModel();
        model.willReply(ANSWER, new Usage(3, 4));
        Kernel target = newKernel(null, model);
        OperationsFacade operations = new OperationsFacade(target);
        RunRecord original = run(target);

        ReplayReport first = operations.replay(original.runId(), ReplayMode.FULL, SCOPE, "key-1");
        ReplayReport second = operations.replay(original.runId(), ReplayMode.FULL, SCOPE, "key-1");

        assertThat(second.replayRunId()).isEqualTo(first.replayRunId());
        assertThat(store.runsBySession(first.replaySessionId(), 10)).hasSize(1);
        assertThat(operations.replayReport(first.replayRunId())).isEqualTo(first);
    }

    /**
     * 建一个与测试存储共享数据的内核；回放报告存储可以为空。
     *
     * @param reports 回放报告存储，可以为空
     * @param model   模型替身
     * @return 内核
     */
    private Kernel newKernel(ReplayReportStore reports, ScriptedFakeModel model) {
        Kernel created = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(Runnable::run)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .replayReportStore(reports)
                .model(CHANNEL, model)
                .agent(AgentDefinition.builder()
                        .key(AGENT_KEY)
                        .systemPrompt("你是助理。")
                        .modelChannel(CHANNEL)
                        .budget(new Budget(12, 40, 40000L, Duration.ofMinutes(5)))
                        .build())
                .build();
        extraKernels.add(created);
        return created;
    }

    /**
     * 发起一次一次性运行并等它结束。
     *
     * @param target 使用的内核
     * @return 运行记录
     */
    private RunRecord run(Kernel target) {
        RunHandle handle = target.start(RunSpec.builder()
                .agent(AGENT_KEY)
                .caller(CALLER)
                .input(QUESTION)
                .scopeRef(SCOPE)
                .build());
        try {
            handle.outcome().toCompletableFuture().get();
        } catch (Exception exception) {
            throw new IllegalStateException("等待运行结束失败", exception);
        }
        return target.run(handle.runId());
    }

    /**
     * 铺三条同一创建时间的审批：同一会话、同一运行，调用标识不同。
     *
     * @param callIds 调用标识
     */
    private void seedApprovals(String... callIds) {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, Instant.EPOCH);
        RunRecord run = store.admitRun(session.sessionId(),
                new ExecutionStore.RunDraft(CALLER, null, new ConfigSnapshotHash("hash"), "hi", Instant.EPOCH, SCOPE),
                QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), run.runId(), token, LEASE)).isTrue();
        List<ExecutionStore.Write> writes = new java.util.ArrayList<>();
        for (String callId : callIds) {
            writes.add(new ExecutionStore.AppendApproval(new ApprovalRecord(run.runId(), callId, "write", "{}", null,
                    RiskLevel.WRITE, ApprovalStatus.PENDING.code(), null, null, null, null, SCOPE, Instant.EPOCH)));
        }
        writes.add(new ExecutionStore.ReleaseExecutionRight());
        assertThat(store.commit(session.sessionId(), run.runId(), token, LEASE, writes)).isTrue();
    }
}
