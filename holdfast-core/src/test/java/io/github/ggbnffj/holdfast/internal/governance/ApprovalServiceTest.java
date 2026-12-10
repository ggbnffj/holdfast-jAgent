package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.approval.ApprovalDecision;
import io.github.ggbnffj.holdfast.approval.ApprovalNotifier;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalRequest;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.SessionState;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 审批域服务的规则测试：策略变体、裁决幂等与冲突、未授权、超时过期、查询过滤、通知隔离与单写者边界。
 *
 * 测试接缝说明：
 * 用内存存储与虚拟时钟。创建待确认走持有者提交，裁决在释放执行权之后走管理类写入，模拟运行挂起、没有持有者的时刻；
 * 断言裁决只更新审批行，不追加条目、不放行台账。
 *
 * @author liushuo
 * @date 2026/12/08
 */
class ApprovalServiceTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String OTHER = "mallory";
    private static final String INPUT = "执行写操作";
    private static final String TOOL = "write";
    private static final String PARAMETERS = "{\"id\":1}";
    private static final String SCOPE = "tenant-a";
    private static final String REASON = "同意执行";
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration TIMEOUT = Duration.ofMinutes(5);
    private static final int QUEUE_LIMIT = 8;
    private static final int OUTSIDE_TURNS = 0;
    private static final ConfigSnapshotHash CONFIG = new ConfigSnapshotHash("abc123");

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    @Test
    void defaultPolicyShouldRequireApprovalForWritesAndOnlyTheCallerCanDecide() {
        Seed seed = seed();
        ApprovalService service = new ApprovalService(store, clock);
        ApprovalRequest write = service.describe(seed.runId(), "c1", TOOL, PARAMETERS, RiskLevel.WRITE, "建议", SCOPE,
                TIMEOUT);
        ApprovalRequest read = service.describe(seed.runId(), "c2", "echo", "{}", RiskLevel.READ_ONLY, null, SCOPE,
                TIMEOUT);

        assertThat(service.requiresApproval(write)).isTrue();
        assertThat(service.requiresApproval(read)).isFalse();
        assertThat(service.canDecide(write, CALLER)).isTrue();
        assertThat(service.canDecide(write, OTHER)).isFalse();
        assertThat(service.canDecide(write, " ")).isFalse();
        assertThat(service.onTimeout(write)).isEqualTo(ApprovalPolicy.TimeoutAction.REJECT_AND_CONTINUE);
    }

    @Test
    void describeShouldApplyTheDefaultTimeoutWhenNoneIsGiven() {
        Seed seed = seed();
        ApprovalService service = new ApprovalService(store, clock);

        ApprovalRequest request = service.describe(seed.runId(), "c1", TOOL, PARAMETERS, RiskLevel.WRITE, null, SCOPE,
                null);

        assertThat(request.deadline()).isEqualTo(clock.now().plus(TIMEOUT));
    }

    @Test
    void policyVariantsShouldDecideApprovalAndTimeoutBehaviour() {
        Seed seed = seed();
        ApprovalService service = new ApprovalService(store, new StrictPolicy(), new RecordingNotifier(), clock);
        ApprovalRequest write = service.describe(seed.runId(), "c1", TOOL, PARAMETERS, RiskLevel.WRITE, null, SCOPE,
                TIMEOUT);
        ApprovalRequest read = service.describe(seed.runId(), "c2", "echo", "{}", RiskLevel.READ_ONLY, null, SCOPE,
                TIMEOUT);

        assertThat(service.requiresApproval(read)).as("宿主策略可以要求只读也确认").isTrue();
        assertThat(service.requiresApproval(write)).isTrue();
        assertThat(service.canDecide(write, OTHER)).isTrue();
        assertThat(service.onTimeout(write)).isEqualTo(ApprovalPolicy.TimeoutAction.FAIL_RUN);
    }

    @Test
    void shouldCreateAPendingApprovalAndRequestedEntryInTheHoldersCommit() {
        Seed seed = seed();
        RecordingNotifier notifier = new RecordingNotifier();
        ApprovalService service = new ApprovalService(store, notifier, clock);
        ApprovalRequest request = service.describe(seed.runId(), "c1", TOOL, PARAMETERS, RiskLevel.WRITE, "建议", SCOPE,
                TIMEOUT);

        Optional<ApprovalRecord> created = service.request(seed.holder(), seed.state(), request, OUTSIDE_TURNS,
                List.of(new ExecutionStore.AppendToolLedger(ledger(seed.runId(), "c1"))));

        assertThat(created).isPresent();
        ApprovalRecord record = created.orElseThrow();
        assertThat(record.status()).isEqualTo(ApprovalStatus.PENDING.code());
        assertThat(record.riskLevel()).isEqualTo(RiskLevel.WRITE);
        assertThat(record.deadline()).isEqualTo(clock.now().plus(TIMEOUT));
        assertThat(store.approvals(seed.runId())).containsExactly(record);
        assertThat(store.toolCalls(seed.runId())).extracting(ToolLedgerRecord::status)
                .containsExactly(ToolLedgerStatus.PENDING);
        assertThat(entries(seed)).extracting(Entry::type).containsExactly(EntryType.APPROVAL_REQUESTED);
        assertThat(notifier.requested).containsExactly(request);
    }

    @Test
    void shouldSkipCreationWhenThePolicyDoesNotRequireApproval() {
        Seed seed = seed();
        ApprovalService service = new ApprovalService(store, clock);
        ApprovalRequest request = service.describe(seed.runId(), "c1", "echo", "{}", RiskLevel.READ_ONLY, null, SCOPE,
                TIMEOUT);

        assertThat(service.request(seed.holder(), seed.state(), request, OUTSIDE_TURNS, List.of())).isEmpty();
        assertThat(store.approvals(seed.runId())).isEmpty();
        assertThat(entries(seed)).isEmpty();
    }

    @Test
    void decidingShouldUpdateTheApprovalRowOnlyAndNotReleaseTheLedger() {
        Seed seed = seed();
        RecordingNotifier notifier = new RecordingNotifier();
        ApprovalService service = new ApprovalService(store, notifier, clock);
        ApprovalRequest request = service.describe(seed.runId(), "c1", TOOL, PARAMETERS, RiskLevel.WRITE, null, SCOPE,
                TIMEOUT);
        service.request(seed.holder(), seed.state(), request, OUTSIDE_TURNS,
                List.of(new ExecutionStore.AppendToolLedger(ledger(seed.runId(), "c1"))));
        release(seed);
        List<Entry> before = entries(seed);

        ApprovalService.ApprovalDecisionResult result = service.decide(seed.runId(), "c1", CALLER,
                ApprovalStatus.APPROVED, REASON);

        assertThat(result.applied()).isTrue();
        assertThat(result.decision()).isEqualTo(new ApprovalDecision(CALLER, ApprovalStatus.APPROVED, REASON,
                clock.now()));
        ApprovalRecord row = store.approvals(seed.runId()).get(0);
        assertThat(row.status()).isEqualTo(ApprovalStatus.APPROVED.code());
        assertThat(row.approverRef()).isEqualTo(CALLER);
        assertThat(row.decisionReason()).isEqualTo(REASON);
        assertThat(row.riskLevel()).isEqualTo(RiskLevel.WRITE);
        assertThat(entries(seed)).as("裁决不直接追加条目，由唤醒后的持有者补写").isEqualTo(before);
        assertThat(store.toolCalls(seed.runId())).extracting(ToolLedgerRecord::status)
                .as("批准不等于执行，台账仍待派发").containsExactly(ToolLedgerStatus.PENDING);
        assertThat(notifier.decided).containsExactly(result.decision());
    }

    @Test
    void duplicateDecisionShouldBeIdempotentAndAConflictingOneShouldBeRejected() {
        Seed seed = seed();
        ApprovalService service = new ApprovalService(store, clock);
        createPending(service, seed, "c1");
        release(seed);

        assertThat(service.decide(seed.runId(), "c1", CALLER, ApprovalStatus.APPROVED, REASON).outcome())
                .isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.DECIDED);
        ApprovalService.ApprovalDecisionResult duplicate = service.decide(seed.runId(), "c1", CALLER,
                ApprovalStatus.APPROVED, "再来一次");

        assertThat(duplicate.outcome()).isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.DUPLICATE);
        assertThat(duplicate.approval().decisionReason()).isEqualTo(REASON);
        assertThat(service.decide(seed.runId(), "c1", CALLER, ApprovalStatus.REJECTED, "改主意").outcome())
                .isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.CONFLICT);
        assertThat(store.approvals(seed.runId())).extracting(ApprovalRecord::status)
                .containsExactly(ApprovalStatus.APPROVED.code());
    }

    @Test
    void onlyTheFirstOfTwoConcurrentDecisionsShouldTakeEffect() {
        Seed seed = seed();
        ApprovalService service = new ApprovalService(store, clock);
        createPending(service, seed, "c1");
        release(seed);
        Instant now = clock.now();
        ExecutionStore racing = (ExecutionStore) Proxy.newProxyInstance(ExecutionStore.class.getClassLoader(),
                new Class<?>[] {ExecutionStore.class}, (proxy, method, args) -> {
                    if ("recordApprovalDecision".equals(method.getName())) {
                        store.recordApprovalDecision(seed.runId(), "c1", ApprovalStatus.APPROVED, CALLER, "先到", now);
                    }
                    return method.invoke(store, args);
                });
        ApprovalService racingService = new ApprovalService(racing, clock);

        ApprovalService.ApprovalDecisionResult result = racingService.decide(seed.runId(), "c1", CALLER,
                ApprovalStatus.REJECTED, "后到");

        assertThat(result.outcome()).as("竞争失败的一方按已有结论判为冲突")
                .isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.CONFLICT);
        assertThat(store.approvals(seed.runId())).extracting(ApprovalRecord::status)
                .containsExactly(ApprovalStatus.APPROVED.code());
    }

    @Test
    void unauthorizedDeciderAndUnknownApprovalShouldBeRejected() {
        Seed seed = seed();
        ApprovalService service = new ApprovalService(store, clock);
        createPending(service, seed, "c1");
        release(seed);

        ApprovalService.ApprovalDecisionResult unauthorized = service.decide(seed.runId(), "c1", OTHER,
                ApprovalStatus.APPROVED, REASON);
        ApprovalService.ApprovalDecisionResult missing = service.decide(seed.runId(), "c9", CALLER,
                ApprovalStatus.APPROVED, REASON);

        assertThat(unauthorized.outcome())
                .isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.UNAUTHORIZED);
        assertThat(missing.outcome()).isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.NOT_FOUND);
        assertThat(store.approvals(seed.runId())).extracting(ApprovalRecord::status)
                .containsExactly(ApprovalStatus.PENDING.code());
    }

    @Test
    void expiryShouldWaitForTheDeadlineAndOnlyTransitionOnce() {
        Seed seed = seed();
        RecordingNotifier notifier = new RecordingNotifier();
        ApprovalService service = new ApprovalService(store, notifier, clock);
        createPending(service, seed, "c1");
        release(seed);

        assertThat(service.expire(seed.runId(), "c1").outcome())
                .isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.NOT_DUE);
        clock.advance(TIMEOUT.plusSeconds(1));

        ApprovalService.ApprovalDecisionResult expired = service.expire(seed.runId(), "c1");
        ApprovalService.ApprovalDecisionResult again = service.expire(seed.runId(), "c1");

        assertThat(expired.applied()).isTrue();
        assertThat(expired.decision().decision()).isEqualTo(ApprovalStatus.EXPIRED);
        assertThat(expired.approval().decisionReason()).isNotBlank();
        assertThat(again.outcome()).isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.DUPLICATE);
        assertThat(notifier.decided).hasSize(1);
    }

    @Test
    void anAlreadyApprovedApprovalShouldNotExpire() {
        Seed seed = seed();
        ApprovalService service = new ApprovalService(store, clock);
        createPending(service, seed, "c1");
        release(seed);
        service.decide(seed.runId(), "c1", CALLER, ApprovalStatus.APPROVED, REASON);
        clock.advance(TIMEOUT.plusSeconds(1));

        assertThat(service.expire(seed.runId(), "c1").outcome())
                .isEqualTo(ApprovalService.ApprovalDecisionResult.Outcome.CONFLICT);
    }

    @Test
    void queriesShouldFilterByScopeStatusAndCreationTime() {
        Seed seed = seed();
        ApprovalService service = new ApprovalService(store, clock);
        Instant start = clock.now();
        createPending(service, seed, "c1");
        clock.advance(Duration.ofSeconds(10));
        createPending(service, seed, "c2");
        release(seed);

        assertThat(service.query(SCOPE, null, null, null, QUEUE_LIMIT)).extracting(ApprovalRecord::callId)
                .containsExactly("c1", "c2");
        assertThat(service.query("tenant-b", null, null, null, QUEUE_LIMIT)).isEmpty();
        assertThat(service.query(SCOPE, ApprovalStatus.PENDING, start.plusSeconds(1), null, QUEUE_LIMIT))
                .extracting(ApprovalRecord::callId).containsExactly("c2");
        assertThat(service.query(SCOPE, ApprovalStatus.APPROVED, null, null, QUEUE_LIMIT)).isEmpty();
        assertThat(service.pending(SCOPE, QUEUE_LIMIT)).extracting(ApprovalRecord::callId)
                .containsExactly("c1", "c2");
    }

    @Test
    void notifierFailuresShouldNotAffectApprovalState() {
        Seed seed = seed();
        ApprovalService service = new ApprovalService(store, new ThrowingNotifier(), clock);
        ApprovalRequest request = service.describe(seed.runId(), "c1", TOOL, PARAMETERS, RiskLevel.WRITE, null, SCOPE,
                TIMEOUT);

        assertThat(service.request(seed.holder(), seed.state(), request, OUTSIDE_TURNS, List.of())).isPresent();
        release(seed);
        ApprovalService.ApprovalDecisionResult result = service.decide(seed.runId(), "c1", CALLER,
                ApprovalStatus.APPROVED, REASON);

        assertThat(result.applied()).isTrue();
        assertThat(store.approvals(seed.runId())).extracting(ApprovalRecord::status)
                .containsExactly(ApprovalStatus.APPROVED.code());
    }

    @Test
    void decidedPayloadShouldCarryTheDecisionForTheWakeCommit() {
        Seed seed = seed();
        ApprovalService service = new ApprovalService(store, clock);
        createPending(service, seed, "c1");
        release(seed);
        service.decide(seed.runId(), "c1", CALLER, ApprovalStatus.REJECTED, "不允许");

        EntryPayload.ApprovalDecided payload = ApprovalService.decidedPayload(store.approvals(seed.runId()).get(0));

        assertThat(payload.status()).isEqualTo(ApprovalStatus.REJECTED);
        assertThat(payload.approverRef()).isEqualTo(CALLER);
        assertThat(payload.reason()).isEqualTo("不允许");
        assertThat(payload.callId()).isEqualTo("c1");
    }

    private void createPending(ApprovalService service, Seed seed, String callId) {
        ApprovalRequest request = service.describe(seed.runId(), callId, TOOL, PARAMETERS, RiskLevel.WRITE, null,
                SCOPE, TIMEOUT);
        assertThat(service.request(seed.holder(), seed.state(), request, OUTSIDE_TURNS, List.of())).isPresent();
    }

    private void release(Seed seed) {
        assertThat(seed.holder().commit(List.of(new ExecutionStore.ReleaseExecutionRight()))).isTrue();
    }

    private List<Entry> entries(Seed seed) {
        return store.entries(seed.session().sessionId(), 0L);
    }

    private static ToolLedgerRecord ledger(RunId runId, String callId) {
        return new ToolLedgerRecord(runId, callId, TOOL, RiskLevel.WRITE, false, ToolLedgerStatus.PENDING,
                new ToolIdempotencyKey(runId, callId), 0L);
    }

    private Seed seed() {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, CONFIG, INPUT, clock.now());
        RunRecord run = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), run.runId(), token, LEASE)).isTrue();
        SessionState state = SessionState.load(session.sessionId(), store.entries(session.sessionId(), 0L));
        Holder holder = new Holder(store, session.sessionId(), run.runId(), token, LEASE);
        return new Seed(session, run.runId(), holder, state);
    }

    /**
     * 一次测试运行：会话、运行、当前持有者与会话状态。
     *
     * @param session 会话记录
     * @param runId   运行标识
     * @param holder  持有者
     * @param state   会话状态
     */
    private record Seed(SessionRecord session, RunId runId, Holder holder, SessionState state) {
    }

    /**
     * 一个更严格的宿主策略：只读也要确认，任何人可批，超时结束运行。
     */
    private static final class StrictPolicy implements ApprovalPolicy {

        /**
         * 任何调用都需要确认。
         *
         * @param request 审批请求
         * @return 总是 true
         */
        @Override
        public boolean requiresApproval(ApprovalRequest request) {
            return true;
        }

        /**
         * 非空审批人都可以裁决。
         *
         * @param request     审批请求
         * @param approverRef 审批人标识
         * @return 审批人非空白时为 true
         */
        @Override
        public boolean canDecide(ApprovalRequest request, String approverRef) {
            return approverRef != null && !approverRef.isBlank();
        }

        /**
         * 超时结束运行。
         *
         * @param request 审批请求
         * @return 结束运行
         */
        @Override
        public TimeoutAction onTimeout(ApprovalRequest request) {
            return TimeoutAction.FAIL_RUN;
        }
    }

    /**
     * 记录通知的测试替身。
     */
    private static final class RecordingNotifier implements ApprovalNotifier {

        private final List<ApprovalRequest> requested = new ArrayList<>();
        private final List<ApprovalDecision> decided = new ArrayList<>();

        /**
         * 记下待确认审批。
         *
         * @param request 审批请求
         */
        @Override
        public void requested(ApprovalRequest request) {
            requested.add(request);
        }

        /**
         * 记下审批决定。
         *
         * @param request  审批请求
         * @param decision 审批决定
         */
        @Override
        public void decided(ApprovalRequest request, ApprovalDecision decision) {
            decided.add(decision);
        }
    }

    /**
     * 总是抛异常的通知，用来验证通知失败隔离。
     */
    private static final class ThrowingNotifier implements ApprovalNotifier {

        /**
         * 直接抛出异常。
         *
         * @param request 审批请求
         */
        @Override
        public void requested(ApprovalRequest request) {
            throw new IllegalStateException("通知渠道不可用");
        }

        /**
         * 直接抛出异常。
         *
         * @param request  审批请求
         * @param decision 审批决定
         */
        @Override
        public void decided(ApprovalRequest request, ApprovalDecision decision) {
            throw new IllegalStateException("通知渠道不可用");
        }
    }
}
