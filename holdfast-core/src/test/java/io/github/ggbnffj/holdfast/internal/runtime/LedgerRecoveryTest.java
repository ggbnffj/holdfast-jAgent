package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.ToolOption;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.UnknownOutcome;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolIdempotencyKey;
import io.github.ggbnffj.holdfast.port.ToolLedgerRecord;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_RESUMED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_CALL;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_RESULT;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * 接管时台账恢复规则的测试：按台账状态与工具属性决定重跑还是停下交人工，以及被打断计数与重试上限。
 *
 * 测试接缝说明：
 * 只跑内存适配器与虚拟时钟。崩溃现场由测试直接写进存储：受理运行、取得执行权、写开场条目、
 * 一个带工具调用的助手回合与台账行，然后让虚拟时钟走过租约。接管方是另一个内核实例，
 * 它的巡检线程按真实时间跑，所以租约到期后最多等一个巡检周期。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class LedgerRecoveryTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "查一下";
    private static final String ANSWER = "恢复后的回答";
    private static final String CALL_ID = "call-1";
    private static final String READ_ARGUMENTS = "{\"text\":\"你好\"}";
    private static final String WRITE_ARGUMENTS = "{\"amount\":\"100\"}";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration SCAN = Duration.ofMillis(20L);
    private static final Duration WAIT = Duration.ofSeconds(3);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int QUEUE_LIMIT = 8;
    private static final long FIRST_SEQ = 1L;
    private static final int FIRST_TURN = 1;
    private static final int OUTSIDE_TURNS = 0;
    private static final int DEFAULT_LIMIT = 0;

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
    private final AgentDefinition definition = definition();
    private final ConfigSnapshotHash hash = ConfigSnapshots.hash(definition);
    private final RecordingTelemetry telemetry = new RecordingTelemetry();

    @Test
    void shouldDispatchAPendingCallOnTakeover() throws Exception {
        RecoveryTools tools = new RecoveryTools();
        Seed seed = seed(ToolLedgerStatus.PENDING, RiskLevel.READ_ONLY, true, "echo", READ_ARGUMENTS, 0);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), tools, DEFAULT_LIMIT);
        try {
            awaitStatus(seed.runId(), RunStatus.COMPLETED);

            assertThat(tools.echoCalls()).as("待派发的调用照常派发").isEqualTo(1);
            assertThat(store.toolCalls(seed.runId())).singleElement()
                    .satisfies(ledger -> assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
            assertThat(entries(seed)).extracting(Entry::type).containsExactly(SESSION_CREATED, RUN_STARTED,
                    MESSAGE_USER, MESSAGE_ASSISTANT, TOOL_CALL, RUN_RESUMED, TOOL_RESULT, MESSAGE_ASSISTANT,
                    RUN_FINISHED);
            EntryPayload.ToolResult result = toolResult(seed);
            assertThat(result.callId()).as("结果与原调用条目配对").isEqualTo(CALL_ID);
            assertThat(result.status()).isEqualTo(ToolStatus.SUCCEEDED);
            assertThat(store.run(seed.runId()).orElseThrow().interruptions())
                    .as("成功提交新状态之后打断次数清零").isZero();
            assertThat(telemetry.takeovers()).isEqualTo(1);
            assertThat(telemetry.lastInterruptions()).isEqualTo(1);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRerunAReadOnlyCallThatWasInFlight() throws Exception {
        RecoveryTools tools = new RecoveryTools();
        Seed seed = seed(ToolLedgerStatus.DISPATCHING, RiskLevel.READ_ONLY, true, "echo", READ_ARGUMENTS, 0);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), tools, DEFAULT_LIMIT);
        try {
            awaitStatus(seed.runId(), RunStatus.COMPLETED);

            assertThat(tools.echoCalls()).as("只读调用安全重跑").isEqualTo(1);
            assertThat(toolResult(seed).status()).isEqualTo(ToolStatus.SUCCEEDED);
            assertThat(store.toolCalls(seed.runId())).singleElement()
                    .satisfies(ledger -> assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRerunAReplaySafeWriteWithTheSameIdempotencyKey() throws Exception {
        RecoveryTools tools = new RecoveryTools();
        Seed seed = seed(ToolLedgerStatus.DISPATCHING, RiskLevel.WRITE, true, "transferSafe", WRITE_ARGUMENTS, 0);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), tools, DEFAULT_LIMIT);
        try {
            awaitStatus(seed.runId(), RunStatus.COMPLETED);

            assertThat(tools.transferSafeCalls()).as("声明可重放的写调用重跑一次").isEqualTo(1);
            assertThat(tools.idempotencyKeys()).containsExactly(seed.runId().value() + ":" + CALL_ID);
            assertThat(toolResult(seed)).satisfies(result -> {
                assertThat(result.callId()).isEqualTo(CALL_ID);
                assertThat(result.status()).isEqualTo(ToolStatus.SUCCEEDED);
            });
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldStopForManualWhenAnUnreplayableWriteWasInFlight() throws Exception {
        RecoveryTools tools = new RecoveryTools();
        Seed seed = seed(ToolLedgerStatus.DISPATCHING, RiskLevel.WRITE, false, "transferManual", WRITE_ARGUMENTS, 0);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(new ScriptedFakeModel(), tools, DEFAULT_LIMIT);
        try {
            awaitStatus(seed.runId(), RunStatus.FAILED);

            RunRecord failed = store.run(seed.runId()).orElseThrow();
            assertThat(failed.finishCause()).isEqualTo(FinishCause.RECONCILIATION_REQUIRED);
            assertThat(failed.interruptions()).as("接管计一次被打断").isEqualTo(1);
            assertThat(tools.transferManualCalls()).as("结果未知的写调用不重复执行").isZero();
            assertThat(store.toolCalls(seed.runId())).singleElement()
                    .satisfies(ledger -> assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.DISPATCHING));
            assertThat(entries(seed)).extracting(Entry::type)
                    .doesNotContain(RUN_RESUMED, TOOL_RESULT)
                    .endsWith(RUN_FINISHED);
            assertThat(telemetry.takeovers()).isEqualTo(1);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldHandBackAnUnknownWriteToTheModelWhenTheToolAsksForIt() throws Exception {
        RecoveryTools tools = new RecoveryTools();
        Seed seed = seed(ToolLedgerStatus.DISPATCHING, RiskLevel.WRITE, false, "transferHandBack",
                WRITE_ARGUMENTS, 0);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), tools, DEFAULT_LIMIT);
        try {
            awaitStatus(seed.runId(), RunStatus.COMPLETED);

            assertThat(tools.transferHandBackCalls()).as("结果未知的写调用不重复执行").isZero();
            EntryPayload.ToolResult result = toolResult(seed);
            assertThat(result.callId()).isEqualTo(CALL_ID);
            assertThat(result.status()).isEqualTo(ToolStatus.FAILED);
            assertThat(result.content()).contains("结果未知");
            assertThat(store.toolCalls(seed.runId())).singleElement()
                    .satisfies(ledger -> assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
            assertThat(entries(seed)).extracting(Entry::type).contains(RUN_RESUMED);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldStopARunThatReachesTheDefaultRestartLimit() throws Exception {
        RecoveryTools tools = new RecoveryTools();
        Seed seed = seed(ToolLedgerStatus.PENDING, RiskLevel.READ_ONLY, true, "echo", READ_ARGUMENTS, 4);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(new ScriptedFakeModel(), tools, DEFAULT_LIMIT);
        try {
            awaitStatus(seed.runId(), RunStatus.FAILED);

            RunRecord failed = store.run(seed.runId()).orElseThrow();
            assertThat(failed.finishCause()).isEqualTo(FinishCause.RESTART_LIMIT);
            assertThat(failed.interruptions()).as("第五次被打断后结束").isEqualTo(5);
            assertThat(tools.echoCalls()).as("超限之后不再派发").isZero();
            assertThat(entries(seed)).extracting(Entry::type)
                    .doesNotContain(RUN_RESUMED, TOOL_RESULT)
                    .endsWith(RUN_FINISHED);
            assertThat(telemetry.takeovers()).isEqualTo(1);
            assertThat(telemetry.lastInterruptions()).isEqualTo(5);
            assertThat(telemetry.restartLimits()).isEqualTo(1);
            assertThat(telemetry.lastLimit()).isEqualTo(5);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldStopARunThatReachesAConfiguredRestartLimit() throws Exception {
        RecoveryTools tools = new RecoveryTools();
        Seed seed = seed(ToolLedgerStatus.PENDING, RiskLevel.READ_ONLY, true, "echo", READ_ARGUMENTS, 1);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(new ScriptedFakeModel(), tools, 2);
        try {
            awaitStatus(seed.runId(), RunStatus.FAILED);

            RunRecord failed = store.run(seed.runId()).orElseThrow();
            assertThat(failed.finishCause()).isEqualTo(FinishCause.RESTART_LIMIT);
            assertThat(failed.interruptions()).isEqualTo(2);
            assertThat(tools.echoCalls()).isZero();
            assertThat(telemetry.lastLimit()).isEqualTo(2);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldResetInterruptionsAfterANewStateIsCommitted() throws Exception {
        RecoveryTools tools = new RecoveryTools();
        Seed seed = seed(ToolLedgerStatus.PENDING, RiskLevel.READ_ONLY, true, "echo", READ_ARGUMENTS, 3);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), tools, DEFAULT_LIMIT);
        try {
            awaitStatus(seed.runId(), RunStatus.COMPLETED);

            assertThat(tools.echoCalls()).isEqualTo(1);
            assertThat(store.run(seed.runId()).orElseThrow().interruptions())
                    .as("成功提交新状态之后打断次数清零").isZero();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldResumeARunWhosePreviousRecoveryCrashed() throws Exception {
        RecoveryTools tools = new RecoveryTools();
        Seed seed = seed(ToolLedgerStatus.PENDING, RiskLevel.READ_ONLY, true, "echo", READ_ARGUMENTS, 0);
        RunRecord running = store.run(seed.runId()).orElseThrow();
        RunRecord recovering = new RunRecord(running.runId(), running.sessionId(), RunStatus.RECOVERING,
                running.callerRef(), running.requestId(), running.configHash(), running.input(), null,
                running.turnCount(), running.interruptions(), running.usage(), running.createdAt(), null);
        assertThat(store.commit(seed.session().sessionId(), seed.runId(), seed.token(), LEASE,
                List.of(new ExecutionStore.UpdateRun(recovering)))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), tools, DEFAULT_LIMIT);
        try {
            awaitStatus(seed.runId(), RunStatus.COMPLETED);

            assertThat(tools.echoCalls()).as("上次恢复中崩溃后再接管，仍能续跑").isEqualTo(1);
            assertThat(telemetry.takeovers()).isEqualTo(1);
            assertThat(store.run(seed.runId()).orElseThrow().interruptions()).isZero();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRejectATruncatedBatchOnTakeoverInsteadOfReplayingIt() throws Exception {
        RecoveryTools tools = new RecoveryTools();
        Seed seed = seed(ToolLedgerStatus.PENDING, RiskLevel.READ_ONLY, true, "echo", READ_ARGUMENTS, 0,
                FinishReason.LENGTH);
        clock.advance(LEASE.plusSeconds(1L));
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), tools, DEFAULT_LIMIT);
        try {
            awaitStatus(seed.runId(), RunStatus.COMPLETED);

            assertThat(tools.echoCalls()).as("模型输出被截断的整批调用不得执行").isZero();
            EntryPayload.ToolResult result = toolResult(seed);
            assertThat(result.status()).isEqualTo(ToolStatus.FAILED);
            assertThat(result.content()).contains("截断");
            assertThat(store.toolCalls(seed.runId())).singleElement()
                    .satisfies(ledger -> assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
        } finally {
            kernel.shutdown();
        }
    }

    private List<Entry> entries(Seed seed) {
        return store.entries(seed.session().sessionId(), 0L);
    }

    private EntryPayload.ToolResult toolResult(Seed seed) {
        Entry result = entries(seed).stream().filter(entry -> entry.type() == TOOL_RESULT)
                .findFirst().orElseThrow();
        return (EntryPayload.ToolResult) result.payload();
    }

    private void awaitStatus(RunId runId, RunStatus expected) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline && store.run(runId).orElseThrow().status() != expected) {
            Thread.sleep(5L);
        }
        assertThat(store.run(runId).orElseThrow().status()).isEqualTo(expected);
    }

    private Kernel kernel(ModelPort port, RecoveryTools tools, int restartLimit) {
        Kernel.Builder builder = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(SCAN)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .telemetry(telemetry)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, port)
                .agent(definition);
        if (restartLimit > 0) {
            builder.restartLimit(restartLimit);
        }
        return builder.build();
    }

    private Seed seed(ToolLedgerStatus status, RiskLevel risk, boolean replaySafe, String toolName,
            String arguments, int interruptions) {
        return seed(status, risk, replaySafe, toolName, arguments, interruptions, FinishReason.TOOL_CALLS);
    }

    private Seed seed(ToolLedgerStatus status, RiskLevel risk, boolean replaySafe, String toolName,
            String arguments, int interruptions, FinishReason assistantReason) {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, QUESTION, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        RunRecord running = new RunRecord(queued.runId(), session.sessionId(), RunStatus.RUNNING,
                queued.callerRef(), queued.requestId(), queued.configHash(), queued.input(), null, FIRST_TURN,
                interruptions, Usage.NONE, queued.createdAt(), null);
        long seq = FIRST_SEQ;
        List<ExecutionStore.Write> opening = new ArrayList<>();
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), seq++,
                OUTSIDE_TURNS, new EntryPayload.SessionCreated(AGENT_KEY))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), seq++,
                OUTSIDE_TURNS, new EntryPayload.RunStarted(hash))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), seq++,
                FIRST_TURN, new EntryPayload.UserMessage(QUESTION, false))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), seq++,
                FIRST_TURN, new EntryPayload.AssistantMessage("", Usage.NONE, assistantReason))));
        opening.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), seq++,
                FIRST_TURN, new EntryPayload.ToolCallRequest(CALL_ID, toolName, arguments, risk))));
        opening.add(new ExecutionStore.AppendToolLedger(new ToolLedgerRecord(queued.runId(), CALL_ID, toolName,
                risk, replaySafe, ToolLedgerStatus.PENDING, new ToolIdempotencyKey(queued.runId(), CALL_ID), 0L)));
        opening.add(new ExecutionStore.UpdateRun(running));
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, opening)).isTrue();
        if (status == ToolLedgerStatus.DISPATCHING) {
            assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE,
                    List.of(new ExecutionStore.PermitToolLedger(new ToolIdempotencyKey(queued.runId(), CALL_ID)))))
                    .isTrue();
        }
        return new Seed(session, queued.runId(), token);
    }

    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("echo", "transferSafe", "transferManual", "transferHandBack")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 一份崩溃现场：会话、运行标识与当初的持有者令牌。
     *
     * @param session 会话记录
     * @param runId   运行标识
     * @param token   当初取得执行权时写入的令牌
     */
    private record Seed(SessionRecord session, RunId runId, HolderToken token) {
    }

    /**
     * 恢复用例用的工具：一个只读回显、一个可重放写、一个不可重放写、一个不可重放但回传模型的写。
     */
    private static final class RecoveryTools {

        private final AtomicInteger echoCalls = new AtomicInteger();
        private final AtomicInteger transferSafeCalls = new AtomicInteger();
        private final AtomicInteger transferManualCalls = new AtomicInteger();
        private final AtomicInteger transferHandBackCalls = new AtomicInteger();
        private final List<String> idempotencyKeys = new CopyOnWriteArrayList<>();

        /**
         * 回显输入文本。
         *
         * @param text 文本
         * @return 带前缀的回显
         */
        @AgentTool(name = "echo", description = "回显输入文本")
        public String echo(@ToolParam(value = "文本", name = "text") String text) {
            echoCalls.incrementAndGet();
            return "echo:" + text;
        }

        /**
         * 一个声明可重放、免确认的写工具。
         *
         * @param amount  金额
         * @param context 内核注入的调用上下文
         * @return 带前缀的文本
         */
        @AgentTool(name = "transferSafe", description = "可重放写工具", riskLevel = RiskLevel.WRITE,
                replaySafe = ToolOption.ENABLED, requiresApproval = ToolOption.DISABLED)
        public String transferSafe(@ToolParam(value = "金额", name = "amount") String amount, ToolContext context) {
            transferSafeCalls.incrementAndGet();
            idempotencyKeys.add(context.idempotencyKey().value());
            return "transferred:" + amount;
        }

        /**
         * 一个不可重放、免确认的写工具。
         *
         * @param amount 金额
         * @return 带前缀的文本
         */
        @AgentTool(name = "transferManual", description = "不可重放写工具", riskLevel = RiskLevel.WRITE,
                requiresApproval = ToolOption.DISABLED)
        public String transferManual(@ToolParam(value = "金额", name = "amount") String amount) {
            transferManualCalls.incrementAndGet();
            return "transferred:" + amount;
        }

        /**
         * 一个不可重放、但声明结果未知时回传模型的写工具。
         *
         * @param amount 金额
         * @return 带前缀的文本
         */
        @AgentTool(name = "transferHandBack", description = "不可重放写工具，结果未知回传模型",
                riskLevel = RiskLevel.WRITE, requiresApproval = ToolOption.DISABLED,
                onUnknownOutcome = UnknownOutcome.HAND_BACK_TO_MODEL)
        public String transferHandBack(@ToolParam(value = "金额", name = "amount") String amount) {
            transferHandBackCalls.incrementAndGet();
            return "transferred:" + amount;
        }

        int echoCalls() {
            return echoCalls.get();
        }

        int transferSafeCalls() {
            return transferSafeCalls.get();
        }

        int transferManualCalls() {
            return transferManualCalls.get();
        }

        int transferHandBackCalls() {
            return transferHandBackCalls.get();
        }

        List<String> idempotencyKeys() {
            return List.copyOf(idempotencyKeys);
        }
    }

    /**
     * 记录接管与重试超限的遥测替身。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        private final AtomicInteger takeovers = new AtomicInteger();
        private final AtomicInteger restartLimits = new AtomicInteger();
        private volatile int lastInterruptions;
        private volatile int lastLimit;

        /**
         * 记录一次接管与它的累计打断次数。
         *
         * @param runId         运行标识
         * @param interruptions 累计打断次数
         */
        @Override
        public void runTakenOver(RunId runId, int interruptions) {
            takeovers.incrementAndGet();
            lastInterruptions = interruptions;
        }

        /**
         * 记录一次重试超限。
         *
         * @param runId 运行标识
         * @param limit 次数上限
         */
        @Override
        public void restartLimitReached(RunId runId, int limit) {
            restartLimits.incrementAndGet();
            lastLimit = limit;
        }

        int takeovers() {
            return takeovers.get();
        }

        int restartLimits() {
            return restartLimits.get();
        }

        int lastInterruptions() {
            return lastInterruptions;
        }

        int lastLimit() {
            return lastLimit;
        }
    }
}
