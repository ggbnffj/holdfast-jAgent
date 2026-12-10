package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolExecutionMode;
import io.github.ggbnffj.holdfast.ToolOption;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 并行只读工具的对外行为：同批只读工具并行、混入写工具退化为顺序、取消整批收尾。
 *
 * 测试接缝说明：
 * 用门面驱动运行，模型是脚本替身，工具是带闩锁的测试 Bean。并行与顺序由工具线程的启动与完成顺序判定，
 * 提交仍由运行线程串行完成；取消由运行句柄触发。没有真实时延与外部依赖。
 *
 * @author liushuo
 * @date 2026/12/09
 */
@Timeout(30)
class ParallelReadOnlyToolsTest {

    /** 智能体键。 */
    private static final String AGENT_KEY = "assistant";

    /** 调用者。 */
    private static final String CALLER = "alice";

    /** 模型渠道。 */
    private static final String CHANNEL = "default";

    /** 用户输入。 */
    private static final String QUESTION = "查两个数据";

    /** 等待工具启动的秒数。 */
    private static final long WAIT_SECONDS = 5L;

    /** 已取消结果的固定说明，迟到结果不得覆盖它。 */
    private static final String CANCELLED_RESULT = "运行已取消，本次调用没有返回结果";

    /** 虚拟时钟。 */
    private final VirtualClock clock = new VirtualClock();

    /** 手动执行器，运行时机由测试掌握。 */
    private final ManualExecutor executor = new ManualExecutor();

    /** 内存执行存储。 */
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    /** 脚本化假模型。 */
    private final ScriptedFakeModel model = new ScriptedFakeModel();

    /** 测试工具。 */
    private final Tools tools = new Tools();

    /** 内核。 */
    private Kernel kernel;

    /** 会话。 */
    private AgentSession session;

    @BeforeEach
    void setUp() {
        kernel = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL, model)
                .tools(tools)
                .agent(AgentDefinition.builder()
                        .key(AGENT_KEY)
                        .systemPrompt("你是助理。")
                        .modelChannel(CHANNEL)
                        .tools("slow", "fast", "fastBlocking", "blocking", "stubborn", "writeX", "explicit")
                        .budget(new Budget(12, 40, 40000L, Duration.ofMinutes(5)))
                        .build())
                .build();
        session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
    }

    @AfterEach
    void tearDown() {
        tools.releaseAll();
        kernel.shutdown();
    }

    @Test
    void shouldRunReadOnlyToolsInParallelAndAssembleResultsBySourceOrder() throws Exception {
        model.willCallTools(List.of(call("c1", "slow"), call("c2", "fast")), new Usage(2, 1))
                .willReply("完成", new Usage(3, 2));
        RunHandle handle = session.send(Message.of(QUESTION));
        Events events = subscribe(handle);
        Thread runner = runInBackground();
        try {
            assertThat(tools.slowStarted.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
            assertThat(tools.fastDone.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
            assertThat(events.awaitFastCompleted(WAIT_SECONDS)).as("快工具的完成事件已经提交").isTrue();
            assertThat(handle.outcome().toCompletableFuture().isDone()).isFalse();
        } finally {
            tools.slowGate.countDown();
        }
        runner.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
        assertThat(runner.isAlive()).isFalse();

        assertThat(handle.outcome().toCompletableFuture().get().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(events.completedCallIds()).containsExactly("c2", "c1");
        List<EntryPayload.ToolResult> results = toolResults(handle);
        assertThat(results).extracting(EntryPayload.ToolResult::callId).containsExactly("c2", "c1");
        assertThat(results).extracting(EntryPayload.ToolResult::sourceIndex).containsExactly(1, 0);
        assertThat(results).extracting(EntryPayload.ToolResult::status).containsOnly(ToolStatus.SUCCEEDED);
        ModelRequest second = model.requests().get(1);
        assertThat(second.messages()).filteredOn(message -> message.role() == ModelMessage.Role.TOOL)
                .extracting(ModelMessage::toolCallId).containsExactly("c1", "c2");
    }

    @Test
    void shouldFallBackToSequentialWhenTheBatchContainsAWriteTool() throws Exception {
        model.willCallTools(List.of(call("c1", "fast"), call("c2", "writeX")), new Usage(2, 1))
                .willReply("完成", new Usage(3, 2));
        RunHandle handle = session.send(Message.of(QUESTION));
        runInBackground().join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));

        assertThat(handle.outcome().toCompletableFuture().get().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.writeExecutions.get()).isEqualTo(1);
        List<EntryPayload.ToolResult> results = toolResults(handle);
        assertThat(results).extracting(EntryPayload.ToolResult::callId).containsExactly("c1", "c2");
        assertThat(results).extracting(EntryPayload.ToolResult::sourceIndex).containsExactly(0, 1);
        assertThat(results).extracting(EntryPayload.ToolResult::status).containsOnly(ToolStatus.SUCCEEDED);
    }

    @Test
    void shouldRunExplicitSequentialReadOnlyToolsOneAfterAnother() throws Exception {
        model.willCallTools(List.of(call("c1", "explicit"), call("c2", "fast")), new Usage(2, 1))
                .willReply("完成", new Usage(3, 2));
        RunHandle handle = session.send(Message.of(QUESTION));
        runInBackground().join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));

        assertThat(handle.outcome().toCompletableFuture().get().status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(tools.executionOrder).containsExactly("explicit", "fast");
    }

    @Test
    void shouldCancelTheWholeBatchAndWriteCancelledResults() throws Exception {
        model.willCallTools(List.of(call("c1", "slow"), call("c2", "fastBlocking")), new Usage(2, 1));
        RunHandle handle = session.send(Message.of(QUESTION));
        Thread runner = runInBackground();
        assertThat(tools.slowStarted.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
        assertThat(tools.fastBlockingStarted.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();

        handle.cancel("改主意了");
        runner.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
        tools.releaseAll();

        assertThat(handle.outcome().toCompletableFuture().get().status()).isEqualTo(RunStatus.CANCELLED);
        List<EntryPayload.ToolResult> results = toolResults(handle);
        assertThat(results).extracting(EntryPayload.ToolResult::callId).containsExactly("c1", "c2");
        assertThat(results).extracting(EntryPayload.ToolResult::status).containsOnly(ToolStatus.CANCELLED);
        assertThat(results).extracting(EntryPayload.ToolResult::content).containsOnly(CANCELLED_RESULT);
    }

    @Test
    void shouldLimitParallelismByTheAgentDefinition() throws Exception {
        RecordingTelemetry telemetry = new RecordingTelemetry();
        Kernel limited = kernel(definition(2), null, null, null, telemetry);
        try {
            AgentSession limitedSession = limited.open(SessionSpec.of(AGENT_KEY, CALLER));
            model.willCallTools(List.of(call("c1", "blocking"), call("c2", "blocking"),
                    call("c3", "blocking"), call("c4", "blocking")), new Usage(2, 1))
                    .willReply("完成", new Usage(3, 2));
            RunHandle handle = limitedSession.send(Message.of(QUESTION));
            Thread runner = runInBackground();
            assertThat(tools.blockingEntered.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
            assertThat(tools.blockingMax.get()).as("并行上限为 2，同时只有两个工具在跑").isEqualTo(2);
            tools.blockingGate.countDown();
            runner.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
            assertThat(runner.isAlive()).isFalse();

            assertThat(handle.outcome().toCompletableFuture().get().status()).isEqualTo(RunStatus.COMPLETED);
            List<EntryPayload.ToolResult> results = toolResults(limitedSession, handle);
            assertThat(results).extracting(EntryPayload.ToolResult::callId)
                    .containsExactlyInAnyOrder("c1", "c2", "c3", "c4");
            assertThat(results).extracting(EntryPayload.ToolResult::status)
                    .containsOnly(ToolStatus.SUCCEEDED);
            assertThat(telemetry.batchParallelism()).as("遥测记录实际并行度").isEqualTo(2);
            assertThat(telemetry.batchSize()).isEqualTo(4);
        } finally {
            limited.shutdown();
        }
    }

    @Test
    void shouldFallBackToSequentialWhenTheBatchExecutorRejects() throws Exception {
        RecordingTelemetry telemetry = new RecordingTelemetry();
        Executor rejecting = command -> {
            throw new RejectedExecutionException("线程池已满");
        };
        Kernel degraded = kernel(definition(2), rejecting, null, null, telemetry);
        try {
            AgentSession degradedSession = degraded.open(SessionSpec.of(AGENT_KEY, CALLER));
            model.willCallTools(List.of(call("c1", "fast"), call("c2", "fast")), new Usage(2, 1))
                    .willReply("完成", new Usage(3, 2));
            RunHandle handle = degradedSession.send(Message.of(QUESTION));
            Thread runner = runInBackground();
            runner.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
            assertThat(runner.isAlive()).isFalse();

            assertThat(handle.outcome().toCompletableFuture().get().status())
                    .as("线程池拒绝不让运行以内部异常结束").isEqualTo(RunStatus.COMPLETED);
            List<EntryPayload.ToolResult> results = toolResults(degradedSession, handle);
            assertThat(results).extracting(EntryPayload.ToolResult::callId).containsExactly("c1", "c2");
            assertThat(results).extracting(EntryPayload.ToolResult::status).containsOnly(ToolStatus.SUCCEEDED);
            assertThat(telemetry.batchParallelism()).as("退化后没有并行").isZero();
        } finally {
            degraded.shutdown();
        }
    }

    @Test
    void shouldFailOnlyTheTimedOutCallAndAssembleTheRestBySourceIndex() throws Exception {
        RecordingTelemetry telemetry = new RecordingTelemetry();
        Kernel timed = kernel(definition(2), null, null, Duration.ofMillis(200L), telemetry);
        try {
            AgentSession timedSession = timed.open(SessionSpec.of(AGENT_KEY, CALLER));
            model.willCallTools(List.of(call("c1", "slow"), call("c2", "fast")), new Usage(2, 1))
                    .willReply("完成", new Usage(3, 2));
            RunHandle handle = timedSession.send(Message.of(QUESTION));
            Events events = subscribe(timed, handle);
            Thread runner = runInBackground();
            runner.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
            assertThat(runner.isAlive()).isFalse();

            assertThat(handle.outcome().toCompletableFuture().get().status()).isEqualTo(RunStatus.COMPLETED);
            List<EntryPayload.ToolResult> results = toolResults(timedSession, handle);
            assertThat(results).extracting(EntryPayload.ToolResult::callId).containsExactly("c2", "c1");
            assertThat(results).extracting(EntryPayload.ToolResult::sourceIndex).containsExactly(1, 0);
            assertThat(results).extracting(EntryPayload.ToolResult::status)
                    .containsExactly(ToolStatus.SUCCEEDED, ToolStatus.TIMEOUT);
            assertThat(events.completedCallIds()).as("快工具先完成，超时只影响慢调用")
                    .containsExactly("c2", "c1");
        } finally {
            timed.shutdown();
        }
    }

    @Test
    void shouldRecordTheLeftoverToolAndKeepItsLedgerOpenOnCancel() throws Exception {
        RecordingTelemetry telemetry = new RecordingTelemetry();
        Kernel graceLimited = kernel(definition(2), null, Duration.ofMillis(500L), null, telemetry);
        try {
            AgentSession graceSession = graceLimited.open(SessionSpec.of(AGENT_KEY, CALLER));
            model.willCallTools(List.of(call("c1", "fast"), call("c2", "stubborn")), new Usage(2, 1));
            RunHandle handle = graceSession.send(Message.of(QUESTION));
            Thread runner = runInBackground();
            assertThat(tools.stubbornStarted.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();

            handle.cancel("用户取消");
            runner.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
            assertThat(runner.isAlive()).as("宽限之后不再等工具").isFalse();

            assertThat(handle.outcome().toCompletableFuture().get().status()).isEqualTo(RunStatus.CANCELLED);
            assertThat(telemetry.leftBehindCallIds()).containsExactly("c2");
            assertThat(telemetry.cleanupLeftovers()).isEqualTo(1);
            EntryPayload.ToolResult late = toolResults(graceSession, handle).stream()
                    .filter(result -> result.callId().equals("c2")).findFirst().orElseThrow();
            assertThat(late.status()).isEqualTo(ToolStatus.CANCELLED);
            assertThat(late.content()).as("迟到结果被丢弃").isEqualTo(CANCELLED_RESULT);
            assertThat(store.toolCalls(handle.runId()))
                    .filteredOn(ledger -> ledger.callId().equals("c2"))
                    .singleElement().satisfies(ledger -> assertThat(ledger.status())
                            .as("遗留工具的台账保持未结束").isNotEqualTo(ToolLedgerStatus.FINISHED));
        } finally {
            tools.releaseAll();
            graceLimited.shutdown();
        }
    }

    private Thread runInBackground() {
        Thread runner = new Thread(executor::runAll, "parallel-test-runner");
        runner.setDaemon(true);
        runner.start();
        return runner;
    }

    private Events subscribe(RunHandle handle) {
        return subscribe(kernel, handle);
    }

    private static Events subscribe(Kernel kernel, RunHandle handle) {
        Events events = new Events();
        kernel.events(handle.runId()).subscribe(events);
        return events;
    }

    private List<EntryPayload.ToolResult> toolResults(RunHandle handle) {
        return toolResults(session, handle);
    }

    private static List<EntryPayload.ToolResult> toolResults(AgentSession session, RunHandle handle) {
        List<EntryPayload.ToolResult> results = new ArrayList<>();
        for (Entry entry : session.entries(0L)) {
            if (entry.runId().equals(handle.runId())
                    && entry.payload() instanceof EntryPayload.ToolResult result) {
                results.add(result);
            }
        }
        return results;
    }

    /**
     * 用给定并行度构造智能体定义，工具白名单与默认定义一致。
     *
     * @param parallelism 只读工具并行度
     * @return 智能体定义
     */
    private static AgentDefinition definition(int parallelism) {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("slow", "fast", "fastBlocking", "blocking", "stubborn", "writeX", "explicit")
                .budget(new Budget(12, 40, 40000L, Duration.ofMinutes(5)))
                .parallelism(parallelism)
                .build();
    }

    /**
     * 用可选的批次执行器、取消宽限、工具超时与遥测构造内核。
     *
     * @param definition  智能体定义
     * @param batch       工具批次执行器，为空时用内核默认
     * @param cancelGrace 取消宽限，为空时用内核默认
     * @param toolTimeout 工具超时，为空时用内核默认
     * @param telemetry   遥测，为空时不记录
     * @return 内核
     */
    private Kernel kernel(AgentDefinition definition, Executor batch, Duration cancelGrace, Duration toolTimeout,
            RunTelemetry telemetry) {
        Kernel.Builder builder = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL, model)
                .tools(tools)
                .agent(definition);
        if (batch != null) {
            builder.toolBatchExecutor(batch);
        }
        if (cancelGrace != null) {
            builder.cancelGrace(cancelGrace);
        }
        if (toolTimeout != null) {
            builder.toolTimeout(toolTimeout);
        }
        if (telemetry != null) {
            builder.telemetry(telemetry);
        }
        return builder.build();
    }

    private static ToolCall call(String callId, String toolName) {
        return new ToolCall(callId, toolName, "{}");
    }

    /**
     * 收集工具完成事件。
     */
    private static final class Events implements Flow.Subscriber<AgentEvent> {

        /** 收到的全部事件。 */
        private final List<AgentEvent> events = new CopyOnWriteArrayList<>();

        /** 快工具 c2 的完成事件已经到达。 */
        private final CountDownLatch fastCompleted = new CountDownLatch(1);

        /**
         * 请求全部事件。接口说明见事件流订阅。
         *
         * @param subscription 订阅
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            subscription.request(Long.MAX_VALUE);
        }

        /**
         * 记一个事件。接口说明见事件流订阅。
         *
         * @param item 事件
         */
        @Override
        public void onNext(AgentEvent item) {
            events.add(item);
            if (item instanceof AgentEvent.ToolCompleted completed && "c2".equals(completed.callId())) {
                fastCompleted.countDown();
            }
        }

        /**
         * 等快工具的完成事件真正提交，避免测试在事件落库之前放开慢工具。
         *
         * @param seconds 等待秒数
         * @return 已经到达时为 true
         * @throws InterruptedException 等待被中断
         */
        private boolean awaitFastCompleted(long seconds) throws InterruptedException {
            return fastCompleted.await(seconds, TimeUnit.SECONDS);
        }

        /**
         * 忽略错误。接口说明见事件流订阅。
         *
         * @param throwable 错误
         */
        @Override
        public void onError(Throwable throwable) {
        }

        /**
         * 忽略结束。接口说明见事件流订阅。
         */
        @Override
        public void onComplete() {
        }

        /**
         * 工具完成事件里的调用标识，按完成顺序。
         *
         * @return 调用标识
         */
        private List<String> completedCallIds() {
            return events.stream()
                    .filter(event -> event instanceof AgentEvent.ToolCompleted)
                    .map(event -> ((AgentEvent.ToolCompleted) event).callId())
                    .toList();
        }
    }

    /**
     * 记录并行批次与遗留调用遥测的测试替身。
     */
    private static final class RecordingTelemetry implements RunTelemetry {

        /** 最近一次批次大小，没有批次时保持 -1。 */
        private volatile int batchSize = -1;

        /** 最近一次批次实际并行度，没有批次时保持 -1。 */
        private volatile int batchParallelism = -1;

        /** 取消时记录的遗留调用标识，按记录顺序。 */
        private final List<String> leftBehind = new CopyOnWriteArrayList<>();

        /** 清理完成时上报的遗留工具数，没有清理时保持 -1。 */
        private volatile int cleanupLeftovers = -1;

        /**
         * 记一次并行批次指标。
         *
         * @param runId       运行标识
         * @param size        批大小
         * @param parallelism 实际并行度
         * @param discarded   丢弃数
         */
        @Override
        public void toolBatch(RunId runId, int size, int parallelism, int discarded) {
            this.batchSize = size;
            this.batchParallelism = parallelism;
        }

        /**
         * 记一次遗留调用。
         *
         * @param runId         运行标识
         * @param callId        调用标识
         * @param elapsedMillis 已等待毫秒数
         */
        @Override
        public void toolLeftBehind(RunId runId, String callId, long elapsedMillis) {
            leftBehind.add(callId);
        }

        /**
         * 记一次清理完成。
         *
         * @param runId         运行标识
         * @param at            清理完成时刻
         * @param leftovers     遗留工具数
         * @param cleanupMillis 清理耗时毫秒数
         */
        @Override
        public void cleanupCompleted(RunId runId, java.time.Instant at, int leftovers, long cleanupMillis) {
            this.cleanupLeftovers = leftovers;
        }

        int batchSize() {
            return batchSize;
        }

        int batchParallelism() {
            return batchParallelism;
        }

        List<String> leftBehindCallIds() {
            return List.copyOf(leftBehind);
        }

        int cleanupLeftovers() {
            return cleanupLeftovers;
        }
    }

    /**
     * 测试工具：慢只读、快只读、写工具与显式顺序只读。
     */
    public static final class Tools {

        /** 慢工具启动闩锁。 */
        private final CountDownLatch slowStarted = new CountDownLatch(1);

        /** 慢工具放行闩锁。 */
        private final CountDownLatch slowGate = new CountDownLatch(1);

        /** 快工具完成闩锁。 */
        private final CountDownLatch fastDone = new CountDownLatch(1);

        /** 取消用例里的第二个只读工具启动闩锁。 */
        private final CountDownLatch fastBlockingStarted = new CountDownLatch(1);

        /** 取消用例里的第二个只读工具放行闩锁。 */
        private final CountDownLatch fastBlockingGate = new CountDownLatch(1);

        /** 写工具执行次数。 */
        private final AtomicInteger writeExecutions = new AtomicInteger();

        /** 显式顺序与快工具的执行顺序。 */
        private final List<String> executionOrder = new CopyOnWriteArrayList<>();

        /** 并行阻塞工具的当前并发数。 */
        private final AtomicInteger blockingCurrent = new AtomicInteger();

        /** 并行阻塞工具达到过的最大并发数。 */
        private final AtomicInteger blockingMax = new AtomicInteger();

        /** 两个阻塞工具都已经进入。 */
        private final CountDownLatch blockingEntered = new CountDownLatch(2);

        /** 阻塞工具的放行闩锁。 */
        private final CountDownLatch blockingGate = new CountDownLatch(1);

        /** 不响应中断的工具已经进入。 */
        private final CountDownLatch stubbornStarted = new CountDownLatch(1);

        /** 不响应中断的工具的放行闩锁。 */
        private final CountDownLatch stubbornGate = new CountDownLatch(1);

        /** 不响应中断的工具真正返回的迟到结果。 */
        private static final String STUBBORN_LATE_RESULT = "stubborn:迟到";

        /**
         * 慢只读工具。
         *
         * @return 结果
         */
        @AgentTool(name = "slow", description = "慢只读")
        public String slow() {
            slowStarted.countDown();
            await(slowGate);
            return "slow";
        }

        /**
         * 快只读工具。
         *
         * @return 结果
         */
        @AgentTool(name = "fast", description = "快只读")
        public String fast() {
            fastDone.countDown();
            executionOrder.add("fast");
            return "fast";
        }

        /**
         * 取消用例里的第二个只读工具。
         *
         * @return 结果
         */
        @AgentTool(name = "fastBlocking", description = "阻塞只读")
        public String fastBlocking() {
            fastBlockingStarted.countDown();
            await(fastBlockingGate);
            return "fastBlocking";
        }

        /**
         * 并行上限用例里的阻塞只读工具：记录并发数，等测试放行。
         *
         * @return 结果
         */
        @AgentTool(name = "blocking", description = "并行阻塞只读")
        public String blocking() {
            int current = blockingCurrent.incrementAndGet();
            blockingMax.accumulateAndGet(current, Math::max);
            blockingEntered.countDown();
            await(blockingGate);
            blockingCurrent.decrementAndGet();
            return "blocking";
        }

        /**
         * 不响应中断的只读工具：取消后仍然阻塞，直到测试放行才返回迟到结果。
         *
         * @return 迟到结果
         */
        @AgentTool(name = "stubborn", description = "不响应中断的只读")
        public String stubborn() {
            stubbornStarted.countDown();
            boolean released = false;
            while (!released) {
                try {
                    released = stubbornGate.await(WAIT_SECONDS, TimeUnit.SECONDS);
                } catch (InterruptedException exception) {
                    // 故意不响应中断，证明取消收尾只按宽限等待，不依赖工具配合。
                }
            }
            return STUBBORN_LATE_RESULT;
        }

        /**
         * 写工具，显式免确认以便验证混批退化而不挂起。
         *
         * @return 结果
         */
        @AgentTool(name = "writeX", description = "写工具", riskLevel = RiskLevel.WRITE,
                requiresApproval = ToolOption.DISABLED)
        public String writeX() {
            writeExecutions.incrementAndGet();
            return "written";
        }

        /**
         * 显式顺序的只读工具。
         *
         * @return 结果
         */
        @AgentTool(name = "explicit", description = "显式顺序只读", executionMode = ToolExecutionMode.SEQUENTIAL)
        public String explicit() {
            executionOrder.add("explicit");
            return "explicit";
        }

        /**
         * 放行全部闩锁。
         */
        private void releaseAll() {
            slowGate.countDown();
            fastBlockingGate.countDown();
            blockingGate.countDown();
            stubbornGate.countDown();
        }

        /**
         * 等待闩锁；被取消中断时直接返回。
         *
         * @param gate 闩锁
         */
        private static void await(CountDownLatch gate) {
            try {
                gate.await(WAIT_SECONDS, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
