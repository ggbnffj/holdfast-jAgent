package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.FaultyExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_USER;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_RESUMED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.SESSION_CREATED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 存储错误姿态的测试：提交失败时运行立即停手并尽量以存储失败收尾，收尾也失败时交给接管路径；
 * 同时验证订阅者抛异常只影响自己。
 *
 * 测试接缝说明：
 * 只跑内存适配器，外面包一层故障装饰器。装饰器能在指定次数提交时注入提交前或提交后的断连，
 * 计数器用来确认内核没有原地重试；虚拟时钟用来让租约过期，第二个内核实例负责接管。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class StorageErrorTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "你好";
    private static final String ANSWER = "回答";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration SCAN = Duration.ofMillis(20L);
    private static final Duration WAIT = Duration.ofSeconds(3);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int SECOND_COMMIT = 2;
    private static final int MANY = Integer.MAX_VALUE;

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore memory = new InMemoryExecutionStore(clock);
    private final FaultyExecutionStore store = new FaultyExecutionStore(memory);
    private final AgentDefinition definition = definition();

    @Test
    void shouldFinishWithStorageFailedWhenACommitFailsAfterItLanded() throws Exception {
        store.failCommits(SECOND_COMMIT, 1, FaultyExecutionStore.CommitFault.AFTER);
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), Duration.ZERO);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));

            RunOutcome outcome = handle.outcome().toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
            assertThat(outcome.cause()).isEqualTo(FinishCause.STORAGE_FAILED);
            assertThat(store.commits()).as("内核不重试失败的那次提交").isEqualTo(3);
            assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.FAILED);
            assertThat(store.activeRun(session.sessionId())).as("执行权已经释放").isEmpty();
            List<Entry> entries = store.entries(session.sessionId(), 0L);
            assertThat(entries).extracting(Entry::type)
                    .containsExactly(SESSION_CREATED, RUN_STARTED, MESSAGE_USER, MESSAGE_ASSISTANT, RUN_FINISHED);
            assertThat(((EntryPayload.RunFinished) entries.get(entries.size() - 1).payload()).cause())
                    .isEqualTo(FinishCause.STORAGE_FAILED);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldNotWriteTheAnswerWhenTheCommitDidNotLand() throws Exception {
        store.failCommits(SECOND_COMMIT, 1, FaultyExecutionStore.CommitFault.BEFORE);
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), Duration.ZERO);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));

            handle.outcome().toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(store.run(handle.runId()).orElseThrow().finishCause())
                    .isEqualTo(FinishCause.STORAGE_FAILED);
            assertThat(store.entries(session.sessionId(), 0L)).extracting(Entry::type)
                    .as("没有落库的回答不能出现在条目里")
                    .containsExactly(SESSION_CREATED, RUN_STARTED, MESSAGE_USER, RUN_FINISHED);
            assertThat(store.activeRun(session.sessionId())).isEmpty();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldCompleteFromStoreWhenTheTerminalCommitLandedBeforeTheFailure() throws Exception {
        store.failCommits(3, 1, FaultyExecutionStore.CommitFault.AFTER);
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), Duration.ZERO);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));

            RunOutcome outcome = handle.outcome().toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(outcome.status()).as("失败的提交其实已经落成终态").isEqualTo(RunStatus.COMPLETED);
            assertThat(outcome.cause()).isEqualTo(FinishCause.GOAL_REACHED);
            assertThat(store.commits()).as("不再补写终态").isEqualTo(3);
            assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(store.activeRun(session.sessionId())).isEmpty();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRecoverThroughTakeoverAfterTheStorageComesBack() throws Exception {
        store.failCommits(SECOND_COMMIT, MANY, FaultyExecutionStore.CommitFault.BEFORE);
        Kernel first = kernel(new ScriptedFakeModel().willReply("不会落库的回答", new Usage(1, 1)), Duration.ZERO);
        AgentSession session = first.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        try {
            assertThatThrownBy(() -> handle.outcome().toCompletableFuture().get(WAIT.toMillis(),
                    TimeUnit.MILLISECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(StorageException.class);
            RunRecord stuck = store.run(handle.runId()).orElseThrow();
            assertThat(stuck.status()).as("收尾也失败时运行停在运行中").isEqualTo(RunStatus.RUNNING);
            assertThat(stuck.turnCount()).isZero();
            assertThat(store.entries(session.sessionId(), 0L)).extracting(Entry::type)
                    .as("停止之前已经落库的条目没有丢")
                    .containsExactly(SESSION_CREATED, RUN_STARTED, MESSAGE_USER);

            store.heal();
            clock.advance(LEASE.plusSeconds(1L));
            Kernel second = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), SCAN);
            try {
                awaitStatus(handle.runId(), RunStatus.COMPLETED);

                List<Entry> entries = store.entries(session.sessionId(), 0L);
                assertThat(entries).filteredOn(entry -> entry.type() == RUN_RESUMED).hasSize(1);
                assertThat(entries).filteredOn(entry -> entry.type() == MESSAGE_ASSISTANT)
                        .extracting(entry -> ((EntryPayload.AssistantMessage) entry.payload()).text())
                        .containsExactly(ANSWER);
                assertThat(entries).filteredOn(entry -> entry.type() == RUN_FINISHED).singleElement()
                        .satisfies(entry -> assertThat(((EntryPayload.RunFinished) entry.payload()).cause())
                                .isEqualTo(FinishCause.GOAL_REACHED));
            } finally {
                second.shutdown();
            }
        } finally {
            first.shutdown();
        }
    }

    @Test
    void shouldKeepOtherSubscribersRunningWhenOneThrows() throws Exception {
        Kernel kernel = kernel(new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)), Duration.ZERO);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));
            RecordingSubscriber recording = new RecordingSubscriber();
            handle.events().subscribe(new ThrowingSubscriber());
            handle.events().subscribe(recording);

            handle.outcome().toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(recording.awaitDone(WAIT)).as("其余监听器照常收完事件").isTrue();
            assertThat(recording.types()).contains(AgentEvent.RunStarted.class, AgentEvent.MessageCompleted.class,
                    AgentEvent.RunCompleted.class);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldPairAnOpenToolCallWhenAStorageCommitFails() throws Exception {
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(new ToolCall("c1", "echo", "{\"text\":\"你好\"}")), new Usage(1, 1))
                .willReply(ANSWER, new Usage(1, 1));
        store.failCommits(3, 1, FaultyExecutionStore.CommitFault.BEFORE);
        Kernel kernel = toolKernel(model);
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
            RunHandle handle = session.send(Message.of(QUESTION));

            RunOutcome outcome = handle.outcome().toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
            assertThat(outcome.cause()).isEqualTo(FinishCause.STORAGE_FAILED);
            List<Entry> entries = store.entries(session.sessionId(), 0L);
            assertThat(entries).extracting(Entry::type).containsExactly(SESSION_CREATED, RUN_STARTED, MESSAGE_USER,
                    MESSAGE_ASSISTANT, EntryType.TOOL_CALL, EntryType.TOOL_RESULT, RUN_FINISHED);
            EntryPayload.ToolResult result = (EntryPayload.ToolResult) entries.get(5).payload();
            assertThat(result.callId()).isEqualTo("c1");
            assertThat(result.status()).isEqualTo(ToolStatus.FAILED);
            assertThat(store.activeRun(session.sessionId())).isEmpty();
        } finally {
            kernel.shutdown();
        }
    }

    private void awaitStatus(RunId runId, RunStatus expected) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline && store.run(runId).orElseThrow().status() != expected) {
            Thread.sleep(5L);
        }
        assertThat(store.run(runId).orElseThrow().status()).isEqualTo(expected);
    }

    private Kernel kernel(ModelPort port, Duration scanInterval) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(scanInterval)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .model(CHANNEL, port)
                .agent(definition)
                .build();
    }

    private Kernel toolKernel(ModelPort port) {
        AgentDefinition toolDefinition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools("echo")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .progressPersistInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(new FakeTools())
                .model(CHANNEL, port)
                .agent(toolDefinition)
                .build();
    }

    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 收到第一个事件就抛异常的订阅者：只能让它自己停止，其余订阅者照常收完。
     */
    private static final class ThrowingSubscriber implements Flow.Subscriber<AgentEvent> {

        /**
         * 订阅时申请全部事件。
         *
         * @param subscription 订阅凭证
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            subscription.request(Long.MAX_VALUE);
        }

        /**
         * 每个事件都抛出异常。
         *
         * @param event 事件
         */
        @Override
        public void onNext(AgentEvent event) {
            throw new IllegalStateException("订阅者坏了");
        }

        /**
         * 出错时不处理。
         *
         * @param throwable 错误
         */
        @Override
        public void onError(Throwable throwable) {
        }

        /**
         * 完成时不处理。
         */
        @Override
        public void onComplete() {
        }
    }

    /**
     * 记录事件类型并在完成时放行等待的订阅者。
     */
    private static final class RecordingSubscriber implements Flow.Subscriber<AgentEvent> {

        /** 收到的事件类型。 */
        private final List<Class<?>> types = new CopyOnWriteArrayList<>();

        /** 事件流完成时完成。 */
        private final CompletableFuture<Void> done = new CompletableFuture<>();

        /**
         * 订阅时申请全部事件。
         *
         * @param subscription 订阅凭证
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            subscription.request(Long.MAX_VALUE);
        }

        /**
         * 记下事件类型。
         *
         * @param event 事件
         */
        @Override
        public void onNext(AgentEvent event) {
            types.add(event.getClass());
        }

        /**
         * 出错时以异常完成。
         *
         * @param throwable 错误
         */
        @Override
        public void onError(Throwable throwable) {
            done.completeExceptionally(throwable);
        }

        /**
         * 事件流完成。
         */
        @Override
        public void onComplete() {
            done.complete(null);
        }

        /**
         * 等事件流完成。
         *
         * @param timeout 最长等待时间
         * @return 在时限内完成时为 true
         */
        boolean awaitDone(Duration timeout) {
            try {
                done.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                return true;
            } catch (Exception exception) {
                return false;
            }
        }

        /**
         * 收到的事件类型。
         *
         * @return 类型列表
         */
        List<Class<?>> types() {
            return List.copyOf(types);
        }
    }
}
