package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.ControlledModel;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.CommitRecordingStore;
import io.github.ggbnffj.holdfast.testing.EventCollector;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 流式输出的规则测试：增量实时到达、进度延迟落库、慢订阅者不拖住运行。
 *
 * 测试接缝说明：
 * 用手动执行器掌握运行线程，用可手动控制的假模型掌握增量到达的时刻，用提交记录器观察哪些提交被延迟。
 * 提交记录器在第一次只含进度的提交时放开闩，测试不用轮询或睡眠。慢订阅者用闩卡住分发线程，
 * 验证运行照样能结束、持久事件照样不丢。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class StreamingRunTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String SYSTEM_PROMPT = "你是助理。";
    private static final String QUESTION = "你好";
    private static final String FIRST_PART = "第一段";
    private static final String SECOND_PART = "第二段";
    private static final Usage USAGE = new Usage(3, 5);
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration SHORT_INTERVAL = Duration.ofMillis(20);
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final long TOKEN_BUDGET = 40000L;
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final int MANY_DELTAS = 100;

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor manual = new ManualExecutor();
    private final InMemoryExecutionStore memory = new InMemoryExecutionStore(clock);
    private final CommitRecordingStore store = new CommitRecordingStore(memory);
    private final AgentDefinition definition = AgentDefinition.builder()
            .key(AGENT_KEY)
            .systemPrompt(SYSTEM_PROMPT)
            .modelChannel(CHANNEL)
            .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
            .build();

    @Test
    void shouldPersistProgressWhileStreamingAndClearItOnCompletion() throws Exception {
        ControlledModel model = new ControlledModel();
        Kernel kernel = kernel(model, SHORT_INTERVAL);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        EventCollector events = EventCollector.subscribe(handle.events());
        CompletableFuture<Void> running = CompletableFuture.runAsync(manual::runAll);

        assertThat(model.awaitSubscribed(WAIT)).isTrue();
        model.delta(FIRST_PART);
        assertThat(events.awaitEventCount(2, WAIT)).as("运行开始与第一段增量已经到达").isTrue();
        assertThat(memory.progress(handle.runId())).as("虚拟时间没走，不写进度").isEmpty();

        clock.advance(SHORT_INTERVAL);
        model.delta(SECOND_PART);

        assertThat(store.awaitProgress(WAIT)).as("到点写了一次进度").isTrue();
        assertThat(memory.progress(handle.runId())).hasValueSatisfying(text ->
                assertThat(text).startsWith(FIRST_PART));
        assertThat(memory.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.RUNNING);
        assertThat(session.entries(0L))
                .filteredOn(entry -> entry.type() == EntryType.MESSAGE_ASSISTANT)
                .as("进度落库时助手条目还没写").isEmpty();

        model.complete(USAGE);
        running.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.text()).isEqualTo(FIRST_PART + SECOND_PART);
        assertThat(memory.progress(handle.runId())).as("回合完成时清除进度").isEmpty();
        Entry assistant = assistantEntry(session);
        assertThat(assistant.payload())
                .isEqualTo(new EntryPayload.AssistantMessage(FIRST_PART + SECOND_PART, USAGE));
        assertThat(events.awaitTerminated(WAIT)).isTrue();
        assertThat(events.typeNames()).containsSubsequence("MessageDelta", "MessageDelta", "MessageCompleted",
                "RunCompleted");
        assertImmediateCommitsAreNotDelayed();
    }

    @Test
    void shouldNotPersistProgressWhenTheIntervalIsZero() throws Exception {
        ControlledModel model = new ControlledModel();
        Kernel kernel = kernel(model, Duration.ZERO);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        CompletableFuture<Void> running = CompletableFuture.runAsync(manual::runAll);

        assertThat(model.awaitSubscribed(WAIT)).isTrue();
        model.delta(FIRST_PART);
        model.complete(USAGE);
        running.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.text()).isEqualTo(FIRST_PART);
        assertThat(store.progressOnlyCommits()).as("间隔为零等于只推不存").isEmpty();
        assertThat(memory.progress(handle.runId())).isEmpty();
    }

    @Test
    void shouldNotLetTheSlowestSubscriberDelayTheRun() throws Exception {
        ScriptedFakeModel model = new ScriptedFakeModel();
        model.willReply("回答");
        Kernel kernel = kernel(model, Duration.ofSeconds(1));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        EventCollector fast = EventCollector.subscribe(handle.events());
        BlockingSubscriber slow = new BlockingSubscriber();
        handle.events().subscribe(slow);
        CompletableFuture<Void> running = CompletableFuture.runAsync(manual::runAll);

        assertThat(slow.awaitFirstEvent(WAIT)).as("慢订阅者已经卡在回调里").isTrue();
        RunOutcome outcome = handle.outcome().toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(slow.finished()).as("运行结束时慢订阅者仍被卡住").isFalse();
        assertThat(fast.awaitTerminated(WAIT)).isTrue();

        slow.release();
        assertThat(slow.awaitTerminated(WAIT)).isTrue();
        assertThat(slow.typeNames()).contains("RunStarted", "MessageCompleted", "RunCompleted");
        assertThat(fast.typeNames()).contains("RunStarted", "MessageCompleted", "RunCompleted");
        running.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Test
    void shouldDropDeltasButKeepPersistentEventsForASlowSubscriber() throws Exception {
        ControlledModel model = new ControlledModel();
        Kernel kernel = kernel(model, Duration.ZERO);
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        EventCollector fast = EventCollector.subscribe(handle.events());
        BlockingSubscriber slow = new BlockingSubscriber();
        handle.events().subscribe(slow);
        CompletableFuture<Void> running = CompletableFuture.runAsync(manual::runAll);

        assertThat(model.awaitSubscribed(WAIT)).isTrue();
        assertThat(slow.awaitFirstEvent(WAIT)).isTrue();
        StringBuilder text = new StringBuilder();
        for (int index = 0; index < MANY_DELTAS; index++) {
            String delta = "x";
            text.append(delta);
            model.delta(delta);
        }
        model.complete(USAGE);
        running.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
        RunOutcome outcome = handle.outcome().toCompletableFuture().join();

        assertThat(outcome.text()).isEqualTo(text.toString());
        assertThat(fast.awaitTerminated(WAIT)).isTrue();

        slow.release();
        assertThat(slow.awaitTerminated(WAIT)).isTrue();
        assertThat(slow.typeNames()).as("持久事件不丢").contains("RunStarted", "MessageCompleted", "RunCompleted");
        assertThat(slow.events())
                .filteredOn(event -> event instanceof AgentEvent.MessageCompleted)
                .singleElement()
                .extracting(event -> ((AgentEvent.MessageCompleted) event).text())
                .isEqualTo(text.toString());
    }

    private void assertImmediateCommitsAreNotDelayed() {
        assertThat(store.progressOnlyCommits()).allSatisfy(writes -> {
            assertThat(writes).hasSize(1);
            assertThat(writes.get(0)).isInstanceOf(ExecutionStore.UpdateProgress.class);
        });
        List<List<ExecutionStore.Write>> immediate = store.commits().stream()
                .filter(writes -> writes.stream()
                        .anyMatch(write -> !(write instanceof ExecutionStore.UpdateProgress)))
                .toList();
        assertThat(store.commits()).hasSize(3 + store.progressOnlyCommits().size());
        assertThat(immediate).as("只有三次真正的提交带条目、状态或释放执行权").hasSize(3);
        assertThat(immediate.get(0)).extracting(write -> write.getClass().getSimpleName())
                .containsExactly("AppendEntry", "AppendEntry", "AppendEntry", "UpdateRun");
        assertThat(immediate.get(1)).extracting(write -> write.getClass().getSimpleName())
                .containsExactly("AppendEntry", "UpdateRun", "UpdateProgress");
        assertThat(immediate.get(2)).extracting(write -> write.getClass().getSimpleName())
                .containsExactly("AppendEntry", "UpdateRun", "UpdateProgress", "ReleaseExecutionRight");
    }

    private Kernel kernel(ModelPort model, Duration interval) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(manual)
                .scanInterval(Duration.ZERO)
                .progressPersistInterval(interval)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
    }

    private static Entry assistantEntry(AgentSession session) {
        List<Entry> entries = session.entries(0L);
        return entries.stream()
                .filter(entry -> entry.type() == EntryType.MESSAGE_ASSISTANT)
                .findFirst()
                .orElseThrow();
    }

    /**
     * 会卡在第一个事件上的订阅者：用来模拟最慢的消费者。
     *
     * @author liushuo
     * @date 2026/12/05
     */
    private static final class BlockingSubscriber implements Flow.Subscriber<AgentEvent> {

        private final List<AgentEvent> events = new CopyOnWriteArrayList<>();
        private final CountDownLatch firstEvent = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final CountDownLatch terminated = new CountDownLatch(1);
        private volatile boolean terminal;

        /**
         * 一订阅就申请全部事件。
         *
         * @param subscription 订阅凭证
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            subscription.request(Long.MAX_VALUE);
        }

        /**
         * 记下事件；第一个事件到达时卡住，直到测试放开。
         *
         * @param event 事件
         */
        @Override
        public void onNext(AgentEvent event) {
            events.add(event);
            if (firstEvent.getCount() > 0) {
                firstEvent.countDown();
                awaitRelease();
            }
        }

        /**
         * 记下流以错误结束。
         *
         * @param throwable 错误
         */
        @Override
        public void onError(Throwable throwable) {
            terminal = true;
            terminated.countDown();
        }

        /**
         * 记下流正常结束。
         */
        @Override
        public void onComplete() {
            terminal = true;
            terminated.countDown();
        }

        /**
         * 等第一个事件到来。
         *
         * @param timeout 最长等待时间
         * @return 在时限内到达时为 true
         */
        boolean awaitFirstEvent(Duration timeout) {
            return await(firstEvent, timeout);
        }

        /**
         * 等事件流收尾。
         *
         * @param timeout 最长等待时间
         * @return 在时限内收尾时为 true
         */
        boolean awaitTerminated(Duration timeout) {
            return await(terminated, timeout);
        }

        /**
         * 放开第一个事件上的阻塞。
         */
        void release() {
            released.countDown();
        }

        /**
         * 收到的事件。
         *
         * @return 事件列表
         */
        List<AgentEvent> events() {
            return List.copyOf(events);
        }

        /**
         * 收到的事件类型名。
         *
         * @return 类型名列表
         */
        List<String> typeNames() {
            return events.stream().map(event -> event.getClass().getSimpleName()).collect(Collectors.toList());
        }

        /**
         * 是否已经收尾。
         *
         * @return 收到完成或错误时为 true
         */
        boolean finished() {
            return terminal;
        }

        private void awaitRelease() {
            try {
                released.await();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }

        private static boolean await(CountDownLatch latch, Duration timeout) {
            try {
                return latch.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }
}
