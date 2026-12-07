package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.FaultyExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.CommitRecordingStore;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 随机交错测试的驱动器：随机受理、取消、时延与提交故障，最后按四条不变量核对存储。
 *
 * 测试接缝说明：
 * 两个内核共享同一个内存存储与虚拟时钟，各自用手动执行器；测试随机决定受理、取消、巡检、拨钟与执行任务，
 * 并随机在提交前或提交后注入断连。提交记录器夹在故障装饰器里面，所以提交后断连时已经落库的写入也会被记下。
 * 失败时抛出带种子的断言错误，用 -Dholdfast.random.seed 可以复现。
 *
 * @author liushuo
 * @date 2026/12/07
 */
final class RandomizedInterleavingHarness {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String CANCEL_REASON = "随机取消";
    private static final Duration LEASE = Duration.ofSeconds(2L);
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5L);
    private static final Duration STEP_DELAY = Duration.ofSeconds(1L);
    private static final int OPERATIONS = 30;
    private static final int DRAIN_ROUNDS = 40;
    private static final int FAULT_PERCENT = 8;
    private static final int SEND_PERCENT = 45;
    private static final int CANCEL_PERCENT = 65;
    private static final int SWEEP_PERCENT = 80;
    private static final int CLOCK_PERCENT = 90;

    private static final AgentDefinition DEFINITION = AgentDefinition.builder()
            .key(AGENT_KEY)
            .systemPrompt("你是助理。")
            .modelChannel(CHANNEL)
            .tools("echo")
            .budget(new Budget(12, 40, 40000L, WALL_CLOCK))
            .build();

    /**
     * 工具类，不允许实例化。
     */
    private RandomizedInterleavingHarness() {
    }

    /**
     * 跑若干轮随机交错；失败时把种子放进异常消息。
     *
     * @param iterations 迭代数
     */
    static void run(int iterations) {
        long baseSeed = Long.getLong("holdfast.random.seed", ThreadLocalRandom.current().nextLong());
        for (int iteration = 0; iteration < iterations; iteration++) {
            long seed = baseSeed + iteration;
            try {
                scenario(seed);
            } catch (AssertionError | RuntimeException exception) {
                throw new AssertionError("随机交错失败，seed=" + seed, exception);
            }
        }
    }

    /**
     * 跑一轮随机交错并断言四条不变量。
     *
     * @param seed 随机种子
     */
    private static void scenario(long seed) {
        Random random = new Random(seed);
        VirtualClock clock = new VirtualClock();
        InMemoryExecutionStore memory = new InMemoryExecutionStore(clock);
        CommitRecordingStore recording = new CommitRecordingStore(memory);
        FaultyExecutionStore faulty = new FaultyExecutionStore(recording);
        AlternatingModel model = new AlternatingModel();
        FakeTools tools = new FakeTools();
        ManualExecutor executorA = new ManualExecutor();
        ManualExecutor executorB = new ManualExecutor();
        Kernel kernelA = kernel(faulty, model, tools, executorA, clock);
        Kernel kernelB = kernel(faulty, model, tools, executorB, clock);
        try {
            List<SessionPair> sessions = new ArrayList<>();
            sessions.add(pair(kernelA, kernelB));
            sessions.add(pair(kernelA, kernelB));
            List<RunHandle> runs = new ArrayList<>();
            int request = 0;
            for (int operation = 0; operation < OPERATIONS; operation++) {
                int action = random.nextInt(100);
                if (action < SEND_PERCENT) {
                    SessionPair pair = sessions.get(random.nextInt(sessions.size()));
                    AgentSession session = pair.session(random.nextBoolean());
                    try {
                        request++;
                        runs.add(session.send(Message.of("问题" + request, "r" + request)));
                    } catch (AdmissionRejectedException ignored) {
                        // 队列满或权限拒绝都算随机操作没有受理。
                    }
                } else if (action < CANCEL_PERCENT && !runs.isEmpty()) {
                    runs.get(random.nextInt(runs.size())).cancel(CANCEL_REASON);
                } else if (action < SWEEP_PERCENT) {
                    (random.nextBoolean() ? kernelA : kernelB).sweepQueuedRuns();
                } else if (action < CLOCK_PERCENT) {
                    clock.advance(Duration.ofMillis(random.nextInt(2000)));
                    kernelA.sweepQueuedRuns();
                    kernelB.sweepQueuedRuns();
                } else {
                    int commit = faulty.commits() + 1 + random.nextInt(3);
                    faulty.failCommits(commit, 1, random.nextBoolean()
                            ? FaultyExecutionStore.CommitFault.BEFORE
                            : FaultyExecutionStore.CommitFault.AFTER);
                }
                if (random.nextBoolean()) {
                    (random.nextBoolean() ? executorA : executorB).runNext();
                }
            }
            drain(kernelA, kernelB, executorA, executorB, clock, memory, runs);
            assertInvariants(recording, memory, sessions, runs, seed);
        } finally {
            kernelA.shutdown();
            kernelB.shutdown();
        }
    }

    /**
     * 随机操作结束后取消所有未终态运行，反复巡检与执行直到全部进入终态。
     *
     * @param kernelA    第一个内核
     * @param kernelB    第二个内核
     * @param executorA  第一个执行器
     * @param executorB  第二个执行器
     * @param clock      虚拟时钟
     * @param memory     内存存储
     * @param runs       运行句柄
     */
    private static void drain(Kernel kernelA, Kernel kernelB, ManualExecutor executorA, ManualExecutor executorB,
            VirtualClock clock, InMemoryExecutionStore memory, List<RunHandle> runs) {
        for (RunHandle run : runs) {
            if (!memory.run(run.runId()).orElseThrow().status().terminal()) {
                run.cancel("随机交错收尾");
            }
        }
        for (int round = 0; round < DRAIN_ROUNDS; round++) {
            kernelA.sweepQueuedRuns();
            kernelB.sweepQueuedRuns();
            executorA.runAll();
            executorB.runAll();
            if (allTerminal(memory, runs)) {
                return;
            }
            clock.advance(STEP_DELAY);
        }
        assertThat(allTerminal(memory, runs)).as("收尾后所有运行进入终态").isTrue();
    }

    /**
     * 断言存储等于提交重放、序号连续、工具调用配对、持有者唯一。
     *
     * @param recording 提交记录器
     * @param memory    内存存储
     * @param sessions  会话对
     * @param runs      运行句柄
     * @param seed      随机种子
     */
    private static void assertInvariants(CommitRecordingStore recording, InMemoryExecutionStore memory,
            List<SessionPair> sessions, List<RunHandle> runs, long seed) {
        for (SessionPair pair : sessions) {
            List<Entry> stored = memory.entries(pair.id(), 0L);
            assertThat(stored).as("存储内容等于按序号重放的提交，seed=" + seed)
                    .isEqualTo(replayed(recording, pair.id()));
            for (int index = 0; index < stored.size(); index++) {
                assertThat(stored.get(index).seq()).as("序号连续没有空洞，seed=" + seed)
                        .isEqualTo(index + 1L);
            }
            assertToolPairs(stored, seed);
        }
        assertThat(runs).as("随机操作至少受理过一个运行，seed=" + seed).isNotEmpty();
        assertThat(recording.holderViolations()).as("同一会话同一时刻至多一个持有者，seed=" + seed).isEmpty();
    }

    /**
     * 把成功提交里的追加条目按提交顺序取出来。
     *
     * @param recording 提交记录器
     * @param sessionId 会话标识
     * @return 重放出的条目
     */
    private static List<Entry> replayed(CommitRecordingStore recording, SessionId sessionId) {
        List<Entry> entries = new ArrayList<>();
        for (List<ExecutionStore.Write> commit : recording.commits()) {
            for (ExecutionStore.Write write : commit) {
                if (write instanceof ExecutionStore.AppendEntry append
                        && append.entry().sessionId().equals(sessionId)) {
                    entries.add(append.entry());
                }
            }
        }
        return entries;
    }

    /**
     * 断言工具调用与结果一一配对。
     *
     * @param entries 条目
     * @param seed    随机种子
     */
    private static void assertToolPairs(List<Entry> entries, long seed) {
        Set<String> calls = new HashSet<>();
        Set<String> results = new HashSet<>();
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.ToolCallRequest call) {
                calls.add(call.callId());
            }
            if (entry.payload() instanceof EntryPayload.ToolResult result) {
                results.add(result.callId());
            }
        }
        assertThat(results).as("每个工具调用都有配对结果，seed=" + seed + "，条目=" + entries)
                .containsExactlyInAnyOrderElementsOf(calls);
    }

    /**
     * 判断全部运行是否进入终态。
     *
     * @param memory 内存存储
     * @param runs   运行句柄
     * @return 全部终态时为 true
     */
    private static boolean allTerminal(InMemoryExecutionStore memory, List<RunHandle> runs) {
        for (RunHandle run : runs) {
            Optional<RunRecord> record = memory.run(run.runId());
            if (record.isEmpty() || !record.get().status().terminal()) {
                return false;
            }
        }
        return true;
    }

    /**
     * 两个内核共享同一个会话。
     *
     * @param first  第一个内核
     * @param second 第二个内核
     * @return 会话对
     */
    private static SessionPair pair(Kernel first, Kernel second) {
        AgentSession created = first.open(SessionSpec.of(AGENT_KEY, CALLER));
        AgentSession resumed = second.open(SessionSpec.resume(created.sessionId(), CALLER));
        return new SessionPair(created, resumed);
    }

    /**
     * 构造一个关闭自动巡检与心跳、使用手动执行器的内核。
     *
     * @param store    执行存储
     * @param model    模型端口
     * @param tools    工具对象
     * @param executor 手动执行器
     * @param clock    虚拟时钟
     * @return 内核
     */
    private static Kernel kernel(ExecutionStore store, ModelPort model, FakeTools tools, ManualExecutor executor,
            VirtualClock clock) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .progressPersistInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, model)
                .agent(DEFINITION)
                .build();
    }

    /**
     * 一个会话在两个内核上的两个句柄。
     *
     * @param first  第一个内核的句柄
     * @param second 第二个内核的句柄
     */
    private record SessionPair(AgentSession first, AgentSession second) {

        /**
         * 会话标识。
         *
         * @return 会话标识
         */
        SessionId id() {
            return first.sessionId();
        }

        /**
         * 随机选一个句柄。
         *
         * @param pickFirst 是否选第一个
         * @return 会话句柄
         */
        AgentSession session(boolean pickFirst) {
            return pickFirst ? first : second;
        }
    }

    /**
     * 交替返回一次工具调用与一次文本回复的模型，保证随机运行里既有工具调用也能正常结束。
     */
    private static final class AlternatingModel implements ModelPort {

        /** 全局模型调用序号。 */
        private final AtomicInteger calls = new AtomicInteger();

        /**
         * 返回一次脚本化流。接口说明见模型端口。
         *
         * @param request 模型请求
         * @return 片段流
         */
        @Override
        public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
            int call = calls.incrementAndGet();
            List<ModelChunk> chunks = call % 2 == 1
                    ? List.of(new ModelChunk.ToolCallRequest(new ToolCall("c" + call, "echo",
                            "{\"text\":\"x\"}")),
                            new ModelChunk.Completed(new Usage(1, 1), FinishReason.TOOL_CALLS))
                    : List.of(new ModelChunk.TextDelta("答" + call),
                            new ModelChunk.Completed(new Usage(1, 1), FinishReason.STOP));
            return subscriber -> subscriber.onSubscribe(new Flow.Subscription() {

                /** 下一个片段下标。 */
                private int cursor;

                /** 是否已经结束。 */
                private boolean finished;

                /**
                 * 按申请数吐出片段，吐完正常结束。
                 *
                 * @param count 申请数
                 */
                @Override
                public void request(long count) {
                    if (finished) {
                        return;
                    }
                    long remaining = count;
                    while (remaining > 0 && cursor < chunks.size()) {
                        subscriber.onNext(chunks.get(cursor));
                        cursor++;
                        remaining--;
                    }
                    if (cursor >= chunks.size()) {
                        finished = true;
                        subscriber.onComplete();
                    }
                }

                /**
                 * 取消之后不再吐出片段。
                 */
                @Override
                public void cancel() {
                    finished = true;
                }
            });
        }
    }
}
