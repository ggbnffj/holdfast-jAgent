package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.CommitRecordingStore;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Flow;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 审批与写调用随机交错的驱动器：随机批准、拒绝、取消、拨钟与实例切换，最后按四条不变量核对存储与外部副作用。
 *
 * 测试接缝说明：
 * 两个内核共享同一个内存存储、提交记录器与虚拟时钟，各自用手动执行器。每个会话只有一个运行，模型先发起一次
 * 需要审批的写调用，拿到工具结果后再回复。测试随机裁决审批、取消运行、拨钟让审批超时、切换执行实例；
 * 其中一个实例可以中途停止执行，模拟崩溃后由另一个实例接管。写工具记录每次真正执行的幂等键，用来证明
 * 同一个调用没有被执行两次。失败时抛出带种子的断言错误，用 -Dholdfast.random.seed 可以复现。
 *
 * @author liushuo
 * @date 2026/12/08
 */
final class ApprovalInterleavingHarness {

    /** 智能体键。 */
    private static final String AGENT_KEY = "assistant";

    /** 调用者标识，也是默认策略允许的审批人。 */
    private static final String CALLER = "alice";

    /** 模型渠道。 */
    private static final String CHANNEL = "default";

    /** 取消理由。 */
    private static final String CANCEL_REASON = "随机取消";

    /** 裁决理由。 */
    private static final String DECISION_REASON = "随机裁决";

    /** 工具名。 */
    private static final String TOOL = "write";

    /** 工具参数。 */
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";

    /** 租约时长。 */
    private static final Duration LEASE = Duration.ofSeconds(2L);

    /** 审批超时。 */
    private static final Duration APPROVAL_TIMEOUT = Duration.ofSeconds(3L);

    /** 墙钟时限。 */
    private static final Duration WALL_CLOCK = Duration.ofMinutes(10L);

    /** 每次拨钟最多的毫秒数。 */
    private static final int MAX_CLOCK_STEP_MILLIS = 4000;

    /** 随机操作数。 */
    private static final int OPERATIONS = 26;

    /** 收尾轮数。 */
    private static final int DRAIN_ROUNDS = 60;

    /** 每次拨钟的收尾步长。 */
    private static final Duration DRAIN_STEP = Duration.ofSeconds(1L);

    /** 会话数。 */
    private static final int SESSIONS = 3;

    /** 随机动作的百分比边界。 */
    private static final int DECIDE_PERCENT = 30;
    private static final int CANCEL_PERCENT = 45;
    private static final int CRASH_PERCENT = 52;
    private static final int SWEEP_PERCENT = 72;
    private static final int CLOCK_PERCENT = 88;

    /** 智能体定义。 */
    private static final AgentDefinition DEFINITION = AgentDefinition.builder()
            .key(AGENT_KEY)
            .systemPrompt("你是助理。")
            .modelChannel(CHANNEL)
            .tools(TOOL)
            .budget(new Budget(12, 40, 40000L, WALL_CLOCK))
            .build();

    /**
     * 工具类，不允许实例化。
     */
    private ApprovalInterleavingHarness() {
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
                throw new AssertionError("审批随机交错失败，seed=" + seed, exception);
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
        WakeWriteModel model = new WakeWriteModel();
        CountingWriteTool tool = new CountingWriteTool();
        ManualExecutor executorA = new ManualExecutor();
        ManualExecutor executorB = new ManualExecutor();
        Kernel kernelA = kernel(recording, model, tool, executorA, clock);
        Kernel kernelB = kernel(recording, model, tool, executorB, clock);
        try {
            List<AgentSession> sessions = new ArrayList<>(SESSIONS);
            List<RunHandle> runs = new ArrayList<>(SESSIONS);
            for (int index = 0; index < SESSIONS; index++) {
                AgentSession session = (index % 2 == 0 ? kernelA : kernelB)
                        .open(SessionSpec.of(AGENT_KEY, CALLER));
                sessions.add(session);
                runs.add(session.send(Message.of("问题" + (index + 1), "r" + (index + 1))));
            }
            executorA.runNext();
            boolean crashedA = false;
            boolean crashedB = false;
            for (int operation = 0; operation < OPERATIONS; operation++) {
                int action = random.nextInt(100);
                if (action < DECIDE_PERCENT) {
                    decideRandom(random, memory, live(kernelA, kernelB, crashedA, crashedB), runs);
                } else if (action < CANCEL_PERCENT) {
                    cancelRandom(random, runs, memory);
                } else if (action < CRASH_PERCENT && !crashedA && !crashedB) {
                    if (random.nextBoolean()) {
                        crashedA = true;
                    } else {
                        crashedB = true;
                    }
                } else if (action < SWEEP_PERCENT) {
                    sweep(kernelA, kernelB, crashedA, crashedB);
                } else if (action < CLOCK_PERCENT) {
                    clock.advance(Duration.ofMillis(random.nextInt(MAX_CLOCK_STEP_MILLIS)));
                    sweep(kernelA, kernelB, crashedA, crashedB);
                } else {
                    runNext(random, executorA, executorB, crashedA, crashedB);
                }
                if (random.nextInt(100) < 45) {
                    runNext(random, executorA, executorB, crashedA, crashedB);
                }
            }
            drain(kernelA, kernelB, executorA, executorB, clock, memory, runs, crashedA, crashedB);
            assertInvariants(recording, memory, sessions, runs, tool, seed);
        } finally {
            kernelA.shutdown();
            kernelB.shutdown();
        }
    }

    /**
     * 随机裁决一个待确认审批；没有待确认审批时什么也不做。
     *
     * @param random 随机源
     * @param memory 内存存储
     * @param kernel 仍在使用的一个内核
     * @param runs   运行句柄
     */
    private static void decideRandom(Random random, InMemoryExecutionStore memory, Kernel kernel,
            List<RunHandle> runs) {
        List<Pending> pending = pendingApprovals(memory, runs);
        if (pending.isEmpty()) {
            return;
        }
        Pending candidate = pending.get(random.nextInt(pending.size()));
        ApprovalStatus decision = random.nextBoolean() ? ApprovalStatus.APPROVED : ApprovalStatus.REJECTED;
        kernel.approvals().decide(candidate.runId(), candidate.callId(), CALLER, decision, DECISION_REASON);
    }

    /**
     * 随机取消一个还没有进入终态的运行。
     *
     * @param random 随机源
     * @param runs   运行句柄
     * @param memory 内存存储
     */
    private static void cancelRandom(Random random, List<RunHandle> runs, InMemoryExecutionStore memory) {
        List<RunHandle> open = new ArrayList<>();
        for (RunHandle run : runs) {
            RunRecord record = memory.run(run.runId()).orElse(null);
            if (record != null && !record.status().terminal()) {
                open.add(run);
            }
        }
        if (!open.isEmpty()) {
            open.get(random.nextInt(open.size())).cancel(CANCEL_REASON);
        }
    }

    /**
     * 用仍然活着的实例巡检一次。
     *
     * @param kernelA  第一个内核
     * @param kernelB  第二个内核
     * @param crashedA 第一个内核是否已经停止
     * @param crashedB 第二个内核是否已经停止
     */
    private static void sweep(Kernel kernelA, Kernel kernelB, boolean crashedA, boolean crashedB) {
        if (!crashedA) {
            kernelA.sweepQueuedRuns();
        }
        if (!crashedB) {
            kernelB.sweepQueuedRuns();
        }
    }

    /**
     * 随机执行一个仍然活着的实例队列里的下一个任务。
     *
     * @param random   随机源
     * @param executorA 第一个执行器
     * @param executorB 第二个执行器
     * @param crashedA 第一个实例是否已经停止
     * @param crashedB 第二个实例是否已经停止
     */
    private static void runNext(Random random, ManualExecutor executorA, ManualExecutor executorB,
            boolean crashedA, boolean crashedB) {
        boolean pickA = !crashedA && (crashedB || random.nextBoolean());
        if (pickA) {
            executorA.runNext();
        } else if (!crashedB) {
            executorB.runNext();
        }
    }

    /**
     * 收尾：取消所有未终态运行，反复巡检与执行直到全部进入终态。
     *
     * @param kernelA   第一个内核
     * @param kernelB   第二个内核
     * @param executorA 第一个执行器
     * @param executorB 第二个执行器
     * @param clock     虚拟时钟
     * @param memory    内存存储
     * @param runs      运行句柄
     * @param crashedA  第一个实例是否已经停止
     * @param crashedB  第二个实例是否已经停止
     */
    private static void drain(Kernel kernelA, Kernel kernelB, ManualExecutor executorA, ManualExecutor executorB,
            VirtualClock clock, InMemoryExecutionStore memory, List<RunHandle> runs, boolean crashedA,
            boolean crashedB) {
        for (RunHandle run : runs) {
            RunRecord record = memory.run(run.runId()).orElseThrow();
            if (!record.status().terminal()) {
                run.cancel("随机交错收尾");
            }
        }
        for (int round = 0; round < DRAIN_ROUNDS; round++) {
            sweep(kernelA, kernelB, crashedA, crashedB);
            if (!crashedA) {
                executorA.runAll();
            }
            if (!crashedB) {
                executorB.runAll();
            }
            if (allTerminal(memory, runs)) {
                return;
            }
            clock.advance(DRAIN_STEP);
        }
        assertThat(allTerminal(memory, runs)).as("收尾后所有运行进入终态").isTrue();
    }

    /**
     * 断言存储等于提交重放、序号连续、调用成对、写调用不被执行两次。
     *
     * @param recording 提交记录器
     * @param memory    内存存储
     * @param sessions  会话
     * @param runs      运行句柄
     * @param tool      计数写工具
     * @param seed      随机种子
     */
    private static void assertInvariants(CommitRecordingStore recording, InMemoryExecutionStore memory,
            List<AgentSession> sessions, List<RunHandle> runs, CountingWriteTool tool, long seed) {
        boolean suspended = false;
        List<Entry> all = new ArrayList<>();
        for (AgentSession session : sessions) {
            List<Entry> stored = memory.entries(session.sessionId(), 0L);
            all.addAll(stored);
            assertThat(stored).as("存储内容等于按序号重放的提交，seed=" + seed)
                    .isEqualTo(replayed(recording, session.sessionId()));
            for (int index = 0; index < stored.size(); index++) {
                assertThat(stored.get(index).seq()).as("序号连续没有空洞，seed=" + seed)
                        .isEqualTo(index + 1L);
            }
            assertToolPairs(stored, seed);
            suspended |= stored.stream().anyMatch(entry -> entry.type() == EntryType.APPROVAL_REQUESTED);
        }
        assertThat(runs).as("随机场景至少受理过一个运行，seed=" + seed).isNotEmpty();
        assertThat(suspended).as("随机场景至少挂起过一次等待审批，seed=" + seed).isTrue();
        assertThat(recording.holderViolations()).as("同一会话同一时刻至多一个持有者，seed=" + seed).isEmpty();

        List<String> executed = tool.idempotencyKeys();
        assertThat(new HashSet<>(executed)).as("同一个写调用没有被执行两次，seed=" + seed + "，执行=" + executed)
                .hasSameSizeAs(executed);
        for (String key : executed) {
            String callId = key.substring(key.indexOf(':') + 1);
            assertThat(all).as("执行过的调用有调用条目，seed=" + seed + "，键=" + key)
                    .anyMatch(entry -> entry.payload() instanceof EntryPayload.ToolCallRequest call
                            && call.callId().equals(callId));
            assertThat(all).as("执行过的调用有成功结果，seed=" + seed + "，键=" + key)
                    .anyMatch(entry -> entry.payload() instanceof EntryPayload.ToolResult result
                            && result.callId().equals(callId) && result.status() == ToolStatus.SUCCEEDED);
        }
        for (Entry entry : all) {
            if (entry.payload() instanceof EntryPayload.ToolResult result
                    && result.status() != ToolStatus.SUCCEEDED
                    && result.status() != ToolStatus.FAILED) {
                assertThat(executed).as("被拒绝、超时或取消的调用没有执行，seed=" + seed)
                        .noneMatch(key -> key.endsWith(":" + result.callId()));
            }
        }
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
        Set<String> calls = new LinkedHashSet<>();
        Set<String> results = new LinkedHashSet<>();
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
     * 找所有待确认审批。
     *
     * @param memory 内存存储
     * @param runs   运行句柄
     * @return 待确认审批
     */
    private static List<Pending> pendingApprovals(InMemoryExecutionStore memory, List<RunHandle> runs) {
        List<Pending> pending = new ArrayList<>();
        for (RunHandle run : runs) {
            for (ApprovalRecord approval : memory.approvals(run.runId())) {
                if (ApprovalStatus.PENDING.code().equals(approval.status())) {
                    pending.add(new Pending(run.runId(), approval.callId()));
                }
            }
        }
        return pending;
    }

    /**
     * 挑一个仍然活着的实例用于管理类写入。
     *
     * @param kernelA  第一个内核
     * @param kernelB  第二个内核
     * @param crashedA 第一个实例是否已经停止
     * @param crashedB 第二个实例是否已经停止
     * @return 可用的内核
     */
    private static Kernel live(Kernel kernelA, Kernel kernelB, boolean crashedA, boolean crashedB) {
        return crashedA && !crashedB ? kernelB : kernelA;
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
            RunRecord record = memory.run(run.runId()).orElse(null);
            if (record == null || !record.status().terminal()) {
                return false;
            }
        }
        return true;
    }

    /**
     * 构造一个关闭自动巡检与心跳、使用手动执行器的内核。
     *
     * @param store    执行存储
     * @param model    模型端口
     * @param tool     计数写工具
     * @param executor 手动执行器
     * @param clock    虚拟时钟
     * @return 内核
     */
    private static Kernel kernel(ExecutionStore store, ModelPort model, CountingWriteTool tool,
            ManualExecutor executor, VirtualClock clock) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .progressPersistInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tool)
                .model(CHANNEL, model)
                .agent(DEFINITION)
                .approvalTimeout(APPROVAL_TIMEOUT)
                .build();
    }

    /**
     * 一个待确认审批。
     *
     * @param runId  运行标识
     * @param callId 调用标识
     */
    private record Pending(io.github.ggbnffj.holdfast.port.RunId runId, String callId) {
    }

    /**
     * 先发起一次写调用，拿到工具结果之后回复的模型。
     *
     * 每个会话只有一个运行，所以按请求里是否已经出现工具结果就能决定下一步。
     */
    private static final class WakeWriteModel implements ModelPort {

        /** 全局调用序号，用来生成唯一的调用标识。 */
        private final AtomicInteger calls = new AtomicInteger();

        /**
         * 返回一次脚本化流。接口说明见模型端口。
         *
         * @param request 模型请求
         * @return 片段流
         */
        @Override
        public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
            boolean hasToolResult = request.messages().stream()
                    .anyMatch(message -> message.role() == ModelMessage.Role.TOOL);
            List<ModelChunk> chunks;
            if (hasToolResult) {
                chunks = List.of(new ModelChunk.TextDelta("完成"),
                        new ModelChunk.Completed(new Usage(1, 1), FinishReason.STOP));
            } else {
                chunks = List.of(new ModelChunk.ToolCallRequest(new ToolCall("c" + calls.incrementAndGet(),
                        TOOL, ARGUMENTS)), new ModelChunk.Completed(new Usage(1, 1), FinishReason.TOOL_CALLS));
            }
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

    /**
     * 记录每次真正执行的写工具。
     */
    static final class CountingWriteTool {

        /** 每次执行拿到的调用上下文。 */
        private final List<ToolContext> contexts = new CopyOnWriteArrayList<>();

        /**
         * 写工具，记录幂等键后返回成功。
         *
         * @param text    文本
         * @param context 内核注入的调用上下文
         * @return 带前缀的文本
         */
        @AgentTool(name = TOOL, description = "写工具", riskLevel = RiskLevel.WRITE)
        public String write(@ToolParam(value = "文本", name = "text") String text, ToolContext context) {
            contexts.add(context);
            return "written:" + text;
        }

        /**
         * 真正执行的次数。
         *
         * @return 次数
         */
        int calls() {
            return contexts.size();
        }

        /**
         * 真正执行的调用幂等键。
         *
         * @return 幂等键列表
         */
        List<String> idempotencyKeys() {
            return contexts.stream().map(context -> context.idempotencyKey().value()).toList();
        }
    }
}
