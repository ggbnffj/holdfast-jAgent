package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.Entry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * 两个内核实例争用同一会话的测试：无论谁先到，都只有一个写者。
 *
 * 测试接缝说明：
 * 两个内核共享同一个内存存储，各自用手动执行器把运行尝试攒起来，再用两个线程同时放开。
 * 断言只落在存储里的条目上：一次运行只出现一条开始条目与一条结束条目。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class ExecutionRightContentionTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "你好";
    private static final String ANSWER = "答";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final long JOIN_SECONDS = 10L;
    private static final long FROM_START = 0L;

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    @Test
    void shouldLetExactlyOneKernelWriteWhenBothClaimTheSameSession() throws Exception {
        ScriptedFakeModel firstModel = new ScriptedFakeModel().willReply(ANSWER);
        ScriptedFakeModel secondModel = new ScriptedFakeModel().willReply(ANSWER);
        ManualExecutor firstExecutor = new ManualExecutor();
        ManualExecutor secondExecutor = new ManualExecutor();
        Kernel first = kernel(firstExecutor, firstModel);
        Kernel second = kernel(secondExecutor, secondModel);
        AgentSession session = first.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.send(Message.of(QUESTION));

        second.sweepQueuedRuns();
        assertThat(firstExecutor.pendingCount()).as("两个实例都排上了一次尝试").isEqualTo(1);
        assertThat(secondExecutor.pendingCount()).isEqualTo(1);

        CountDownLatch gate = new CountDownLatch(1);
        Thread firstThread = new Thread(() -> {
            await(gate);
            firstExecutor.runAll();
        });
        Thread secondThread = new Thread(() -> {
            await(gate);
            secondExecutor.runAll();
        });
        firstThread.start();
        secondThread.start();
        gate.countDown();
        firstThread.join(TimeUnit.SECONDS.toMillis(JOIN_SECONDS));
        secondThread.join(TimeUnit.SECONDS.toMillis(JOIN_SECONDS));

        assertThat(firstThread.isAlive()).isFalse();
        assertThat(secondThread.isAlive()).isFalse();
        List<Entry> entries = session.entries(FROM_START);
        assertThat(entries).filteredOn(entry -> entry.type() == RUN_STARTED).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.type() == MESSAGE_ASSISTANT).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.type() == RUN_FINISHED).hasSize(1);

        first.shutdown();
        second.shutdown();
    }

    private Kernel kernel(ManualExecutor executor, ScriptedFakeModel model) {
        return Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO)
                .model(CHANNEL, model)
                .agent(definition())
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

    private static void await(CountDownLatch gate) {
        try {
            gate.await();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }
}
