package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.governance.Holder;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 生成中文本延迟落库的规则测试：至多每个间隔写一次，只写进度，关掉就只推不存。
 *
 * 测试接缝说明：
 * 用可控的单调时钟拨动间隔，用记录型写入通道观察每次写入的内容与次数，不依赖真实时延。
 * 另有一个用例走真实的持有者与内存存储，证明进度提交只碰运行行上的暂存列。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class ProgressPersistenceTest {

    private static final Duration INTERVAL = Duration.ofSeconds(1);
    private static final long ONE_SECOND_NANOS = INTERVAL.toNanos();
    private static final long JUST_UNDER_INTERVAL = ONE_SECOND_NANOS - 1L;
    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String INPUT = "你好";
    private static final ConfigSnapshotHash CONFIG = new ConfigSnapshotHash("abc123");
    private static final Duration LEASE = Duration.ofSeconds(30);

    private final AtomicLong now = new AtomicLong(1_000_000_000L);
    private final List<String> writes = new ArrayList<>();

    @Test
    void shouldWriteAtMostOncePerInterval() {
        ProgressPersistence progress = progress(INTERVAL, true);

        progress.append("第一段");
        progress.flushIfDue();
        assertThat(writes).as("构造后还没到一个间隔").isEmpty();

        now.addAndGet(JUST_UNDER_INTERVAL);
        progress.flushIfDue();
        assertThat(writes).as("还差一纳秒").isEmpty();

        now.addAndGet(1L);
        progress.flushIfDue();
        assertThat(writes).containsExactly("第一段");

        progress.append("第二段");
        progress.flushIfDue();
        assertThat(writes).as("同一个间隔内不写第二次").containsExactly("第一段");

        now.addAndGet(ONE_SECOND_NANOS);
        progress.flushIfDue();
        assertThat(writes).containsExactly("第一段", "第一段第二段");
    }

    @Test
    void shouldReportHowLongUntilTheNextWrite() {
        ProgressPersistence progress = progress(INTERVAL, true);

        assertThat(progress.millisUntilDue()).as("没有待写内容，不必定时醒来").isZero();

        progress.append("第一段");
        assertThat(progress.millisUntilDue()).isEqualTo(1000L);

        now.addAndGet(400_000_000L);
        assertThat(progress.millisUntilDue()).isEqualTo(600L);

        now.addAndGet(600_000_000L);
        assertThat(progress.millisUntilDue()).as("已经到点，马上醒来").isEqualTo(1L);
    }

    @Test
    void shouldNotWriteWhenThereIsNoNewText() {
        ProgressPersistence progress = progress(INTERVAL, true);

        now.addAndGet(ONE_SECOND_NANOS);
        progress.flushIfDue();

        assertThat(writes).isEmpty();
    }

    @Test
    void shouldOnlyPushWhenTheIntervalIsZero() {
        ProgressPersistence progress = progress(Duration.ZERO, true);

        progress.append("第一段");
        now.addAndGet(ONE_SECOND_NANOS);
        progress.flushIfDue();

        assertThat(writes).as("间隔为零等于只推不存").isEmpty();
    }

    @Test
    void shouldStopAfterARejectedWrite() {
        ProgressPersistence progress = progress(INTERVAL, false);

        progress.append("第一段");
        now.addAndGet(ONE_SECOND_NANOS);
        progress.flushIfDue();
        assertThat(writes).as("写入被拒之前试过一次").containsExactly("第一段");

        progress.append("第二段");
        now.addAndGet(ONE_SECOND_NANOS);
        progress.flushIfDue();
        assertThat(writes).as("失去执行权后不再尝试").containsExactly("第一段");
    }

    @Test
    void shouldStopWritingAfterTheModelStreamEnds() {
        ProgressPersistence progress = progress(INTERVAL, true);
        progress.append("第一段");
        progress.stop();

        now.addAndGet(ONE_SECOND_NANOS);
        progress.flushIfDue();

        assertThat(writes).isEmpty();
    }

    @Test
    void shouldWriteOnlyProgressThroughTheProductionSink() {
        VirtualClock clock = new VirtualClock();
        InMemoryExecutionStore store = new InMemoryExecutionStore(clock);
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, Instant.EPOCH);
        RunRecord run = store.admitRun(session.sessionId(),
                new ExecutionStore.RunDraft(CALLER, null, CONFIG, INPUT, Instant.EPOCH), 8).run();
        HolderToken token = HolderToken.issue();
        store.acquire(session.sessionId(), run.runId(), token, LEASE);
        Holder holder = new Holder(store, session.sessionId(), run.runId(), token, LEASE);
        ProgressPersistence.Sink sink = ProgressPersistence.progressOnly(holder);

        assertThat(sink.write("半截回答")).isTrue();

        assertThat(store.progress(run.runId())).contains("半截回答");
        assertThat(store.entries(session.sessionId(), 0L)).as("进度不是条目").isEmpty();
        assertThat(store.run(run.runId())).as("进度不改运行行").contains(run);

        assertThat(sink.write("")).isTrue();

        assertThat(store.progress(run.runId())).isEmpty();
    }

    private ProgressPersistence progress(Duration interval, boolean accepted) {
        return new ProgressPersistence(interval, text -> {
            writes.add(text);
            return accepted;
        }, now::get);
    }
}
