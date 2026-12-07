package io.github.ggbnffj.holdfast.benchmark;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.CommitRecordingStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 存储基准：不同会话长度下每次提交的耗时分布。
 *
 * 测试接缝说明：每个会话先把历史问答跑完，再测若干次问答里每次提交的耗时。会话越长，存储每提交一次
 * 要处理的条目与运行记录越多；门禁由两道组成，一是单次提交的 p95 绝对值上限，二是长会话的 p50 相对
 * 空会话的增幅上限，两者都只拦数量级退化。上下文窗口调得很大，避免历史问答触发压缩，让测量只反映提交路径。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@Timeout(120L)
class StoreCommitBenchmarkTest {

    private static final String AGENT = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String ANSWER = "回答";
    private static final int[] SESSION_LENGTHS = {0, 100, 500};
    private static final int MEASURED_RUNS = 7;
    private static final int COMMITS_PER_RUN = 3;
    private static final int MEASURED_COMMITS = MEASURED_RUNS * COMMITS_PER_RUN;
    private static final long MAX_P95_COMMIT_MILLIS = 1000L;
    private static final double MAX_GROWTH_RATIO = 10.0D;
    private static final long GROWTH_FLOOR_NANOS = 1_000_000L;
    private static final double P50 = 0.50D;
    private static final double P95 = 0.95D;
    private static final int CONTEXT_WINDOW_TOKENS = 1_000_000;
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5L);
    private static final Usage USAGE = new Usage(1, 1);

    @Test
    void shouldKeepCommitLatencyWithinTheCeilingAcrossSessionLengths() {
        List<Sample> samples = new ArrayList<>(SESSION_LENGTHS.length);
        for (int length : SESSION_LENGTHS) {
            samples.add(measure(length));
        }
        BenchmarkResults.write("store-commit", json(samples));
        for (Sample sample : samples) {
            assertThat(TimeUnit.NANOSECONDS.toMillis(sample.p95Nanos()))
                    .as(sample.sessionRuns() + " 轮历史下每次提交的 p95 耗时")
                    .isLessThan(MAX_P95_COMMIT_MILLIS);
        }
        long baseline = samples.get(0).p50Nanos();
        long allowed = Math.max((long) (baseline * MAX_GROWTH_RATIO), GROWTH_FLOOR_NANOS);
        for (Sample sample : samples) {
            assertThat(sample.p50Nanos())
                    .as(sample.sessionRuns() + " 轮历史下提交 p50 相对空会话的增长")
                    .isLessThanOrEqualTo(allowed);
        }
    }

    /**
     * 在指定会话长度下测量每次提交的耗时。
     *
     * @param sessionRuns 测量前已经存在的问答轮数
     * @return 这一长度的样本
     */
    private static Sample measure(int sessionRuns) {
        VirtualClock clock = new VirtualClock();
        InMemoryExecutionStore memory = new InMemoryExecutionStore(clock);
        CommitRecordingStore store = new CommitRecordingStore(memory);
        ScriptedFakeModel model = new ScriptedFakeModel();
        ManualExecutor executor = new ManualExecutor();
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(12, 40, 40000L, WALL_CLOCK))
                .build();
        Kernel kernel = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .maxConcurrentRuns(1)
                .scanInterval(Duration.ZERO)
                .leaseTtl(Duration.ofSeconds(30L))
                .leaseRenewInterval(Duration.ZERO)
                .progressPersistInterval(Duration.ZERO)
                .contextWindow(CHANNEL, CONTEXT_WINDOW_TOKENS)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
        try {
            AgentSession session = kernel.open(SessionSpec.of(AGENT, CALLER));
            for (int index = 0; index < sessionRuns; index++) {
                ask(session, model, executor, "历史 " + index);
            }
            int before = store.commits().size();
            for (int index = 0; index < MEASURED_RUNS; index++) {
                ask(session, model, executor, "测量 " + index);
            }
            List<Long> allDurations = store.commitDurationsNanos();
            List<Long> durations = allDurations.subList(before, allDurations.size());
            assertThat(durations).as("每次问答恰好三个提交").hasSize(MEASURED_COMMITS);
            return new Sample(sessionRuns, session.entries(0L).size(), durations,
                    percentile(durations, P50), percentile(durations, P95),
                    percentile(durations, 1.0D));
        } finally {
            kernel.shutdown();
        }
    }

    /**
     * 跑完一次问答，确认正常完成。
     *
     * @param session  会话
     * @param model    假模型
     * @param executor 手动执行器
     * @param question 用户输入
     */
    private static void ask(AgentSession session, ScriptedFakeModel model, ManualExecutor executor, String question) {
        model.willReply(ANSWER, USAGE);
        RunHandle handle = session.send(Message.of(question));
        executor.runAll();
        RunOutcome outcome = handle.outcome().toCompletableFuture().join();
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
    }

    /**
     * 取分位数，样本很少，用最近的排序位次即可。
     *
     * @param values 样本
     * @param ratio  分位比例，例如 0.95
     * @return 该分位的样本
     */
    private static long percentile(List<Long> values, double ratio) {
        List<Long> sorted = new ArrayList<>(values);
        sorted.sort(Comparator.naturalOrder());
        int index = (int) Math.ceil(ratio * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(index, sorted.size() - 1)));
    }

    /**
     * 把存储基准结果编成归档 JSON。
     *
     * @param samples 各会话长度的样本
     * @return JSON 文本
     */
    private static String json(List<Sample> samples) {
        List<String> items = new ArrayList<>(samples.size());
        for (Sample sample : samples) {
            items.add(String.format(Locale.ROOT,
                    "{\"sessionRuns\":%d,\"entries\":%d,\"samples\":%d,\"p50Micros\":%d,"
                            + "\"p95Micros\":%d,\"maxMicros\":%d}",
                    sample.sessionRuns(), sample.entries(), sample.samples(),
                    TimeUnit.NANOSECONDS.toMicros(sample.p50Nanos()),
                    TimeUnit.NANOSECONDS.toMicros(sample.p95Nanos()),
                    TimeUnit.NANOSECONDS.toMicros(sample.maxNanos())));
        }
        return String.format(Locale.ROOT,
                "{\"benchmark\":\"store-commit\",\"measuredCommitsPerLength\":%d,"
                        + "\"maxP95CommitMillis\":%d,\"maxGrowthRatio\":%.1f,\"growthFloorMicros\":%d,"
                        + "\"lengths\":[%s]}",
                MEASURED_COMMITS, MAX_P95_COMMIT_MILLIS, MAX_GROWTH_RATIO,
                TimeUnit.NANOSECONDS.toMicros(GROWTH_FLOOR_NANOS), String.join(",", items));
    }

    /**
     * 一个会话长度的提交耗时样本。
     *
     * @param sessionRuns 测量前的问答轮数
     * @param entries     测量结束时的条目数
     * @param samples     提交样本数
     * @param p50Nanos    p50 提交耗时，纳秒
     * @param p95Nanos    p95 提交耗时，纳秒
     * @param maxNanos    最大提交耗时，纳秒
     */
    private record Sample(int sessionRuns, int entries, int samples, long p50Nanos, long p95Nanos, long maxNanos) {

        Sample(int sessionRuns, int entries, List<Long> durations, long p50Nanos, long p95Nanos, long maxNanos) {
            this(sessionRuns, entries, durations.size(), p50Nanos, p95Nanos, maxNanos);
        }
    }
}
