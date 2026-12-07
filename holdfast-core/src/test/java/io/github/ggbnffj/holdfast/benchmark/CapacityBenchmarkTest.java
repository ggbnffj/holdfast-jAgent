package io.github.ggbnffj.holdfast.benchmark;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 容量基准：单实例 500 个并发运行下的吞吐与排队时延。
 *
 * 测试接缝说明：假模型让每个运行的首次调用都停在同一个闩上，只有 500 个运行全部到达才一起放开，
 * 用这种方式确认并发上限确实允许 500 个运行同时在途。排队时延是受理时刻到模型收到请求的间隔；
 * 门禁只拦数量级退化，吞吐与 p95 时延的上限都留了很大余量。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@Timeout(120L)
class CapacityBenchmarkTest {

    private static final String AGENT = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String ANSWER = "回答";
    private static final int RUNS = 500;
    private static final long MODEL_LATENCY_MILLIS = 1L;
    private static final long ARRIVAL_TIMEOUT_SECONDS = 60L;
    private static final double MIN_THROUGHPUT_PER_SECOND = 10.0D;
    private static final long MAX_P95_QUEUE_MILLIS = 30_000L;
    private static final double P95 = 0.95D;
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5L);
    private static final Usage USAGE = new Usage(1, 1);

    @Test
    void shouldHandleFiveHundredConcurrentRuns() throws InterruptedException {
        InMemoryExecutionStore memory = new InMemoryExecutionStore(new SystemClock());
        LatencyFakeModel model = new LatencyFakeModel(RUNS, MODEL_LATENCY_MILLIS);
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(12, 40, 40000L, WALL_CLOCK))
                .build();
        Kernel kernel = Kernel.builder()
                .executionStore(memory)
                .maxConcurrentRuns(RUNS)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .progressPersistInterval(Duration.ZERO)
                .modelFirstTokenTimeout(Duration.ofMinutes(2L))
                .modelIdleTimeout(Duration.ofMinutes(2L))
                .model(CHANNEL, model)
                .agent(definition)
                .build();
        try {
            Map<SessionId, Long> submitted = new HashMap<>(RUNS);
            List<RunHandle> handles = new ArrayList<>(RUNS);
            long started = System.nanoTime();
            for (int index = 0; index < RUNS; index++) {
                long submittedNanos = System.nanoTime();
                RunHandle handle = kernel.start(RunSpec.builder()
                        .agent(AGENT)
                        .caller(CALLER)
                        .input("问题 " + index)
                        .build());
                submitted.put(memory.run(handle.runId()).orElseThrow().sessionId(), submittedNanos);
                handles.add(handle);
            }
            assertThat(model.awaitAllArrived(Duration.ofSeconds(ARRIVAL_TIMEOUT_SECONDS)))
                    .as("五百个运行必须同时到达模型").isTrue();
            List<RunOutcome> outcomes = new ArrayList<>(RUNS);
            for (RunHandle handle : handles) {
                outcomes.add(handle.outcome().toCompletableFuture().join());
            }
            long elapsedNanos = System.nanoTime() - started;
            List<Long> queueDelays = queueDelays(model.arrivals(), submitted);
            double throughputPerSecond = RUNS / (elapsedNanos / 1_000_000_000.0D);
            long p95QueueMillis = TimeUnit.NANOSECONDS.toMillis(percentile(queueDelays, P95));
            long maxQueueMillis = TimeUnit.NANOSECONDS.toMillis(percentile(queueDelays, 1.0D));

            BenchmarkResults.write("capacity", json(throughputPerSecond, p95QueueMillis, maxQueueMillis,
                    model.maxConcurrent()));
            assertThat(model.calls()).as("每个运行恰好调用一次模型").isEqualTo(RUNS);
            assertThat(model.maxConcurrent()).as("同时在途的运行数").isEqualTo(RUNS);
            assertThat(outcomes).allMatch(outcome -> outcome.status() == RunStatus.COMPLETED,
                    "全部正常完成");
            assertThat(throughputPerSecond).as("吞吐（运行/秒）")
                    .isGreaterThanOrEqualTo(MIN_THROUGHPUT_PER_SECOND);
            assertThat(p95QueueMillis).as("p95 排队时延（毫秒）").isLessThanOrEqualTo(MAX_P95_QUEUE_MILLIS);
        } finally {
            kernel.shutdown();
        }
    }

    /**
     * 按会话把受理时刻与模型到达时刻对上，算出每次运行的排队时延。
     *
     * @param arrivals  模型到达时刻，按会话
     * @param submitted 受理时刻，按会话
     * @return 每次运行的排队时延，单位纳秒
     */
    private static List<Long> queueDelays(Map<SessionId, Long> arrivals, Map<SessionId, Long> submitted) {
        List<Long> delays = new ArrayList<>(RUNS);
        for (Map.Entry<SessionId, Long> arrival : arrivals.entrySet()) {
            Long submittedNanos = submitted.get(arrival.getKey());
            if (submittedNanos != null) {
                delays.add(arrival.getValue() - submittedNanos);
            }
        }
        assertThat(delays).as("每次运行都能量出排队时延").hasSize(RUNS);
        return delays;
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
     * 把容量结果编成归档 JSON。
     *
     * @param throughputPerSecond 吞吐
     * @param p95QueueMillis      p95 排队时延
     * @param maxQueueMillis      最大排队时延
     * @param maxConcurrent       同时在途的运行数
     * @return JSON 文本
     */
    private static String json(double throughputPerSecond, long p95QueueMillis, long maxQueueMillis,
            int maxConcurrent) {
        return String.format(Locale.ROOT,
                "{\"benchmark\":\"capacity\",\"runs\":%d,\"modelLatencyMillis\":%d,"
                        + "\"throughputPerSecond\":%.2f,\"p95QueueMillis\":%d,\"maxQueueMillis\":%d,"
                        + "\"maxConcurrentRuns\":%d,\"minThroughputPerSecond\":%.2f,"
                        + "\"maxP95QueueMillis\":%d}",
                RUNS, MODEL_LATENCY_MILLIS, throughputPerSecond, p95QueueMillis, maxQueueMillis, maxConcurrent,
                MIN_THROUGHPUT_PER_SECOND, MAX_P95_QUEUE_MILLIS);
    }

    /**
     * 时延可控的假模型：首次调用停在闩上，等齐全部运行后统一回复；记录到达时刻与在途数。
     *
     * 约束说明：只用于并发基准，模型本身不建线程，等待发生在运行线程上。
     */
    private static final class LatencyFakeModel implements ModelPort {

        private final int expectedRuns;
        private final long latencyMillis;
        private final CountDownLatch arrived;
        private final Map<SessionId, Long> arrivals = new ConcurrentHashMap<>();
        private final AtomicInteger calls = new AtomicInteger();
        private final AtomicInteger inFlight = new AtomicInteger();
        private final AtomicInteger maxConcurrent = new AtomicInteger();

        LatencyFakeModel(int expectedRuns, long latencyMillis) {
            this.expectedRuns = expectedRuns;
            this.latencyMillis = latencyMillis;
            this.arrived = new CountDownLatch(expectedRuns);
        }

        /**
         * 发起一次流式对话，缺少会话标识时直接以错误结束。接口说明见模型端口。
         */
        @Override
        public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
            SessionId sessionId = request.sessionId();
            if (sessionId == null) {
                return subscriber -> subscriber.onError(new ModelException(
                        ModelErrorCategory.UNPARSEABLE_RESPONSE, "模型输入缺少会话标识"));
            }
            calls.incrementAndGet();
            return subscriber -> subscriber.onSubscribe(new Flow.Subscription() {

                private boolean finished;

                /**
                 * 记下到达模型的时刻，等齐全部运行后按固定时延回复。
                 */
                @Override
                public void request(long count) {
                    if (finished) {
                        return;
                    }
                    finished = true;
                    arrivals.put(sessionId, System.nanoTime());
                    maxConcurrent.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
                    try {
                        arrived.countDown();
                        if (!arrived.await(ARRIVAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                            subscriber.onError(new ModelException(ModelErrorCategory.TIMEOUT,
                                    "等待 " + expectedRuns + " 个运行同时到达模型超时"));
                            return;
                        }
                        Thread.sleep(latencyMillis);
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                        subscriber.onError(new ModelException(ModelErrorCategory.TIMEOUT, "并发基准被中断",
                                exception));
                        return;
                    } finally {
                        inFlight.decrementAndGet();
                    }
                    subscriber.onNext(new ModelChunk.TextDelta(ANSWER));
                    subscriber.onNext(new ModelChunk.Completed(USAGE));
                    subscriber.onComplete();
                }

                /**
                 * 取消之后不再回复。
                 */
                @Override
                public void cancel() {
                    finished = true;
                }
            });
        }

        /**
         * 等全部运行都到达模型。
         *
         * @param timeout 最长等待时间
         * @return 在时限内到齐时为 true
         * @throws InterruptedException 等待被中断
         */
        boolean awaitAllArrived(Duration timeout) throws InterruptedException {
            return arrived.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }

        /**
         * 模型收到的调用次数。
         *
         * @return 调用次数
         */
        int calls() {
            return calls.get();
        }

        /**
         * 同时在途的运行数峰值。
         *
         * @return 峰值
         */
        int maxConcurrent() {
            return maxConcurrent.get();
        }

        /**
         * 每个会话首次调用到达模型的时刻。
         *
         * @return 到达时刻，按会话
         */
        Map<SessionId, Long> arrivals() {
            return Map.copyOf(arrivals);
        }
    }
}
