package io.github.ggbnffj.holdfast.metrics;

import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.TelemetryListener;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Micrometer 遥测适配器：把元数据事件折算成低基数指标。
 *
 * 职责说明：
 * 运行数用计数器维护成三个瞬时值；排队等待、首字、完整响应、取消清理、模型尝试、工具调用、存储提交与渠道等待
 * 各自成直方图或计时器；待对账数、裁决结果与后继运行数成瞬时值或计数；续租失败、接管、重试超限、遗留调用、
 * 丢弃事件与流式宽容成计数。
 *
 * 约束说明：
 * 指标属性只用状态、结束原因、渠道、工具名、宽容种类等低基数维度；运行标识、调用标识、配置快照哈希、
 * 密钥指纹与取消原因一律不进指标。本类只做事件到指标的折算，不读存储、不发起调用。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class MicrometerTelemetry implements TelemetryListener {

    /** 空值占位，避免属性为 null。 */
    private static final String NONE = "none";

    /** 未知来源的占位。 */
    private static final String OTHER = "other";

    /** 遥测来源名。 */
    private static final String TELEMETRY_SOURCE = "telemetry";

    /** SSE 来源名。 */
    private static final String SSE_SOURCE = "sse";

    /** 指标注册表。 */
    private final MeterRegistry registry;

    /** 活动运行数。 */
    private final AtomicInteger activeRuns = new AtomicInteger();

    /** 排队运行数。 */
    private final AtomicInteger queuedRuns = new AtomicInteger();

    /** 收尾中运行数。 */
    private final AtomicInteger finishingRuns = new AtomicInteger();

    /** 本实例观察到的待对账运行数，处理裁决后回落。 */
    private final AtomicInteger pendingReconciliations = new AtomicInteger();

    /** 每个渠道的在途模型调用数。 */
    private final Map<String, AtomicInteger> activeCalls = new ConcurrentHashMap<>();

    /** 每个渠道排队中的模型调用数。 */
    private final Map<String, AtomicInteger> queuedCalls = new ConcurrentHashMap<>();

    /**
     * 用指标注册表构造，并注册三个运行数计量。
     *
     * @param registry 指标注册表
     */
    public MicrometerTelemetry(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "指标注册表不能为空");
        Gauge.builder("holdfast.runs.active", activeRuns, AtomicInteger::get).register(registry);
        Gauge.builder("holdfast.runs.queued", queuedRuns, AtomicInteger::get).register(registry);
        Gauge.builder("holdfast.runs.finishing", finishingRuns, AtomicInteger::get).register(registry);
        Gauge.builder("holdfast.reconciliations.pending", pendingReconciliations, AtomicInteger::get)
                .register(registry);
    }

    /**
     * 处理一个遥测事件。
     *
     * @param event 遥测事件
     */
    @Override
    public void onEvent(TelemetryEvent event) {
        Objects.requireNonNull(event, "遥测事件不能为空");
        if (event instanceof TelemetryEvent.RunQueued) {
            queuedRuns.incrementAndGet();
        } else if (event instanceof TelemetryEvent.RunSuspended suspended) {
            registry.counter("holdfast.runs.suspended", "reason", waitReason(suspended.reason())).increment();
        } else if (event instanceof TelemetryEvent.RunResumed resumed) {
            timer("holdfast.run.wait.duration", "cause", resumed.cause())
                    .record(Duration.ofMillis(resumed.waitMillis()));
        } else if (event instanceof TelemetryEvent.RunWaitTimedOut) {
            registry.counter("holdfast.runs.wait.timeouts").increment();
        } else if (event instanceof TelemetryEvent.RunStarted started) {
            decrement(queuedRuns);
            activeRuns.incrementAndGet();
            timer("holdfast.run.queue.wait").record(Duration.ofMillis(started.queueWaitMillis()));
        } else if (event instanceof TelemetryEvent.RunFinishing) {
            decrement(activeRuns);
            finishingRuns.incrementAndGet();
        } else if (event instanceof TelemetryEvent.RunFinished finished) {
            finishRun();
            if (finished.cause() == FinishCause.RECONCILIATION_REQUIRED) {
                pendingReconciliations.incrementAndGet();
                registry.counter("holdfast.reconciliations.required").increment();
            }
            registry.counter("holdfast.runs.finished", "status", finished.status().name(),
                    "cause", finished.cause().name()).increment();
            timer("holdfast.run.response", "status", finished.status().name(),
                    "cause", finished.cause().name()).record(Duration.ofMillis(finished.responseMillis()));
        } else if (event instanceof TelemetryEvent.ReconciliationDecided decided) {
            decrement(pendingReconciliations);
            registry.counter("holdfast.reconciliations.decided", "decision", decided.decision()).increment();
            registry.counter("holdfast.reconciliations.successors", "decision", decided.decision()).increment();
        } else if (event instanceof TelemetryEvent.CleanupCompleted completed) {
            timer("holdfast.run.cancel.cleanup").record(Duration.ofMillis(completed.cleanupMillis()));
        } else if (event instanceof TelemetryEvent.ModelAttempt attempt) {
            modelAttempt(attempt);
        } else if (event instanceof TelemetryEvent.RunAttemptTruncated) {
            registry.counter("holdfast.model.attempts.truncated").increment();
        } else if (event instanceof TelemetryEvent.ModelCallStarted started) {
            activeCalls(started.channel()).set(started.activeCalls());
        } else if (event instanceof TelemetryEvent.ModelCallFinished finished) {
            activeCalls(finished.channel()).set(finished.activeCalls());
        } else if (event instanceof TelemetryEvent.ModelCallLeftBehind leftBehind) {
            activeCalls(leftBehind.channel()).set(leftBehind.activeCalls());
            registry.counter("holdfast.model.calls.left.behind", "channel", leftBehind.channel()).increment();
        } else if (event instanceof TelemetryEvent.ToolCall call) {
            registry.counter("holdfast.tool.calls", "tool", call.toolName(), "status", call.status().name())
                    .increment();
            timer("holdfast.tool.call", "tool", call.toolName(), "status", call.status().name())
                    .record(Duration.ofMillis(call.durationMillis()));
        } else if (event instanceof TelemetryEvent.StoreCommit commit) {
            timer("holdfast.store.commit", "outcome", commit.committed() ? "committed" : "fenced")
                    .record(Duration.ofMillis(commit.durationMillis()));
        } else if (event instanceof TelemetryEvent.ChannelQueued queued) {
            queuedCalls(queued.channel()).set(queued.queuedCalls());
        } else if (event instanceof TelemetryEvent.ChannelWait wait) {
            String outcome = outcome(wait.outcome());
            timer("holdfast.channel.wait", "channel", wait.channel(), "outcome", outcome)
                    .record(Duration.ofMillis(wait.waitedMillis()));
            queuedCalls(wait.channel()).set(0);
            if ("timed_out".equals(outcome) || "queue_full".equals(outcome)) {
                registry.counter("holdfast.channel.wait.timeouts", "channel", wait.channel(), "outcome", outcome)
                        .increment();
            }
        } else if (event instanceof TelemetryEvent.LeaseRenewalFailed) {
            registry.counter("holdfast.lease.renewal.failures").increment();
        } else if (event instanceof TelemetryEvent.RunTakenOver) {
            registry.counter("holdfast.runs.taken.over").increment();
        } else if (event instanceof TelemetryEvent.RestartLimitReached) {
            registry.counter("holdfast.runs.restart.limit").increment();
        } else if (event instanceof TelemetryEvent.ToolLeftBehind) {
            registry.counter("holdfast.tools.left.behind").increment();
        } else if (event instanceof TelemetryEvent.EventsDropped dropped) {
            registry.counter("holdfast.events.dropped", "source", source(dropped.source()))
                    .increment(dropped.count());
        } else if (event instanceof TelemetryEvent.ModelLeniency leniency) {
            registry.counter("holdfast.model.leniency", "channel", leniency.channel(), "kind", leniency.kind())
                    .increment();
        } else if (event instanceof TelemetryEvent.BudgetExhausted exhausted) {
            registry.counter("holdfast.runs.budget.exhausted", "gate", exhausted.gate()).increment();
        } else if (event instanceof TelemetryEvent.NoProgress progress) {
            registry.counter("holdfast.runs.no.progress", "repeated", Boolean.toString(progress.repeatedCall()))
                    .increment();
        } else if (event instanceof TelemetryEvent.RetryScheduled retry) {
            registry.counter("holdfast.model.retries", "channel", retry.channel(), "category", retry.category())
                    .increment();
        } else if (event instanceof TelemetryEvent.CircuitOpened circuit) {
            registry.counter("holdfast.model.circuit.opened", "channel", circuit.channel()).increment();
        } else if (event instanceof TelemetryEvent.QuotaRejected rejected) {
            registry.counter("holdfast.quota.rejected", "reason", rejected.reason()).increment();
        }
    }

    /**
     * 记录一次模型尝试的计时、成本与计数。
     *
     * @param attempt 模型尝试事件
     */
    private void modelAttempt(TelemetryEvent.ModelAttempt attempt) {
        String status = attempt.status();
        String failure = attempt.failure() == null || attempt.failure().isBlank() ? NONE : attempt.failure();
        registry.counter("holdfast.model.attempts", "channel", attempt.channel(), "status", status,
                "failure", failure).increment();
        timer("holdfast.model.attempt", "channel", attempt.channel(), "status", status)
                .record(Duration.ofMillis(attempt.elapsedMillis()));
        timer("holdfast.model.first.token", "channel", attempt.channel())
                .record(Duration.ofMillis(attempt.firstTokenMillis()));
        DistributionSummary.builder("holdfast.model.cost").baseUnit("micros")
                .tag("channel", attempt.channel()).register(registry).record(attempt.costMicros());
    }

    /**
     * 终态把收尾中、活动或排队计数减一，按事件到达时最可能的状态选择。
     */
    private void finishRun() {
        int finishingBefore = decrement(finishingRuns);
        if (finishingBefore > 0) {
            return;
        }
        int activeBefore = decrement(activeRuns);
        if (activeBefore == 0) {
            decrement(queuedRuns);
        }
    }

    /**
     * 取或创建一个计时器。
     *
     * @param name 指标名
     * @param tags 键值对
     * @return 计时器
     */
    private Timer timer(String name, String... tags) {
        return registry.timer(name, tags);
    }

    /**
     * 取或创建某个渠道的在途调用数计量。
     *
     * @param channel 渠道名
     * @return 在途调用数
     */
    private AtomicInteger activeCalls(String channel) {
        return activeCalls.computeIfAbsent(channel, name -> {
            AtomicInteger value = new AtomicInteger();
            Gauge.builder("holdfast.model.calls.active", value, AtomicInteger::get)
                    .tags("channel", name).register(registry);
            return value;
        });
    }

    /**
     * 取或创建某个渠道的排队调用数计量。
     *
     * @param channel 渠道名
     * @return 排队调用数
     */
    private AtomicInteger queuedCalls(String channel) {
        return queuedCalls.computeIfAbsent(channel, name -> {
            AtomicInteger value = new AtomicInteger();
            Gauge.builder("holdfast.model.calls.queued", value, AtomicInteger::get)
                    .tags("channel", name).register(registry);
            return value;
        });
    }

    /**
     * 把一个非负计数减一，返回减之前的值。
     *
     * @param counter 计数
     * @return 减之前的值
     */
    private static int decrement(AtomicInteger counter) {
        return counter.getAndUpdate(current -> current > 0 ? current - 1 : 0);
    }

    /**
     * 把等待原因收敛成低基数取值。
     *
     * @param reason 原始等待原因
     * @return APPROVAL、USER_INPUT、EXTERNAL_EVENT 或 other
     */
    private static String waitReason(String reason) {
        if ("APPROVAL".equals(reason) || "USER_INPUT".equals(reason) || "EXTERNAL_EVENT".equals(reason)) {
            return reason;
        }
        return OTHER;
    }

    /**
     * 把渠道等待的结局收敛成低基数取值。
     *
     * @param outcome 原始结局
     * @return acquired、timed_out、queue_full 或 other
     */
    private static String outcome(String outcome) {
        if ("acquired".equals(outcome) || "timed_out".equals(outcome) || "queue_full".equals(outcome)) {
            return outcome;
        }
        return OTHER;
    }

    /**
     * 把丢弃来源收敛成低基数取值。
     *
     * @param source 原始来源
     * @return telemetry、sse 或 other
     */
    private static String source(String source) {
        if (TELEMETRY_SOURCE.equals(source) || SSE_SOURCE.equals(source)) {
            return source;
        }
        return OTHER;
    }
}
