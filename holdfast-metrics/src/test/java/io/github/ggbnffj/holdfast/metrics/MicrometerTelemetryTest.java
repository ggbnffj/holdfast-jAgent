package io.github.ggbnffj.holdfast.metrics;

import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Micrometer 适配器的契约：设计 14.2 的指标都有出口，且属性只用低基数维度。
 *
 * 测试接缝说明：用 SimpleMeterRegistry 接收指标，逐条喂事件后查计量值；不启动 Spring，也不连数据库。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class MicrometerTelemetryTest {

    private static final String CHANNEL = "default";
    private static final RunId RUN = new RunId("r1");
    private static final ConfigSnapshotHash HASH = new ConfigSnapshotHash("hash-sensitive");
    private static final Set<String> FORBIDDEN_TAGS = Set.of("runId", "callId", "configHash", "fingerprint",
            "reason");

    @Test
    void shouldExposeTheFullMetricList() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerTelemetry telemetry = new MicrometerTelemetry(registry);

        telemetry.onEvent(new TelemetryEvent.RunQueued(RUN, HASH));
        telemetry.onEvent(new TelemetryEvent.RunSuspended(RUN, "APPROVAL"));
        telemetry.onEvent(new TelemetryEvent.RunResumed(RUN, "SIGNAL", 90L));
        telemetry.onEvent(new TelemetryEvent.RunWaitTimedOut(RUN));
        telemetry.onEvent(new TelemetryEvent.RunStarted(RUN, 50L));
        telemetry.onEvent(new TelemetryEvent.RunFinishing(RUN));
        telemetry.onEvent(new TelemetryEvent.RunFinished(RUN, RunStatus.COMPLETED, FinishCause.GOAL_REACHED,
                new Usage(5, 8), 120L));
        telemetry.onEvent(new TelemetryEvent.CleanupCompleted(RUN, Instant.now(), 0, 20L));
        telemetry.onEvent(new TelemetryEvent.ModelAttempt(RUN, CHANNEL, new Usage(5, 8), 1200L, 300L, 80L,
                "COMPLETED", ""));
        telemetry.onEvent(new TelemetryEvent.RunAttemptTruncated(RUN, 2_000_000));
        telemetry.onEvent(new TelemetryEvent.ModelCallStarted(CHANNEL, 2));
        telemetry.onEvent(new TelemetryEvent.ModelCallFinished(CHANNEL, 1));
        telemetry.onEvent(new TelemetryEvent.ModelCallLeftBehind(CHANNEL, 30L, 2));
        telemetry.onEvent(new TelemetryEvent.ToolCall(RUN, "search", ToolStatus.SUCCEEDED, 40L));
        telemetry.onEvent(new TelemetryEvent.StoreCommit(12L, true));
        telemetry.onEvent(new TelemetryEvent.ChannelQueued(CHANNEL, 1, 2));
        telemetry.onEvent(new TelemetryEvent.ChannelWait(CHANNEL, 25L, "timed_out"));
        telemetry.onEvent(new TelemetryEvent.LeaseRenewalFailed(RUN));
        telemetry.onEvent(new TelemetryEvent.RunTakenOver(RUN, 1));
        telemetry.onEvent(new TelemetryEvent.RestartLimitReached(RUN, 5));
        telemetry.onEvent(new TelemetryEvent.ToolLeftBehind(RUN, "c1", 60L));
        telemetry.onEvent(new TelemetryEvent.EventsDropped("telemetry", 3L));
        telemetry.onEvent(new TelemetryEvent.ModelLeniency(CHANNEL, "MISSING_USAGE"));
        telemetry.onEvent(new TelemetryEvent.ReconciliationDecided(RUN, "SUCCEEDED", new RunId("r2")));

        assertThat(gauge(registry, "holdfast.runs.active")).isZero();
        assertThat(gauge(registry, "holdfast.runs.queued")).isZero();
        assertThat(gauge(registry, "holdfast.runs.finishing")).isZero();
        assertThat(registry.get("holdfast.runs.finished").tags("status", "COMPLETED", "cause", "GOAL_REACHED")
                .counter().count()).isEqualTo(1.0);
        assertThat(registry.get("holdfast.run.queue.wait").timer().count()).isEqualTo(1L);
        assertThat(registry.get("holdfast.runs.suspended").tags("reason", "APPROVAL").counter().count())
                .isEqualTo(1.0);
        assertThat(registry.get("holdfast.run.wait.duration").tags("cause", "SIGNAL").timer().count())
                .isEqualTo(1L);
        assertThat(registry.get("holdfast.runs.wait.timeouts").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("holdfast.run.response").timer().count()).isEqualTo(1L);
        assertThat(registry.get("holdfast.run.cancel.cleanup").timer().count()).isEqualTo(1L);
        assertThat(registry.get("holdfast.model.attempt").timer().count()).isEqualTo(1L);
        assertThat(registry.get("holdfast.model.first.token").timer().count()).isEqualTo(1L);
        assertThat(registry.get("holdfast.model.attempts").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("holdfast.model.cost").summary().totalAmount()).isEqualTo(1200.0);
        assertThat(registry.get("holdfast.model.attempts.truncated").counter().count()).isEqualTo(1.0);
        assertThat(gauge(registry, "holdfast.model.calls.active", "channel", CHANNEL)).isEqualTo(2.0);
        assertThat(gauge(registry, "holdfast.model.calls.queued", "channel", CHANNEL)).isZero();
        assertThat(registry.get("holdfast.model.calls.left.behind").tags("channel", CHANNEL).counter().count())
                .isEqualTo(1.0);
        assertThat(registry.get("holdfast.tool.call").tags("tool", "search", "status", "SUCCEEDED").timer().count())
                .isEqualTo(1L);
        assertThat(registry.get("holdfast.tool.calls").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("holdfast.store.commit").tags("outcome", "committed").timer().count()).isEqualTo(1L);
        assertThat(registry.get("holdfast.channel.wait").tags("channel", CHANNEL, "outcome", "timed_out")
                .timer().count()).isEqualTo(1L);
        assertThat(registry.get("holdfast.channel.wait.timeouts").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("holdfast.lease.renewal.failures").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("holdfast.runs.taken.over").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("holdfast.runs.restart.limit").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("holdfast.tools.left.behind").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("holdfast.events.dropped").tags("source", "telemetry").counter().count())
                .isEqualTo(3.0);
        assertThat(registry.get("holdfast.model.leniency").tags("channel", CHANNEL, "kind", "MISSING_USAGE")
                .counter().count()).isEqualTo(1.0);
        assertThat(gauge(registry, "holdfast.reconciliations.pending")).isZero();
        assertThat(registry.get("holdfast.reconciliations.decided").tags("decision", "SUCCEEDED").counter().count())
                .isEqualTo(1.0);
        assertThat(registry.get("holdfast.reconciliations.successors").tags("decision", "SUCCEEDED").counter().count())
                .isEqualTo(1.0);
    }

    @Test
    void shouldTrackThePendingReconciliationQueueAndSuccessorCount() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerTelemetry telemetry = new MicrometerTelemetry(registry);

        telemetry.onEvent(new TelemetryEvent.RunFinished(new RunId("r1"), RunStatus.FAILED,
                FinishCause.RECONCILIATION_REQUIRED, new Usage(1, 1), 10L));

        assertThat(gauge(registry, "holdfast.reconciliations.pending")).isEqualTo(1.0);
        assertThat(registry.get("holdfast.reconciliations.required").counter().count()).isEqualTo(1.0);

        telemetry.onEvent(new TelemetryEvent.ReconciliationDecided(new RunId("r1"), "RETRY", new RunId("r2")));

        assertThat(gauge(registry, "holdfast.reconciliations.pending")).isZero();
        assertThat(registry.get("holdfast.reconciliations.decided").tags("decision", "RETRY").counter().count())
                .isEqualTo(1.0);
        assertThat(registry.get("holdfast.reconciliations.successors").tags("decision", "RETRY").counter().count())
                .isEqualTo(1.0);
        Set<String> tagKeys = registry.getMeters().stream()
                .flatMap(meter -> meter.getId().getTags().stream())
                .map(tag -> tag.getKey())
                .collect(Collectors.toSet());
        assertThat(tagKeys).doesNotContainAnyElementsOf(FORBIDDEN_TAGS);
    }

    @Test
    void shouldCountQuotaRejectionsAndStoreFailuresByReason() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerTelemetry telemetry = new MicrometerTelemetry(registry);

        telemetry.onEvent(new TelemetryEvent.QuotaRejected("BUDGET_EXHAUSTED"));
        telemetry.onEvent(new TelemetryEvent.QuotaRejected("RATE_LIMITED"));
        telemetry.onEvent(new TelemetryEvent.QuotaRejected("QUOTA_UNAVAILABLE"));

        assertThat(registry.get("holdfast.quota.rejected").tags("reason", "BUDGET_EXHAUSTED").counter().count())
                .isEqualTo(1.0);
        assertThat(registry.get("holdfast.quota.rejected").tags("reason", "RATE_LIMITED").counter().count())
                .isEqualTo(1.0);
        assertThat(registry.get("holdfast.quota.rejected").tags("reason", "QUOTA_UNAVAILABLE").counter().count())
                .isEqualTo(1.0);
    }

    @Test
    void shouldCountNodeBudgetExhaustionsUnderTheNodeGatePrefix() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerTelemetry telemetry = new MicrometerTelemetry(registry);

        telemetry.onEvent(new TelemetryEvent.BudgetExhausted(RUN, "tokens", 10L, 5L));
        telemetry.onEvent(new TelemetryEvent.BudgetExhausted(RUN, "node.tokens", 10L, 5L));

        assertThat(registry.get("holdfast.runs.budget.exhausted").tags("gate", "tokens").counter().count())
                .isEqualTo(1.0);
        assertThat(registry.get("holdfast.runs.budget.exhausted").tags("gate", "node.tokens").counter().count())
                .isEqualTo(1.0);
        Set<String> tagKeys = registry.getMeters().stream()
                .flatMap(meter -> meter.getId().getTags().stream())
                .map(tag -> tag.getKey())
                .collect(Collectors.toSet());
        assertThat(tagKeys).doesNotContainAnyElementsOf(FORBIDDEN_TAGS);
        assertThat(registry.getMeters().toString()).doesNotContain(RUN.value());
    }

    @Test
    void metricsShouldNeverUseHighCardinalityTags() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerTelemetry telemetry = new MicrometerTelemetry(registry);
        telemetry.onEvent(new TelemetryEvent.RunQueued(RUN, HASH));
        telemetry.onEvent(new TelemetryEvent.ModelAttempt(RUN, CHANNEL, new Usage(1, 1), 1L, 2L, 1L,
                "COMPLETED", ""));
        telemetry.onEvent(new TelemetryEvent.EventsDropped("telemetry", 1L));

        Set<String> tagKeys = registry.getMeters().stream()
                .flatMap(meter -> meter.getId().getTags().stream())
                .map(tag -> tag.getKey())
                .collect(Collectors.toSet());
        assertThat(tagKeys).doesNotContainAnyElementsOf(FORBIDDEN_TAGS);
        assertThat(registry.getMeters().toString()).doesNotContain(RUN.value()).doesNotContain(HASH.value());
    }

    private static double gauge(SimpleMeterRegistry registry, String name, String... tags) {
        return registry.get(name).tags(tags).gauge().value();
    }
}
