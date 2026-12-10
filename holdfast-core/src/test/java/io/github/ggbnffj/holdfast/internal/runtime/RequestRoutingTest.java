package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.RoutedRunSpec;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.routing.ConfigVersion;
import io.github.ggbnffj.holdfast.routing.HashVariantAssigner;
import io.github.ggbnffj.holdfast.routing.RequestSignal;
import io.github.ggbnffj.holdfast.routing.RouteDecision;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 请求策略与 A/B 路由的端到端测试。
 *
 * 测试接缝说明：
 * 从门面驱动带场景信号的一次性运行，路由器用 lambda 替身；模型与存储沿用既有测试替身。
 * 断言最终条目、运行钉住的配置快照哈希与路由条目，不依赖真实时间。
 *
 * @author liushuo
 * @date 2026/12/09
 */
@Timeout(30)
class RequestRoutingTest {

    private static final String CALLER = "alice";
    private static final String INPUT = "帮我处理";
    private static final String CHANNEL_A = "channel-a";
    private static final String CHANNEL_B = "channel-b";
    private static final String VERSION = "v2";
    private static final Usage USAGE = new Usage(3, 2);
    private static final Duration WAIT = Duration.ofSeconds(5);

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    @Test
    void shouldSelectAgentByScenarioSignal() {
        ScriptedFakeModel modelA = new ScriptedFakeModel().willReply("来自 A", USAGE);
        ScriptedFakeModel modelB = new ScriptedFakeModel().willReply("来自 B", USAGE);
        Kernel kernel = kernel(modelA, modelB, (signal, callerRef, scopeRef) -> new RouteDecision(
                "code".equals(signal.name()) ? "coder" : "helper", null, "bucket-1", "场景规则"));

        try {
            RunOutcome outcome = await(kernel.start(new RoutedRunSpec(CALLER, INPUT, null, "tenant-a", null,
                    new RequestSignal("code"))));

            assertThat(outcome.status().name()).isEqualTo("COMPLETED");
            assertThat(outcome.text()).isEqualTo("来自 B");
            assertThat(kernel.session(outcome.sessionId()).agentKey()).isEqualTo("coder");
            Entry route = entriesOf(outcome).stream()
                    .filter(entry -> entry.payload() instanceof EntryPayload.RouteDecided)
                    .findFirst().orElseThrow();
            assertThat(route.payload()).isInstanceOf(EntryPayload.RouteDecided.class);
            EntryPayload.RouteDecided payload = (EntryPayload.RouteDecided) route.payload();
            assertThat(payload.agentKey()).isEqualTo("coder");
            assertThat(payload.variant()).isEqualTo("bucket-1");
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldUseExplicitAgentKeyWhenNoSignalIsGiven() {
        ScriptedFakeModel modelA = new ScriptedFakeModel().willReply("A", USAGE);
        ScriptedFakeModel modelB = new ScriptedFakeModel().willReply("B", USAGE);
        Kernel kernel = kernel(modelA, modelB, (signal, callerRef, scopeRef) -> RouteDecision.agent("coder"));

        try {
            RunOutcome outcome = await(kernel.start(RunSpec.builder().agent("helper").caller(CALLER)
                    .input(INPUT).build()));

            assertThat(outcome.text()).isEqualTo("A");
            assertThat(kernel.session(outcome.sessionId()).agentKey()).isEqualTo("helper");
            assertThat(entriesOf(outcome)).noneMatch(entry ->
                    entry.payload() instanceof EntryPayload.RouteDecided);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRefuseToGuessWhenNoRouterIsRegistered() {
        ScriptedFakeModel modelA = new ScriptedFakeModel().willReply("A", USAGE);
        Kernel kernel = Kernel.builder()
                .executionStore(store).clock(clock).scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL_A, modelA)
                .agent(definition("helper", CHANNEL_A))
                .build();
        try {
            assertThatThrownBy(() -> kernel.start(new RoutedRunSpec(CALLER, INPUT, null, null, null,
                    new RequestSignal("code"))))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("没有注册请求路由器");
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldPinTheSelectedConfigVersion() {
        ScriptedFakeModel baseModel = new ScriptedFakeModel().willReply("base", USAGE);
        ScriptedFakeModel versionModel = new ScriptedFakeModel().willReply("version", USAGE);
        AgentDefinition base = definition("assistant", CHANNEL_A);
        AgentDefinition versionDefinition = AgentDefinition.builder()
                .key("assistant")
                .systemPrompt("版本提示词")
                .modelChannel(CHANNEL_B)
                .mode(OrchestrationMode.REACT)
                .budget(new Budget(4, 8, 20_000L, Duration.ofMinutes(1)))
                .build();
        Kernel kernel = Kernel.builder()
                .executionStore(store).clock(clock).scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL_A, baseModel)
                .model(CHANNEL_B, versionModel)
                .agent(base)
                .configVersion(new ConfigVersion(VERSION, versionDefinition))
                .requestRouter((signal, callerRef, scopeRef) ->
                        new RouteDecision("assistant", VERSION, null, "版本实验"))
                .build();
        try {
            RunHandle handle = kernel.start(new RoutedRunSpec(CALLER, INPUT, null, null, null,
                    new RequestSignal("experiment")));
            RunOutcome outcome = await(handle);

            assertThat(outcome.text()).isEqualTo("version");
            RunRecord record = store.run(handle.runId()).orElseThrow();
            assertThat(record.configHash()).isEqualTo(ConfigSnapshots.hash(versionDefinition));
            ConfigSnapshot snapshot = store.configSnapshot(record.configHash()).orElseThrow();
            assertThat(snapshot.systemPrompt()).isEqualTo("版本提示词");
            assertThat(entriesOf(outcome)).anySatisfy(entry -> {
                assertThat(entry.payload()).isInstanceOf(EntryPayload.RouteDecided.class);
                assertThat(((EntryPayload.RouteDecided) entry.payload()).configVersion()).isEqualTo(VERSION);
            });
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldPinAHostProvidedRequestPlan() {
        ScriptedFakeModel model = new ScriptedFakeModel().willReply("一", USAGE).willReply("二", USAGE);
        AgentDefinition base = AgentDefinition.builder()
                .key("assistant")
                .systemPrompt("你是助手")
                .modelChannel(CHANNEL_A)
                .mode(OrchestrationMode.CHAINED)
                .budget(new Budget(6, 12, 20_000L, Duration.ofMinutes(1)))
                .chained(new ChainedDefinition(List.of(
                        new ChainedDefinition.Stage("base", CHANNEL_A, "基础阶段", java.util.Set.of(), null, false))))
                .build();
        ChainedDefinition plan = new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("one", CHANNEL_A, "第一步", java.util.Set.of(), null, false),
                new ChainedDefinition.Stage("two", CHANNEL_A, "第二步", java.util.Set.of(), null, false)));
        Kernel kernel = Kernel.builder()
                .executionStore(store).clock(clock).scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL_A, model)
                .agent(base)
                .requestRouter((signal, callerRef, scopeRef) -> RouteDecision.agent("assistant"))
                .build();
        try {
            RunHandle handle = kernel.start(new RoutedRunSpec(CALLER, INPUT, null, null, plan,
                    new RequestSignal("plan")));
            RunOutcome outcome = await(handle);

            assertThat(model.requests()).hasSize(2);
            assertThat(outcome.status().name()).isEqualTo("COMPLETED");
            RunRecord record = store.run(handle.runId()).orElseThrow();
            assertThat(record.configHash()).isNotEqualTo(ConfigSnapshots.hash(base));
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldAssignTheSameVariantToTheSameSubject() {
        HashVariantAssigner assigner = new HashVariantAssigner();
        List<String> variants = List.of("a", "b");

        assertThat(assigner.assign("exp", "tenant-1", variants))
                .isEqualTo(assigner.assign("exp", "tenant-1", variants));
        assertThat(assigner.assign("exp", "tenant-1", variants)).isIn(variants);
        assertThat(java.util.stream.IntStream.range(0, 50)
                .mapToObj(index -> assigner.assign("exp", "tenant-" + index, variants))
                .distinct().count()).isEqualTo(2);
    }

    @Test
    void shouldReplayTheRecordedRouteDecision() {
        ScriptedFakeModel modelA = new ScriptedFakeModel().willReply("A", USAGE);
        ScriptedFakeModel modelB = new ScriptedFakeModel().willReply("B", USAGE);
        Kernel kernel = kernel(modelA, modelB, (signal, callerRef, scopeRef) -> new RouteDecision(
                "coder", null, "bucket-1", "场景规则"));
        try {
            RunHandle handle = kernel.start(new RoutedRunSpec(CALLER, INPUT, null, "tenant-a", null,
                    new RequestSignal("code")));
            RunOutcome outcome = await(handle);

            ReplayReport report = kernel.replay(handle.runId(), ReplayMode.FULL);

            assertThat(report.completed()).isTrue();
            assertThat(report.entriesMatch()).isTrue();
            assertThat(store.entries(report.replaySessionId(), 0L)).anySatisfy(entry -> {
                assertThat(entry.payload()).isInstanceOf(EntryPayload.RouteDecided.class);
                assertThat(((EntryPayload.RouteDecided) entry.payload()).agentKey()).isEqualTo("coder");
                assertThat(((EntryPayload.RouteDecided) entry.payload()).variant()).isEqualTo("bucket-1");
            });
            assertThat(entriesOf(outcome)).anyMatch(entry ->
                    entry.payload() instanceof EntryPayload.RouteDecided);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldReplayRouteAndToolWithoutDuplicatingTheRouteDecision() {
        ScriptedFakeModel modelA = new ScriptedFakeModel().willReply("A", USAGE);
        ScriptedFakeModel modelB = new ScriptedFakeModel()
                .willCallTools(List.of(new ToolCall("c1", "echo", "{}")), USAGE)
                .willReply("B", USAGE);
        Kernel kernel = kernel(modelA, modelB, (signal, callerRef, scopeRef) -> new RouteDecision(
                "coder", null, "bucket-1", "场景规则"));
        try {
            RunHandle handle = kernel.start(new RoutedRunSpec(CALLER, INPUT, null, "tenant-a", null,
                    new RequestSignal("code")));
            await(handle);

            ReplayReport report = kernel.replay(handle.runId(), ReplayMode.FULL);

            assertThat(report.completed()).isTrue();
            assertThat(report.entriesMatch()).isTrue();
            assertThat(store.entries(report.replaySessionId(), 0L)).filteredOn(entry ->
                    entry.payload() instanceof EntryPayload.RouteDecided).hasSize(1);
        } finally {
            kernel.shutdown();
        }
    }

    private Kernel kernel(ScriptedFakeModel modelA, ScriptedFakeModel modelB,
            io.github.ggbnffj.holdfast.routing.RequestRouter router) {
        return Kernel.builder()
                .executionStore(store).clock(clock).scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL_A, modelA)
                .model(CHANNEL_B, modelB)
                .agent(definition("helper", CHANNEL_A))
                .agent(definition("coder", CHANNEL_B))
                .requestRouter(router)
                .build();
    }

    private static AgentDefinition definition(String key, String channel) {
        return AgentDefinition.builder()
                .key(key)
                .systemPrompt("你是 " + key)
                .modelChannel(channel)
                .mode(OrchestrationMode.REACT)
                .budget(new Budget(4, 8, 20_000L, Duration.ofMinutes(1)))
                .build();
    }

    private List<Entry> entriesOf(RunOutcome outcome) {
        return store.entries(outcome.sessionId(), 0L);
    }

    private static RunOutcome await(RunHandle handle) {
        try {
            return handle.outcome().toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("等待运行结束失败", exception);
        }
    }
}
