package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.PlanSpec;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.RoutedRunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.internal.state.Run;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ModelChannelFactory;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.routing.ConfigVersion;
import io.github.ggbnffj.holdfast.routing.RequestRouter;
import io.github.ggbnffj.holdfast.routing.RequestSignal;
import io.github.ggbnffj.holdfast.routing.RouteDecision;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 钉住有效配置与跨实例接管：B 使用不同默认参数与投影预算接管时仍按 A 钉住的值发请求，无法还原则调用前失败。
 *
 * 测试接缝说明：
 * 只跑内存存储、虚拟时钟与脚本化假模型。A 用手动执行器只受理不执行，B 以巡检执行器接手排队运行；
 * 投影预算用崩溃现场里的超长工具结果验证。渠道工厂记录收到的钉住配置，当前默认端口不得收到任何请求。
 *
 * @author liushuo
 * @date 2026/12/26
 */
@Timeout(30)
class ModelConfigPinningTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "你好";
    private static final String PROMPT = "你是助理。";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration SCAN = Duration.ofMillis(20L);
    private static final Duration WAIT = Duration.ofSeconds(3);
    private static final long TOKEN_BUDGET = 40_000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final int QUEUE_LIMIT = 8;
    private static final int CONTEXT_WINDOW = 40_000;
    private static final int INPUT_BUDGET = 80_000;

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    @Test
    void shouldRunQueuedReActWithPinnedChannelConfigOnAnotherInstance() throws Exception {
        AgentDefinition agent = reactDefinition(CHANNEL);
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        Kernel first = manualKernel(agent, Map.of(CHANNEL, pinned), Map.of(CHANNEL, new ScriptedFakeModel()));
        RunHandle handle = first.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION));
        ConfigSnapshotHash hash = store.run(handle.runId()).orElseThrow().configHash();
        first.shutdown();

        ScriptedFakeModel pinnedPort = new ScriptedFakeModel().willReply("来自钉住配置", new Usage(1, 1));
        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        RecordingFactory factory = new RecordingFactory().with(CHANNEL, pinnedPort);
        Kernel second = scanningKernel(agent, Map.of(CHANNEL, drifted), Map.of(CHANNEL, currentPort), factory);
        try {
            awaitStatus(handle.runId(), RunStatus.COMPLETED);
            assertThat(pinnedPort.requests()).hasSize(1);
            assertThat(currentPort.requests()).isEmpty();
            assertThat(factory.configs()).containsExactly(pinned);
            assertModelSaw(pinnedPort.requests().get(0));
            ConfigSnapshot snapshot = store.configSnapshot(hash).orElseThrow();
            assertThat(snapshot.formatVersion()).isEqualTo(ConfigSnapshot.CURRENT_FORMAT_VERSION);
            assertThat(snapshot.channelConfigs().get(CHANNEL)).isEqualTo(pinned);
            RunRecord finished = store.run(handle.runId()).orElseThrow();
            assertThat(finished.finishCause()).isEqualTo(FinishCause.GOAL_REACHED);
            assertThat(lastAssistantText(handle.runId())).isEqualTo("来自钉住配置");
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldFailAQueuedRunBeforeAnyModelCallWhenThePinnedChannelCannotBeRestored() throws Exception {
        AgentDefinition agent = reactDefinition(CHANNEL);
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        Kernel first = manualKernel(agent, Map.of(CHANNEL, pinned), Map.of(CHANNEL, new ScriptedFakeModel()));
        RunHandle handle = first.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION));
        first.shutdown();

        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        RecordingFactory factory = new RecordingFactory().unavailable(CHANNEL);
        Kernel second = scanningKernel(agent, Map.of(CHANNEL, drifted), Map.of(CHANNEL, currentPort), factory);
        try {
            awaitStatus(handle.runId(), RunStatus.FAILED);

            RunRecord failed = store.run(handle.runId()).orElseThrow();
            assertThat(failed.finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
            assertThat(failed.turnCount()).isZero();
            assertThat(currentPort.requests()).isEmpty();
            assertThat(factory.asked()).as("按钉住的描述符去要端口，而不是按当前默认值").containsExactly(pinned);
            assertThat(factory.configs()).isEmpty();
            assertThat(types(handle.runId())).doesNotContain(EntryType.RUN_RESUMED).endsWith(EntryType.RUN_FINISHED);
            assertThat(store.activeRun(failed.sessionId())).isEmpty();
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldFailTakeoverBeforeAnyModelCallWhenConfigDriftedAndNoChannelFactoryIsRegistered() throws Exception {
        AgentDefinition agent = reactDefinition(CHANNEL);
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        Kernel first = manualKernel(agent, Map.of(CHANNEL, pinned), Map.of(CHANNEL, new ScriptedFakeModel()));
        first.shutdown();
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent, Map.of(), Map.of(CHANNEL, pinned));
        RunId runId = seedRunningReActRun(hash, "短结果");
        clock.advance(LEASE.plusSeconds(1L));

        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        Kernel second = Kernel.builder().executionStore(store).clock(clock).scanInterval(SCAN).leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO).recoveryEnabled(true).jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL, currentPort).channelConfig(drifted).agent(agent).build();
        try {
            awaitStatus(runId, RunStatus.FAILED);

            assertThat(store.run(runId).orElseThrow().finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
            assertThat(currentPort.requests()).isEmpty();
            assertThat(types(runId)).doesNotContain(EntryType.RUN_RESUMED).endsWith(EntryType.RUN_FINISHED);
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldTellRunsApartWhenOnlyTheChannelConfigChangesUnderTheSameConfigVersionName() throws Exception {
        AgentDefinition base = reactDefinition(CHANNEL);
        AgentDefinition version = AgentDefinition.builder().key(AGENT_KEY).systemPrompt("版本定义")
                .modelChannel("version-channel").budget(new Budget(4, 8, 20_000L, Duration.ofMinutes(1))).build();
        ModelChannelConfig pinnedDefault = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        ModelChannelConfig before = config("version-channel", "model-a", "high", 0.3, 1000, CONTEXT_WINDOW,
                INPUT_BUDGET);
        ModelChannelConfig after = config("version-channel", "model-a", "max", 0.3, 1000, 40_000, 70_000);
        RequestRouter router = (signal, callerRef, scopeRef) -> new RouteDecision(AGENT_KEY, "v2", null, "实验");
        Map<String, ModelPort> ports = Map.of(CHANNEL, new ScriptedFakeModel(), "version-channel",
                new ScriptedFakeModel());
        Kernel first = manualKernel(base, Map.of(CHANNEL, pinnedDefault, "version-channel", before), ports,
                List.of(new ConfigVersion("v2", version)), router);
        RunHandle firstRun = first.start(routedExperiment());
        ConfigSnapshotHash firstHash = store.run(firstRun.runId()).orElseThrow().configHash();
        first.shutdown();

        Kernel changed = manualKernel(base, Map.of(CHANNEL, pinnedDefault, "version-channel", after), ports,
                List.of(new ConfigVersion("v2", version)), router);
        try {
            RunHandle secondRun = changed.start(routedExperiment());
            ConfigSnapshotHash secondHash = store.run(secondRun.runId()).orElseThrow().configHash();

            assertThat(secondHash).isNotEqualTo(firstHash);
            assertThat(store.configSnapshot(firstHash).orElseThrow().channelConfigs().get("version-channel"))
                    .isEqualTo(before);
            assertThat(store.configSnapshot(secondHash).orElseThrow().channelConfigs().get("version-channel"))
                    .isEqualTo(after);
            assertThat(changed.definition(firstHash)).isEqualTo(version);
            assertThat(changed.definition(secondHash)).isEqualTo(version);
        } finally {
            changed.shutdown();
        }
    }

    @Test
    void shouldReplayLiveModesWithThePinnedChannelOnADriftedInstance() throws Exception {
        AgentDefinition agent = reactDefinition(CHANNEL);
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        RunId runId = completedRun(agent, pinned);
        RunRecord original = store.run(runId).orElseThrow();

        ScriptedFakeModel pinnedPort = new ScriptedFakeModel().willReply("回放回答", new Usage(1, 1))
                .willReply("回放回答", new Usage(1, 1));
        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        RecordingFactory factory = new RecordingFactory().with(CHANNEL, pinnedPort);
        Kernel second = scanningKernel(agent, Map.of(CHANNEL, drifted), Map.of(CHANNEL, currentPort), factory);
        try {
            for (ReplayMode mode : List.of(ReplayMode.HALF, ReplayMode.READ_ONLY_LIVE)) {
                ReplayReport report = second.replay(runId, mode);
                assertThat(report.completed()).as("%s 回放完成", mode).isTrue();
                assertThat(report.status()).as("%s 回放终态", mode).isEqualTo(RunStatus.COMPLETED);
                assertThat(report.mode()).isEqualTo(mode);
            }

            assertThat(pinnedPort.requests()).hasSize(2);
            assertModelSaw(pinnedPort.requests().get(0));
            assertModelSaw(pinnedPort.requests().get(1));
            assertThat(currentPort.requests()).isEmpty();
            assertThat(factory.asked()).containsOnly(pinned);
            assertThat(store.run(runId)).contains(original);
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldRefuseLiveReplayBeforeCreatingAReplayRunWhenThePinnedChannelCannotBeRestored() throws Exception {
        AgentDefinition agent = reactDefinition(CHANNEL);
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        RunId runId = completedRun(agent, pinned);

        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        RecordingFactory factory = new RecordingFactory().unavailable(CHANNEL);
        Kernel second = scanningKernel(agent, Map.of(CHANNEL, drifted), Map.of(CHANNEL, currentPort), factory);
        try {
            for (ReplayMode mode : List.of(ReplayMode.HALF, ReplayMode.READ_ONLY_LIVE)) {
                ReplayReport report = second.replay(runId, mode);
                assertThat(report.completed()).as("%s 回放被拒绝", mode).isFalse();
                assertThat(report.status()).isEqualTo(RunStatus.FAILED);
                assertThat(report.finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
                assertThat(report.replayRunId()).isNull();
                assertThat(report.failureReason()).contains("无法按钉住的配置还原模型渠道").contains(CHANNEL);
            }

            assertThat(factory.asked()).containsOnly(pinned);
            assertThat(factory.configs()).isEmpty();
            assertThat(currentPort.requests()).isEmpty();

            ReplayReport full = second.replay(runId, ReplayMode.FULL);
            assertThat(full.completed()).as("全量回放只用录制结果，不依赖渠道").isTrue();
            assertThat(currentPort.requests()).isEmpty();
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldCoverEveryChainedStageChannelOnTakeover() throws Exception {
        ChainedDefinition chained = new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("one", "stage-a", "第一步", Set.of(), null, false),
                new ChainedDefinition.Stage("two", "stage-b", "第二步", Set.of(), null, false)));
        AgentDefinition agent = AgentDefinition.builder().key(AGENT_KEY).systemPrompt(PROMPT)
                .modelChannel("stage-a").mode(OrchestrationMode.CHAINED)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK)).chained(chained).build();
        ModelChannelConfig pinnedA = config("stage-a", "model-a", "max", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        ModelChannelConfig pinnedB = config("stage-b", "model-a", null, null, null, CONTEXT_WINDOW, INPUT_BUDGET);
        ModelChannelConfig driftedA = config("stage-a", "model-b", null, 0.0, 500, 8_000, 16_000);
        ModelChannelConfig driftedB = config("stage-b", "model-b", null, 0.0, 500, 8_000, 16_000);
        Map<String, ModelChannelConfig> pinnedConfigs = Map.of("stage-a", pinnedA, "stage-b", pinnedB);
        Kernel first = manualKernel(agent, pinnedConfigs, Map.of("stage-a", new ScriptedFakeModel(),
                "stage-b", new ScriptedFakeModel()));
        RunHandle handle = first.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION));
        ConfigSnapshotHash hash = store.run(handle.runId()).orElseThrow().configHash();
        first.shutdown();

        ScriptedFakeModel stageA = new ScriptedFakeModel().willReply("一", new Usage(1, 1));
        ScriptedFakeModel stageB = new ScriptedFakeModel().willReply("二", new Usage(1, 1));
        ScriptedFakeModel currentA = new ScriptedFakeModel();
        ScriptedFakeModel currentB = new ScriptedFakeModel();
        RecordingFactory factory = new RecordingFactory().with("stage-a", stageA).with("stage-b", stageB);
        Kernel second = scanningKernel(agent, Map.of("stage-a", driftedA, "stage-b", driftedB),
                Map.of("stage-a", currentA, "stage-b", currentB), factory);
        try {
            awaitStatus(handle.runId(), RunStatus.COMPLETED);
            assertThat(stageA.requests()).hasSize(1);
            assertThat(stageB.requests()).hasSize(1);
            assertThat(currentA.requests()).isEmpty();
            assertThat(currentB.requests()).isEmpty();
            assertThat(factory.asked()).containsExactlyInAnyOrder(pinnedA, pinnedB);
            assertThat(stageA.requests().get(0).systemPrompt()).contains("第一步");
            assertThat(stageB.requests().get(0).systemPrompt()).contains("第二步");
            assertThat(stageB.requests().get(0).messages()).extracting(ModelMessage::content)
                    .anyMatch(content -> content.contains("一"));
            assertThat(lastAssistantText(handle.runId())).isEqualTo("二");
            ConfigSnapshot snapshot = store.configSnapshot(hash).orElseThrow();
            assertThat(snapshot.channelConfigs()).containsOnlyKeys("stage-a", "stage-b");
            assertThat(snapshot.channelConfigs().get("stage-b")).isEqualTo(pinnedB);
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldCoverDagModelNodeChannelsOnTakeover() throws Exception {
        DagDefinition dag = new DagDefinition(List.of(new DagDefinition.Node("draft", DagDefinition.NodeType.MODEL,
                "draft-channel", Map.of("$goal", "goal"), "out", false, null, 0, null)), List.of());
        AgentDefinition agent = AgentDefinition.builder().key(AGENT_KEY).systemPrompt(PROMPT)
                .modelChannel(CHANNEL).mode(OrchestrationMode.DAG)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK)).dag(dag).build();
        ModelChannelConfig pinnedDefault = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW,
                INPUT_BUDGET);
        ModelChannelConfig pinnedDraft = config("draft-channel", "model-a", "high", 0.3, 1000, CONTEXT_WINDOW,
                INPUT_BUDGET);
        ModelChannelConfig driftedDefault = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ModelChannelConfig driftedDraft = config("draft-channel", "model-b", null, 0.0, 500, 8_000, 16_000);
        Kernel first = manualKernel(agent, Map.of(CHANNEL, pinnedDefault, "draft-channel", pinnedDraft),
                Map.of(CHANNEL, new ScriptedFakeModel(), "draft-channel", new ScriptedFakeModel()));
        RunHandle handle = first.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION));
        ConfigSnapshotHash hash = store.run(handle.runId()).orElseThrow().configHash();
        first.shutdown();

        ScriptedFakeModel draftPort = new ScriptedFakeModel().willReply("草稿", new Usage(1, 1));
        ScriptedFakeModel currentDefault = new ScriptedFakeModel();
        ScriptedFakeModel currentDraft = new ScriptedFakeModel();
        RecordingFactory factory = new RecordingFactory().with("draft-channel", draftPort)
                .with(CHANNEL, new ScriptedFakeModel());
        Kernel second = scanningKernel(agent, Map.of(CHANNEL, driftedDefault, "draft-channel", driftedDraft),
                Map.of(CHANNEL, currentDefault, "draft-channel", currentDraft), factory);
        try {
            awaitStatus(handle.runId(), RunStatus.COMPLETED);
            assertThat(draftPort.requests()).hasSize(1);
            assertThat(currentDefault.requests()).isEmpty();
            assertThat(currentDraft.requests()).isEmpty();
            assertThat(factory.asked()).contains(pinnedDraft);
            assertThat(draftPort.requests().get(0).messages()).extracting(ModelMessage::content)
                    .anyMatch(content -> content.contains(QUESTION));
            ConfigSnapshot snapshot = store.configSnapshot(hash).orElseThrow();
            assertThat(snapshot.channelConfigs()).containsOnlyKeys(CHANNEL, "draft-channel");
            assertThat(snapshot.channelConfigs().get("draft-channel")).isEqualTo(pinnedDraft);
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldCoverRoutedConfigVersionChannelAndTellChangedVersionContentApart() throws Exception {
        AgentDefinition base = reactDefinition(CHANNEL);
        AgentDefinition versionOne = AgentDefinition.builder().key(AGENT_KEY).systemPrompt("版本一")
                .modelChannel("version-channel").budget(new Budget(4, 8, 20_000L, Duration.ofMinutes(1))).build();
        ModelChannelConfig pinnedDefault = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        ModelChannelConfig pinnedVersion = config("version-channel", "model-a", "high", 0.3, 1000, CONTEXT_WINDOW,
                INPUT_BUDGET);
        ModelChannelConfig driftedDefault = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ModelChannelConfig driftedVersion = config("version-channel", "model-b", null, 0.0, 500, 8_000, 16_000);
        RequestRouter router = (signal, callerRef, scopeRef) -> new RouteDecision(AGENT_KEY, "v2", null, "实验");
        Kernel first = manualKernel(base, Map.of(CHANNEL, pinnedDefault, "version-channel", pinnedVersion),
                Map.of(CHANNEL, new ScriptedFakeModel(), "version-channel", new ScriptedFakeModel()),
                List.of(new ConfigVersion("v2", versionOne)), router);
        RunHandle handle = first.start(new RoutedRunSpec(CALLER, QUESTION, null, null, null,
                new RequestSignal("experiment")));
        ConfigSnapshotHash firstHash = store.run(handle.runId()).orElseThrow().configHash();
        first.shutdown();

        ScriptedFakeModel versionPort = new ScriptedFakeModel().willReply("版本回答", new Usage(1, 1));
        ScriptedFakeModel currentDefault = new ScriptedFakeModel();
        RecordingFactory factory = new RecordingFactory().with("version-channel", versionPort);
        Kernel second = scanningKernel(base, Map.of(CHANNEL, driftedDefault), Map.of(CHANNEL, currentDefault),
                factory);
        try {
            awaitStatus(handle.runId(), RunStatus.COMPLETED);
            assertThat(versionPort.requests()).hasSize(1);
            assertThat(versionPort.requests().get(0).systemPrompt()).contains("版本一");
            assertThat(currentDefault.requests()).isEmpty();
            assertThat(factory.asked()).containsExactly(pinnedVersion);
            assertThat(store.configSnapshot(firstHash).orElseThrow().channelConfigs().get("version-channel"))
                    .isEqualTo(pinnedVersion);
        } finally {
            second.shutdown();
        }

        AgentDefinition versionTwo = AgentDefinition.builder().key(AGENT_KEY).systemPrompt("版本二")
                .modelChannel("version-channel").budget(new Budget(4, 8, 20_000L, Duration.ofMinutes(1))).build();
        Kernel changed = manualKernel(base, Map.of(CHANNEL, pinnedDefault, "version-channel", driftedVersion),
                Map.of(CHANNEL, new ScriptedFakeModel(), "version-channel", new ScriptedFakeModel()),
                List.of(new ConfigVersion("v2", versionTwo)), router);
        try {
            RunHandle secondRun = changed.start(new RoutedRunSpec(CALLER, QUESTION, null, null, null,
                    new RequestSignal("experiment")));
            ConfigSnapshotHash secondHash = store.run(secondRun.runId()).orElseThrow().configHash();
            assertThat(secondHash).isNotEqualTo(firstHash);
            assertThat(store.configSnapshot(firstHash).orElseThrow().systemPrompt()).isEqualTo("版本一");
            assertThat(store.configSnapshot(secondHash).orElseThrow().systemPrompt()).isEqualTo("版本二");
            assertThat(changed.definition(firstHash)).isEqualTo(versionOne);
            assertThat(changed.definition(secondHash)).isEqualTo(versionTwo);
        } finally {
            changed.shutdown();
        }
    }

    @Test
    void shouldCoverRequestPlanChannelsOnTakeover() throws Exception {
        ChainedDefinition baseChained = new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("base", CHANNEL, "基础", Set.of(), null, false)));
        AgentDefinition base = AgentDefinition.builder().key(AGENT_KEY).systemPrompt(PROMPT)
                .modelChannel(CHANNEL).mode(OrchestrationMode.CHAINED)
                .budget(new Budget(6, 12, 20_000L, Duration.ofMinutes(1))).chained(baseChained).build();
        ChainedDefinition plan = new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("one", "plan-channel", "第一步", Set.of(), null, false),
                new ChainedDefinition.Stage("two", "plan-channel", "第二步", Set.of(), null, false)));
        ModelChannelConfig pinnedDefault = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        ModelChannelConfig pinnedPlan = config("plan-channel", "model-a", "high", 0.3, 1000, CONTEXT_WINDOW,
                INPUT_BUDGET);
        ModelChannelConfig driftedDefault = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ModelChannelConfig driftedPlan = config("plan-channel", "model-b", null, 0.0, 500, 8_000, 16_000);
        Kernel first = manualKernel(base, Map.of(CHANNEL, pinnedDefault, "plan-channel", pinnedPlan),
                Map.of(CHANNEL, new ScriptedFakeModel(), "plan-channel", new ScriptedFakeModel()));
        RunHandle handle = first.start(new RunSpec(AGENT_KEY, CALLER, QUESTION, null, null, plan));
        ConfigSnapshotHash hash = store.run(handle.runId()).orElseThrow().configHash();
        first.shutdown();

        ScriptedFakeModel planPort = new ScriptedFakeModel().willReply("一", new Usage(1, 1))
                .willReply("二", new Usage(1, 1));
        ScriptedFakeModel pinnedDefaultPort = new ScriptedFakeModel();
        ScriptedFakeModel currentDefault = new ScriptedFakeModel();
        RecordingFactory factory = new RecordingFactory().with(CHANNEL, pinnedDefaultPort)
                .with("plan-channel", planPort);
        Kernel second = scanningKernel(base, Map.of(CHANNEL, driftedDefault, "plan-channel", driftedPlan),
                Map.of(CHANNEL, currentDefault, "plan-channel", new ScriptedFakeModel()), factory);
        try {
            awaitStatus(handle.runId(), RunStatus.COMPLETED);
            assertThat(planPort.requests()).hasSize(2);
            assertThat(planPort.requests()).extracting(ModelRequest::systemPrompt).satisfiesExactly(
                    prompt -> assertThat(prompt).contains("第一步"),
                    prompt -> assertThat(prompt).contains("第二步"));
            assertThat(pinnedDefaultPort.requests()).isEmpty();
            assertThat(currentDefault.requests()).isEmpty();
            assertThat(factory.asked()).contains(pinnedPlan, pinnedDefault);
            assertThat(lastAssistantText(handle.runId())).isEqualTo("二");
            assertThat(store.configSnapshot(hash).orElseThrow().channelConfigs().get("plan-channel"))
                    .isEqualTo(pinnedPlan);
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldUsePinnedProjectionBudgetWhenTakingOverACrashedRun() throws Exception {
        AgentDefinition agent = reactDefinition(CHANNEL);
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        Kernel first = manualKernel(agent, Map.of(CHANNEL, pinned), Map.of(CHANNEL, new ScriptedFakeModel()));
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent, Map.of(), Map.of(CHANNEL, pinned));
        first.shutdown();
        String longText = "长结果".repeat(6_667);
        RunId runId = seedRunningReActRun(hash, longText);
        clock.advance(LEASE.plusSeconds(1L));

        ScriptedFakeModel pinnedPort = new ScriptedFakeModel().willReply("恢复完成", new Usage(1, 1));
        ScriptedFakeModel currentPort = new ScriptedFakeModel();
        RecordingFactory factory = new RecordingFactory().with(CHANNEL, pinnedPort);
        Kernel second = scanningKernel(agent, Map.of(CHANNEL, drifted), Map.of(CHANNEL, currentPort), factory);
        try {
            awaitStatus(runId, RunStatus.COMPLETED);
            assertThat(pinnedPort.requests()).hasSize(1);
            assertThat(currentPort.requests()).isEmpty();
            assertThat(factory.configs()).containsExactly(pinned);
            ModelRequest request = pinnedPort.requests().get(0);
            String toolContent = request.messages().stream().filter(message -> message.content().contains("长结果"))
                    .findFirst().orElseThrow().content();
            assertThat(toolContent).contains("已截断：原文 " + longText.length() + " 字符");
            assertThat(toolContent.length()).as("使用 A 的 10000 字符工具结果预算而不是 B 的 4000")
                    .isGreaterThan(5_000);
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldFailBeforeAnyModelCallWhenChannelCannotBeRestored() throws Exception {
        AgentDefinition agent = reactDefinition(CHANNEL);
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        Kernel first = manualKernel(agent, Map.of(CHANNEL, pinned), Map.of(CHANNEL, new ScriptedFakeModel()));
        first.shutdown();
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent, Map.of(), Map.of(CHANNEL, pinned));
        RunId runId = seedRunningReActRun(hash, "短结果");
        clock.advance(LEASE.plusSeconds(1L));

        ScriptedFakeModel currentPort = new ScriptedFakeModel();
        RecordingFactory factory = new RecordingFactory().unavailable(CHANNEL);
        Kernel second = scanningKernel(agent, Map.of(CHANNEL, drifted), Map.of(CHANNEL, currentPort), factory);
        try {
            awaitStatus(runId, RunStatus.FAILED);
            RunRecord failed = store.run(runId).orElseThrow();
            assertThat(failed.finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
            assertThat(currentPort.requests()).isEmpty();
            assertThat(factory.configs()).isEmpty();
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldFailBeforeAnyModelCallWhenPinnedProjectionVersionIsUnsupported() throws Exception {
        AgentDefinition agent = reactDefinition(CHANNEL);
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET,
                "future");
        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        Kernel first = manualKernel(agent, Map.of(CHANNEL, pinned), Map.of(CHANNEL, new ScriptedFakeModel()));
        first.shutdown();
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent, Map.of(), Map.of(CHANNEL, pinned));
        RunId runId = seedRunningReActRun(hash, "短结果");
        clock.advance(LEASE.plusSeconds(1L));

        ScriptedFakeModel pinnedPort = new ScriptedFakeModel();
        ScriptedFakeModel currentPort = new ScriptedFakeModel();
        RecordingFactory factory = new RecordingFactory().with(CHANNEL, pinnedPort);
        Kernel second = scanningKernel(agent, Map.of(CHANNEL, drifted), Map.of(CHANNEL, currentPort), factory);
        try {
            awaitStatus(runId, RunStatus.FAILED);
            assertThat(store.run(runId).orElseThrow().finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
            assertThat(pinnedPort.requests()).isEmpty();
            assertThat(currentPort.requests()).isEmpty();
            assertThat(factory.configs()).isEmpty();
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldNotPretendCurrentDefaultsForLegacySnapshotTakeover() throws Exception {
        AgentDefinition agent = reactDefinition(CHANNEL);
        ConfigSnapshot legacy = ConfigSnapshots.legacySnapshot(agent, List.of(), Map.of());
        store.saveConfigSnapshot(legacy);
        RunId runId = seedRunningReActRun(legacy.hash(), "短结果");
        clock.advance(LEASE.plusSeconds(1L));

        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ScriptedFakeModel currentPort = new ScriptedFakeModel();
        RecordingFactory factory = new RecordingFactory().with(CHANNEL, new ScriptedFakeModel());
        Kernel second = scanningKernel(agent, Map.of(CHANNEL, drifted), Map.of(CHANNEL, currentPort), factory);
        try {
            awaitStatus(runId, RunStatus.FAILED);
            assertThat(store.run(runId).orElseThrow().finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
            assertThat(currentPort.requests()).isEmpty();
            assertThat(factory.configs()).isEmpty();
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldFailBeforeAnyModelCallWhenToolSchemaChangedOnTakeover() throws Exception {
        AgentDefinition agent = AgentDefinition.builder().key(AGENT_KEY).systemPrompt(PROMPT)
                .modelChannel(CHANNEL).tools("echo").budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET,
                        WALL_CLOCK)).build();
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        Kernel first = Kernel.builder().executionStore(store).clock(clock).executor(new ManualExecutor())
                .scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO).jsonCodec(new SimpleJsonCodec())
                .tools(new FakeTools()).model(CHANNEL, new ScriptedFakeModel()).channelConfig(pinned)
                .agent(agent).build();
        ConfigSnapshotHash hash = ConfigSnapshots.hash(agent, Map.of(), Map.of(CHANNEL, pinned));
        first.shutdown();
        RunId runId = seedRunningReActRun(hash, "短结果");
        clock.advance(LEASE.plusSeconds(1L));

        ScriptedFakeModel currentPort = new ScriptedFakeModel();
        ScriptedFakeModel pinnedPort = new ScriptedFakeModel();
        RecordingFactory factory = new RecordingFactory().with(CHANNEL, pinnedPort);
        Kernel second = Kernel.builder().executionStore(store).clock(clock).scanInterval(SCAN).leaseTtl(LEASE)
                .leaseRenewInterval(Duration.ZERO).jsonCodec(new SimpleJsonCodec()).tools(new OtherTools())
                .model(CHANNEL, currentPort).channelConfig(pinned).modelChannelFactory(factory).agent(agent)
                .build();
        try {
            awaitStatus(runId, RunStatus.FAILED);
            assertThat(store.run(runId).orElseThrow().finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
            assertThat(currentPort.requests()).isEmpty();
            assertThat(pinnedPort.requests()).isEmpty();
        } finally {
            second.shutdown();
        }
    }

    /**
     * 在受理实例上同步跑完一次 ReAct 运行，钉住给定的渠道配置；执行器直接在调用线程上跑，返回时运行已经结束。
     *
     * @param agent  智能体定义
     * @param pinned 受理实例的渠道配置
     * @return 已完成的运行标识
     */
    private RunId completedRun(AgentDefinition agent, ModelChannelConfig pinned) {
        Kernel first = Kernel.builder().executionStore(store).clock(clock).executor(Runnable::run)
                .scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO).jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL, new ScriptedFakeModel().willReply("原回答", new Usage(1, 1)))
                .channelConfig(pinned).agent(agent).build();
        RunHandle handle = first.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION));
        first.shutdown();
        assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
        return handle.runId();
    }

    /**
     * 一次带实验信号的路由启动请求。
     *
     * @return 路由启动请求
     */
    private static RoutedRunSpec routedExperiment() {
        return new RoutedRunSpec(CALLER, QUESTION, null, null, null, new RequestSignal("experiment"));
    }

    /**
     * 一次运行的会话里全部条目的类型，按顺序号升序。
     *
     * @param runId 运行标识
     * @return 条目类型列表
     */
    private List<EntryType> types(RunId runId) {
        SessionId sessionId = store.run(runId).orElseThrow().sessionId();
        return store.entries(sessionId, 0L).stream().map(Entry::type).toList();
    }

    /**
     * 模型端口实际收到的输入：受理实例钉住的系统提示词与用户原话。
     *
     * @param request 模型端口收到的请求
     */
    private void assertModelSaw(ModelRequest request) {
        assertThat(request.systemPrompt()).contains(PROMPT);
        assertThat(request.messages()).extracting(ModelMessage::content)
                .anyMatch(content -> content.contains(QUESTION));
    }

    /**
     * 一次运行落库的最后一条助手消息正文。
     *
     * @param runId 运行标识
     * @return 最后一条助手消息的正文，没有时为空串
     */
    private String lastAssistantText(RunId runId) {
        SessionId sessionId = store.run(runId).orElseThrow().sessionId();
        return store.entries(sessionId, 0L).stream().map(Entry::payload)
                .filter(EntryPayload.AssistantMessage.class::isInstance)
                .map(payload -> ((EntryPayload.AssistantMessage) payload).text())
                .reduce((earlier, later) -> later).orElse("");
    }

    private Kernel manualKernel(AgentDefinition agent, Map<String, ModelChannelConfig> configs,
            Map<String, ModelPort> ports) {
        return manualKernel(agent, configs, ports, null, null);
    }

    private Kernel manualKernel(AgentDefinition agent, Map<String, ModelChannelConfig> configs,
            Map<String, ModelPort> ports, List<ConfigVersion> versions, RequestRouter router) {
        Kernel.Builder builder = Kernel.builder().executionStore(store).clock(clock)
                .executor(new ManualExecutor()).scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec());
        ports.forEach(builder::model);
        configs.values().forEach(builder::channelConfig);
        builder.agent(agent);
        if (versions != null) {
            versions.forEach(builder::configVersion);
        }
        if (router != null) {
            builder.requestRouter(router);
        }
        return builder.build();
    }

    private Kernel scanningKernel(AgentDefinition agent, Map<String, ModelChannelConfig> configs,
            Map<String, ModelPort> ports, ModelChannelFactory factory) {
        Kernel.Builder builder = Kernel.builder().executionStore(store).clock(clock).scanInterval(SCAN)
                .leaseTtl(LEASE).leaseRenewInterval(Duration.ZERO).recoveryEnabled(true)
                .jsonCodec(new SimpleJsonCodec());
        ports.forEach(builder::model);
        configs.values().forEach(builder::channelConfig);
        builder.modelChannelFactory(factory).agent(agent);
        return builder.build();
    }

    private RunId seedRunningReActRun(ConfigSnapshotHash hash, String toolResult) {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, QUESTION, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        Run running = Run.acquire(queued);
        List<ExecutionStore.Write> writes = new ArrayList<>();
        writes.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, 0,
                new EntryPayload.SessionCreated(AGENT_KEY))));
        writes.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, 0,
                new EntryPayload.RunStarted(hash))));
        writes.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, 1,
                new EntryPayload.UserMessage(QUESTION))));
        writes.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 4L, 1,
                new EntryPayload.AssistantMessage("", Usage.NONE, FinishReason.TOOL_CALLS))));
        writes.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 5L, 1,
                new EntryPayload.ToolCallRequest("call-1", "echo", "{}", RiskLevel.READ_ONLY))));
        writes.add(new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 6L, 1,
                new EntryPayload.ToolResult("call-1", ToolStatus.SUCCEEDED, toolResult, false))));
        writes.add(new ExecutionStore.UpdateRun(running.record()));
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, writes)).isTrue();
        return queued.runId();
    }

    private void awaitStatus(RunId runId, RunStatus expected) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline && store.run(runId).orElseThrow().status() != expected) {
            Thread.sleep(5L);
        }
        assertThat(store.run(runId).orElseThrow().status()).isEqualTo(expected);
    }

    private static AgentDefinition reactDefinition(String channel) {
        return AgentDefinition.builder().key(AGENT_KEY).systemPrompt(PROMPT).modelChannel(channel)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK)).build();
    }

    private static ModelChannelConfig config(String channel, String model, String effort, Double temperature,
            Integer maxOutput, int window, int budget) {
        return config(channel, model, effort, temperature, maxOutput, window, budget, "1");
    }

    private static ModelChannelConfig config(String channel, String model, String effort, Double temperature,
            Integer maxOutput, int window, int budget, String projection) {
        return new ModelChannelConfig(channel, model, effort, temperature, maxOutput, window, budget, projection);
    }

    /**
     * 记录收到钉住配置并按渠道提供假模型的渠道工厂：每次被问到的配置都记下，只有真的给出端口才算还原成功。
     */
    private static final class RecordingFactory implements ModelChannelFactory {

        private final Map<String, ModelPort> ports = new java.util.HashMap<>();
        private final Set<String> unavailable = new java.util.HashSet<>();
        private final List<ModelChannelConfig> asked = new CopyOnWriteArrayList<>();
        private final List<ModelChannelConfig> created = new CopyOnWriteArrayList<>();

        RecordingFactory with(String channel, ModelPort port) {
            ports.put(channel, port);
            return this;
        }

        RecordingFactory unavailable(String channel) {
            unavailable.add(channel);
            return this;
        }

        /**
         * 按钉住的渠道配置给出假模型端口；不可用的渠道返回空，每次调用都记下被问到的配置。
         *
         * @param config 钉住的渠道配置
         * @return 模型端口，不可用时为空
         */
        @Override
        public Optional<ModelPort> create(ModelChannelConfig config) {
            asked.add(config);
            if (unavailable.contains(config.channel())) {
                return Optional.empty();
            }
            ModelPort port = ports.get(config.channel());
            if (port == null) {
                return Optional.empty();
            }
            created.add(config);
            return Optional.of(port);
        }

        List<ModelChannelConfig> asked() {
            return List.copyOf(asked);
        }

        List<ModelChannelConfig> configs() {
            return List.copyOf(created);
        }
    }

    /**
     * 与回显工具同名但参数结构不同的工具，用来验证接管时工具不兼容。
     */
    public static final class OtherTools {

        /**
         * 回显内容。
         *
         * @param content 内容
         * @return 回显
         */
        @AgentTool(name = "echo", description = "另一个回显")
        public String echo(@ToolParam(value = "内容", name = "content") String content) {
            return content;
        }
    }
}
