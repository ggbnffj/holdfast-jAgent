package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.ToolOption;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.internal.state.Run;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ModelChannelFactory;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayChannelConfig;
import io.github.ggbnffj.holdfast.replay.ReplayConfigSource;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.PhaseTwoConfigSnapshotJson;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 历史快照与三种回放来源：直接读取二期 V9 样例，旧快照不改写，报告区分历史还原、显式候选与未知字段。
 *
 * 测试接缝说明：
 * 旧样例直接从 compatibility/fixtures/v9 读取，不经过数据库；内核回放使用内存存储、虚拟时钟与脚本化假模型，
 * 执行器同步运行。渠道工厂记录被问到的配置，模型端口记录收到的请求，计数工具区分只读与写调用的增量。
 *
 * @author liushuo
 * @date 2026/12/27
 */
@Timeout(30)
class ReplayConfigProvenanceTest {

    /** 智能体键。 */
    private static final String AGENT_KEY = "assistant";

    /** 调用者。 */
    private static final String CALLER = "alice";

    /** 作用域。 */
    private static final String SCOPE = "tenant-a";

    /** 渠道名。 */
    private static final String CHANNEL = "default";

    /** 用户问题。 */
    private static final String QUESTION = "查一下订单";

    /** 最终回答。 */
    private static final String ANSWER = "订单正常";

    /** 工具参数。 */
    private static final String ARGUMENTS = "{\"text\":\"你好\"}";

    /** 墙钟预算。 */
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);

    /** 租约长度。 */
    private static final Duration LEASE = Duration.ofSeconds(30);

    /** 每会话排队上限。 */
    private static final int QUEUE_LIMIT = 8;

    /** 工具调用上限。 */
    private static final int MAX_TOOL_CALLS = 40;

    /** token 预算。 */
    private static final long TOKEN_BUDGET = 40_000L;

    /** 最大回合数。 */
    private static final int MAX_TURNS = 12;

    /** 上下文窗口。 */
    private static final int CONTEXT_WINDOW = 40_000;

    /** 输入字符预算。 */
    private static final int INPUT_BUDGET = 80_000;

    /** 虚拟时钟。 */
    private final VirtualClock clock = new VirtualClock();

    /** 内存执行存储。 */
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    /** 轻量 JSON 编解码器。 */
    private final SimpleJsonCodec codec = new SimpleJsonCodec();

    @Test
    void shouldReadPhaseTwoFixtureSnapshotAndReportWithoutInventingMissingFields() throws IOException {
        Path root = fixtureRoot();
        String seed = Files.readString(root.resolve("compatibility/fixtures/v9/seed.sql"),
                StandardCharsets.UTF_8);
        Map<String, String> relations = readRelations(root.resolve("compatibility/fixtures/v9/expected-relations.txt"));

        String snapshotJson = extractJson(seed, "INSERT INTO ${prefix}_config_version", "{\"hash\":");
        ConfigSnapshot snapshot = codec.decode(snapshotJson, ConfigSnapshot.class);

        assertThat(snapshotJson).isEqualTo(PhaseTwoConfigSnapshotJson.JSON);
        assertThat(snapshot.formatVersion()).isEqualTo(ConfigSnapshot.LEGACY_FORMAT_VERSION);
        assertThat(snapshot.channelConfigs()).isEmpty();
        assertThat(snapshot.hash().value()).isEqualTo(relations.get("config.hash"));
        assertThat(snapshot.agentKey()).isEqualTo(relations.get("config.agent"));
        assertThat(snapshot.systemPrompt()).isEqualTo("你是业务助理。");
        assertThat(snapshot.tools()).containsExactly("lookupOrder", "writeNote");
        assertThat(snapshot.mode()).isEqualTo("REACT");
        assertThat(snapshot.maxTurns()).isEqualTo(8);
        assertThat(snapshot.maxToolCalls()).isEqualTo(20);
        assertThat(snapshot.maxTokens()).isEqualTo(40_000L);
        assertThat(snapshot.maxWallClock()).isEqualTo(Duration.ofMinutes(5));
        assertThat(snapshot.defaultBusyPolicy()).isEqualTo("FOLLOW_UP");
        assertThat(snapshot.noProgressTurns()).isEqualTo(3);
        assertThat(snapshot.parallelism()).isEqualTo(4);
        assertThat(snapshot.skillHashes()).isEmpty();
        assertThat(snapshot.toolSchemaHashes()).containsOnlyKeys("lookupOrder", "writeNote");
        assertThat(codec.decode(codec.encode(snapshot), ConfigSnapshot.class)).as("旧快照读写不改写哈希与正文")
                .isEqualTo(snapshot);
        assertThatThrownBy(() -> ConfigSnapshots.definition(snapshot))
                .as("样例里的固定哈希无法用正文证明，不能冒充可还原定义")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("配置快照的内容与哈希不一致");

        String reportJson = extractJson(seed, "INSERT INTO ${prefix}_replay_report", "{\"originalRunId\":");
        ReplayReport report = codec.decode(reportJson, ReplayReport.class);

        assertThat(report.originalRunId().value()).isEqualTo(relations.get("replay.original_run"));
        assertThat(report.replayRunId().value()).isEqualTo(relations.get("replay.winner.replay_run"));
        assertThat(report.mode()).isEqualTo(ReplayMode.valueOf(relations.get("replay.winner.mode")));
        assertThat(report.status()).isEqualTo(RunStatus.valueOf(relations.get("replay.winner.status")));
        assertThat(report.entriesMatch())
                .isEqualTo(Boolean.parseBoolean(relations.get("replay.winner.entries_match")));
        assertThat(report.toolCalls()).singleElement().satisfies(replay -> {
            assertThat(replay.callId()).isEqualTo("call-f1");
            assertThat(replay.source()).isEqualTo(ReplayReport.ToolResultSource.RECORDED);
        });
        assertThat(report.channelConfigs()).as("旧报告不臆造渠道配置来源").isEmpty();
        assertThat(report.limitations()).as("旧报告不臆造限制说明").isEmpty();
    }

    @Test
    void shouldReplayFullModeFromLegacySnapshotWithoutCallingModelAndReportUnknownChannel() {
        AgentDefinition agent = reactDefinition(CHANNEL, "echo", "writeFree");
        ConfigSnapshot legacy = ConfigSnapshots.legacySnapshot(agent, toolSpecs(), Map.of());
        store.saveConfigSnapshot(legacy);
        RunId runId = seedCompletedRun(legacy.hash(), ANSWER, new Usage(3, 4));
        SessionId originalSession = store.run(runId).orElseThrow().sessionId();
        List<Entry> entriesBefore = store.entries(originalSession, 0L);
        RunRecord runBefore = store.run(runId).orElseThrow();

        ModelChannelConfig current = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        Kernel kernel = kernel(agent, current, currentPort, new RecordingFactory());
        try {
            ReplayReport report = kernel.replay(runId, ReplayMode.FULL);

            assertThat(report.completed()).isTrue();
            assertThat(report.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(report.entriesMatch()).isTrue();
            assertThat(report.channelConfigs()).containsExactly(new ReplayChannelConfig(CHANNEL,
                    ReplayConfigSource.UNKNOWN, ModelChannelConfig.unknown(CHANNEL)));
            assertThat(report.limitations()).singleElement().asString()
                    .contains("配置快照缺少渠道有效配置").contains(CHANNEL);
            assertThat(currentPort.requests()).isEmpty();
            assertThat(store.entries(originalSession, 0L)).isEqualTo(entriesBefore);
            assertThat(store.run(runId)).contains(runBefore);
            ConfigSnapshot stored = store.configSnapshot(legacy.hash()).orElseThrow();
            assertThat(stored.hash()).isEqualTo(legacy.hash());
            assertThat(stored.systemPrompt()).isEqualTo(legacy.systemPrompt());
            assertThat(stored.channelConfigs()).isEmpty();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRejectLiveReplayOfLegacySnapshotWhenCurrentChannelConfigIsKnown() {
        AgentDefinition agent = reactDefinition(CHANNEL, "echo", "writeFree");
        ConfigSnapshot legacy = ConfigSnapshots.legacySnapshot(agent, toolSpecs(), Map.of());
        store.saveConfigSnapshot(legacy);
        RunId runId = seedCompletedRun(legacy.hash(), ANSWER, new Usage(3, 4));
        SessionId originalSession = store.run(runId).orElseThrow().sessionId();
        List<Entry> entriesBefore = store.entries(originalSession, 0L);

        ModelChannelConfig current = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        Kernel kernel = kernel(agent, current, currentPort, new RecordingFactory());
        try {
            for (ReplayMode mode : List.of(ReplayMode.HALF, ReplayMode.READ_ONLY_LIVE)) {
                ReplayReport report = kernel.replay(runId, mode);

                assertThat(report.completed()).as("%s 预检拒绝", mode).isFalse();
                assertThat(report.replayRunId()).isNull();
                assertThat(report.replaySessionId()).isNull();
                assertThat(report.failureReason()).contains("无法证明历史值").contains(CHANNEL);
                assertThat(report.channelConfigs()).containsExactly(new ReplayChannelConfig(CHANNEL,
                        ReplayConfigSource.UNKNOWN, ModelChannelConfig.unknown(CHANNEL)));
                assertThat(report.limitations()).singleElement().asString()
                        .contains("渠道有效配置未知").contains(CHANNEL);
            }
            assertThat(currentPort.requests()).isEmpty();
            assertThat(store.entries(originalSession, 0L)).isEqualTo(entriesBefore);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldReplayLiveModesWithPinnedHistoricalConfigAndReportHistoricalSource() {
        AgentDefinition agent = reactDefinition(CHANNEL, "echo", "writeFree");
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        RunId runId = completedRun(agent, pinned, ANSWER, new Usage(1, 1));

        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ScriptedFakeModel pinnedPort = new ScriptedFakeModel().willReply("历史回答", new Usage(1, 1))
                .willReply("历史回答", new Usage(1, 1));
        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        RecordingFactory factory = new RecordingFactory().with(CHANNEL, pinnedPort);
        Kernel kernel = kernel(agent, drifted, currentPort, factory);
        try {
            for (ReplayMode mode : List.of(ReplayMode.HALF, ReplayMode.READ_ONLY_LIVE)) {
                ReplayReport report = kernel.replay(runId, mode);

                assertThat(report.completed()).as("%s 回放完成", mode).isTrue();
                assertThat(report.channelConfigs()).containsExactly(new ReplayChannelConfig(CHANNEL,
                        ReplayConfigSource.HISTORICAL, pinned));
                assertThat(report.limitations()).isEmpty();
            }
            assertThat(pinnedPort.requests()).hasSize(2);
            assertThat(currentPort.requests()).isEmpty();
            assertThat(factory.asked()).containsOnly(pinned);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldReplayLiveModesWithExplicitCandidateConfigAndReportCandidateSource() {
        AgentDefinition agent = reactDefinition(CHANNEL, "echo", "writeFree");
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        RunId runId = completedRun(agent, pinned, ANSWER, new Usage(1, 1));
        SessionId originalSession = store.run(runId).orElseThrow().sessionId();
        List<Entry> entriesBefore = store.entries(originalSession, 0L);

        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ModelChannelConfig candidate = config(CHANNEL, "model-c", "low", 0.7, 2000, CONTEXT_WINDOW, INPUT_BUDGET);
        ScriptedFakeModel candidatePort = new ScriptedFakeModel().willReply("候选回答", new Usage(1, 1))
                .willReply("候选回答", new Usage(1, 1));
        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        RecordingFactory factory = new RecordingFactory().with(CHANNEL, candidatePort);
        Kernel kernel = kernel(agent, drifted, currentPort, factory);
        try {
            for (ReplayMode mode : List.of(ReplayMode.HALF, ReplayMode.READ_ONLY_LIVE)) {
                ReplayReport report = kernel.replay(runId, mode, Map.of(CHANNEL, candidate));

                assertThat(report.completed()).as("%s 回放完成", mode).isTrue();
                assertThat(report.channelConfigs()).containsExactly(new ReplayChannelConfig(CHANNEL,
                        ReplayConfigSource.CANDIDATE, candidate));
                assertThat(report.limitations()).isEmpty();
            }
            assertThat(candidatePort.requests()).hasSize(2);
            assertThat(currentPort.requests()).isEmpty();
            assertThat(factory.asked()).containsOnly(candidate);
            assertThat(factory.asked()).doesNotContain(pinned);
            assertThat(store.entries(originalSession, 0L)).isEqualTo(entriesBefore);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldPassExplicitCandidateChannelsThroughTheOperationsClient() {
        AgentDefinition agent = reactDefinition(CHANNEL, "echo", "writeFree");
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        RunId runId = completedRun(agent, pinned, ANSWER, new Usage(1, 1));
        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ModelChannelConfig candidate = config(CHANNEL, "model-c", "low", 0.7, 2000, CONTEXT_WINDOW, INPUT_BUDGET);
        ScriptedFakeModel candidatePort = new ScriptedFakeModel().willReply("候选回答", new Usage(1, 1));
        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        Kernel kernel = kernel(agent, drifted, currentPort,
                new RecordingFactory().with(CHANNEL, candidatePort));
        try {
            OperationsFacade facade = new OperationsFacade(kernel);

            ReplayReport report = facade.replay(runId, ReplayMode.HALF, null, null, Map.of(CHANNEL, candidate));

            assertThat(report.completed()).isTrue();
            assertThat(report.channelConfigs()).containsExactly(new ReplayChannelConfig(CHANNEL,
                    ReplayConfigSource.CANDIDATE, candidate));
            assertThat(candidatePort.requests()).hasSize(1);
            assertThat(currentPort.requests()).isEmpty();
            assertThatThrownBy(() -> facade.replay(runId, ReplayMode.HALF, null, null, Map.of(CHANNEL,
                    config("backup", "model-c", "low", 0.7, 2000, CONTEXT_WINDOW, INPUT_BUDGET))))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("候选渠道配置的键与描述符渠道名不一致");
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRejectLiveReplayWhenCandidateIsUnknownOrCannotBeRestored() {
        AgentDefinition agent = reactDefinition(CHANNEL, "echo", "writeFree");
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        RunId runId = completedRun(agent, pinned, ANSWER, new Usage(1, 1));
        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ModelChannelConfig candidate = config(CHANNEL, "model-c", "low", 0.7, 2000, CONTEXT_WINDOW, INPUT_BUDGET);

        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        RecordingFactory unavailable = new RecordingFactory().unavailable(CHANNEL);
        Kernel kernel = kernel(agent, drifted, currentPort, unavailable);
        try {
            ReplayReport unknownCandidate = kernel.replay(runId, ReplayMode.HALF,
                    Map.of(CHANNEL, ModelChannelConfig.unknown(CHANNEL)));
            assertThat(unknownCandidate.completed()).isFalse();
            assertThat(unknownCandidate.replayRunId()).isNull();
            assertThat(unknownCandidate.failureReason()).contains("候选渠道配置未知").contains(CHANNEL);
            assertThat(unknownCandidate.channelConfigs()).containsExactly(new ReplayChannelConfig(CHANNEL,
                    ReplayConfigSource.CANDIDATE, ModelChannelConfig.unknown(CHANNEL)));

            ReplayReport unavailableCandidate = kernel.replay(runId, ReplayMode.READ_ONLY_LIVE,
                    Map.of(CHANNEL, candidate));
            assertThat(unavailableCandidate.completed()).isFalse();
            assertThat(unavailableCandidate.replayRunId()).isNull();
            assertThat(unavailableCandidate.failureReason()).contains("无法按候选配置还原模型渠道").contains(CHANNEL);

            ModelChannelConfig otherProjection = config(CHANNEL, "model-c", "low", 0.7, 2000, CONTEXT_WINDOW,
                    INPUT_BUDGET, "2");
            ReplayReport unsupported = kernel.replay(runId, ReplayMode.HALF, Map.of(CHANNEL, otherProjection));
            assertThat(unsupported.completed()).isFalse();
            assertThat(unsupported.replayRunId()).isNull();
            assertThat(unsupported.failureReason()).contains("无法按候选投影策略版本还原").contains(CHANNEL);

            assertThat(currentPort.requests()).isEmpty();
            assertThat(unavailable.configs()).isEmpty();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldIgnoreCandidateChannelsForFullReplay() {
        AgentDefinition agent = reactDefinition(CHANNEL, "echo", "writeFree");
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        RunId runId = completedRun(agent, pinned, ANSWER, new Usage(1, 1));
        ModelChannelConfig drifted = config(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000);
        ModelChannelConfig candidate = config(CHANNEL, "model-c", "low", 0.7, 2000, CONTEXT_WINDOW, INPUT_BUDGET);
        ScriptedFakeModel currentPort = new ScriptedFakeModel().willReply("不应使用", new Usage(1, 1));
        RecordingFactory factory = new RecordingFactory().with(CHANNEL, new ScriptedFakeModel());
        Kernel kernel = kernel(agent, drifted, currentPort, factory);
        try {
            ReplayReport report = kernel.replay(runId, ReplayMode.FULL, Map.of(CHANNEL, candidate));

            assertThat(report.completed()).isTrue();
            assertThat(report.entriesMatch()).isTrue();
            assertThat(report.channelConfigs()).containsExactly(new ReplayChannelConfig(CHANNEL,
                    ReplayConfigSource.HISTORICAL, pinned));
            assertThat(currentPort.requests()).isEmpty();
            assertThat(factory.asked()).isEmpty();
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRejectMalformedCandidateChannels() {
        AgentDefinition agent = reactDefinition(CHANNEL, "echo", "writeFree");
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        RunId runId = completedRun(agent, pinned, ANSWER, new Usage(1, 1));
        ModelChannelConfig wrongChannel = config("backup", "model-c", "low", 0.7, 2000, CONTEXT_WINDOW,
                INPUT_BUDGET);
        Kernel kernel = kernel(agent, pinned, new ScriptedFakeModel(), new RecordingFactory());
        try {
            assertThatThrownBy(() -> kernel.replay(runId, ReplayMode.HALF, Map.of(CHANNEL, wrongChannel)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("候选渠道配置的键与描述符渠道名不一致");
            assertThatThrownBy(() -> kernel.replay(runId, ReplayMode.HALF, Map.of(" ", pinned)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("候选渠道配置的渠道名不能为空白");
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldKeepOriginalSessionUnchangedAndRealWritesZeroAcrossAllThreeModes() {
        AgentDefinition agent = reactDefinition(CHANNEL, "readOrder", "writeNote");
        ModelChannelConfig pinned = config(CHANNEL, "model-a", "high", 0.3, 1000, CONTEXT_WINDOW, INPUT_BUDGET);
        CountingTools tools = new CountingTools();
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(call("w1", "writeNote", ARGUMENTS)), new Usage(2, 1))
                .willReply(ANSWER, new Usage(3, 2));
        Kernel kernel = kernelWithTools(agent, pinned, model, tools);
        try {
            RunHandle handle = kernel.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION));
            await(handle);
            RunId runId = handle.runId();
            SessionId originalSession = store.run(runId).orElseThrow().sessionId();
            List<Entry> entriesBefore = store.entries(originalSession, 0L);
            RunRecord runBefore = store.run(runId).orElseThrow();
            int writesBefore = tools.writeCalls();
            assertThat(writesBefore).isEqualTo(1);

            ReplayReport full = kernel.replay(runId, ReplayMode.FULL);
            assertThat(full.completed()).isTrue();
            assertThat(full.toolCalls()).singleElement().satisfies(replay ->
                    assertThat(replay.source()).isEqualTo(ReplayReport.ToolResultSource.RECORDED));
            assertThat(tools.writeCalls()).isEqualTo(writesBefore);
            assertThat(store.entries(originalSession, 0L)).isEqualTo(entriesBefore);
            assertThat(store.run(runId)).contains(runBefore);

            model.willCallTools(List.of(call("w2", "writeNote", ARGUMENTS)), new Usage(2, 1));
            model.willReply(ANSWER, new Usage(3, 2));
            ReplayReport half = kernel.replay(runId, ReplayMode.HALF);
            assertThat(half.completed()).isTrue();
            assertThat(half.toolCalls()).singleElement().satisfies(replay -> {
                assertThat(replay.callId()).isEqualTo("w2");
                assertThat(replay.source()).isEqualTo(ReplayReport.ToolResultSource.RECORDED);
            });
            assertThat(tools.writeCalls()).isEqualTo(writesBefore);
            assertThat(store.entries(originalSession, 0L)).isEqualTo(entriesBefore);
            assertThat(store.run(runId)).contains(runBefore);

            int readsBefore = tools.readCalls();
            model.willCallTools(List.of(call("r1", "readOrder", ARGUMENTS),
                    call("w3", "writeNote", ARGUMENTS)), new Usage(2, 1));
            model.willReply(ANSWER, new Usage(3, 2));
            ReplayReport live = kernel.replay(runId, ReplayMode.READ_ONLY_LIVE);
            assertThat(live.completed()).isTrue();
            assertThat(live.toolCalls()).hasSize(2);
            assertThat(live.toolCalls().get(0).source()).isEqualTo(ReplayReport.ToolResultSource.EXECUTED);
            assertThat(live.toolCalls().get(1).source()).isEqualTo(ReplayReport.ToolResultSource.BLOCKED);
            assertThat(tools.readCalls()).isEqualTo(readsBefore + 1);
            assertThat(tools.writeCalls()).as("只读实跑不执行写工具").isEqualTo(writesBefore);
            assertThat(store.entries(originalSession, 0L)).isEqualTo(entriesBefore);
            assertThat(store.run(runId)).contains(runBefore);
        } finally {
            kernel.shutdown();
        }
    }

    /**
     * 定位仓库根目录，供测试直接读取二期的 V9 历史样例。
     *
     * @return 仓库根目录
     */
    private static Path fixtureRoot() {
        String basedir = System.getProperty("basedir");
        Path cursor = Path.of(basedir != null && !basedir.isBlank() ? basedir : System.getProperty("user.dir"))
                .toAbsolutePath().normalize();
        while (cursor != null) {
            if (Files.isRegularFile(cursor.resolve("pom.xml"))
                    && Files.isDirectory(cursor.resolve("compatibility/fixtures/v9"))) {
                return cursor;
            }
            cursor = cursor.getParent();
        }
        throw new IllegalStateException("找不到仓库根目录或 compatibility/fixtures/v9");
    }

    /**
     * 读取预期关系清单的键值对。
     *
     * @param file 预期关系文件
     * @return 键值对
     * @throws IOException 读取失败
     */
    private static Map<String, String> readRelations(Path file) throws IOException {
        Map<String, String> relations = new java.util.LinkedHashMap<>();
        for (String raw : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            String line = raw.strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            int separator = line.indexOf('=');
            relations.put(line.substring(0, separator).strip(), line.substring(separator + 1).strip());
        }
        return relations;
    }

    /**
     * 从样例 SQL 的指定插入块里提取以给定前缀开头的 JSON 字符串字面量。
     *
     * @param sql    样例 SQL 全文
     * @param insert 插入语句的开头标记
     * @param prefix JSON 字符串的开头
     * @return JSON 文本
     */
    private static String extractJson(String sql, String insert, String prefix) {
        int start = sql.indexOf(insert);
        if (start < 0) {
            throw new IllegalStateException("样例里找不到插入语句：" + insert);
        }
        int valueStart = sql.indexOf(prefix, start);
        if (valueStart < 0) {
            throw new IllegalStateException("样例里找不到 JSON 字段：" + prefix);
        }
        int quoteStart = sql.lastIndexOf('\'', valueStart);
        int quoteEnd = sql.indexOf('\'', valueStart);
        if (quoteStart < 0 || quoteEnd < 0) {
            throw new IllegalStateException("样例里的 JSON 字段没有用单引号包住：" + prefix);
        }
        return sql.substring(quoteStart + 1, quoteEnd);
    }

    /**
     * 构造一个同步执行的内核，使用给定的渠道配置、模型端口与渠道工厂。
     *
     * @param agent     智能体定义
     * @param config    当前渠道有效配置
     * @param port      当前渠道模型端口
     * @param factory   渠道工厂
     * @return 内核
     */
    private Kernel kernel(AgentDefinition agent, ModelChannelConfig config, ModelPort port,
            ModelChannelFactory factory) {
        return Kernel.builder().executionStore(store).clock(clock).executor(Runnable::run)
                .scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO).jsonCodec(codec)
                .tools(new FakeTools()).model(CHANNEL, port).channelConfig(config).modelChannelFactory(factory)
                .agent(agent).build();
    }

    /**
     * 构造一个带计数工具与指定模型端口的同步内核。
     *
     * @param agent  智能体定义
     * @param config 渠道有效配置
     * @param model  模型端口
     * @param tools  计数工具
     * @return 内核
     */
    private Kernel kernelWithTools(AgentDefinition agent, ModelChannelConfig config, ModelPort model,
            CountingTools tools) {
        return Kernel.builder().executionStore(store).clock(clock).executor(Runnable::run)
                .scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO).jsonCodec(codec)
                .tools(tools).model(CHANNEL, model).channelConfig(config).agent(agent).build();
    }

    /**
     * 在受理实例上同步跑完一次 ReAct 运行并钉住给定渠道配置。
     *
     * @param agent  智能体定义
     * @param pinned 受理实例的渠道配置
     * @param answer 模型回答
     * @param usage  用量
     * @return 已完成的运行标识
     */
    private RunId completedRun(AgentDefinition agent, ModelChannelConfig pinned, String answer, Usage usage) {
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(answer, usage);
        Kernel first = Kernel.builder().executionStore(store).clock(clock).executor(Runnable::run)
                .scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO).jsonCodec(codec)
                .tools(new FakeTools()).model(CHANNEL, model).channelConfig(pinned).agent(agent).build();
        try {
            RunHandle handle = first.open(SessionSpec.of(AGENT_KEY, CALLER)).send(Message.of(QUESTION));
            await(handle);
            assertThat(store.run(handle.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
            return handle.runId();
        } finally {
            first.shutdown();
        }
    }

    /**
     * 往存储里写入一次已完成的运行与对应尝试，材料与全量回放一致。
     *
     * @param hash   配置快照哈希
     * @param answer 模型回答
     * @param usage  用量
     * @return 运行标识
     */
    private RunId seedCompletedRun(ConfigSnapshotHash hash, String answer, Usage usage) {
        SessionRecord session = store.createSession(AGENT_KEY, CALLER, clock.now());
        ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(CALLER, null, hash, QUESTION, clock.now(),
                SCOPE);
        RunRecord queued = store.admitRun(session.sessionId(), draft, QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        Run running = Run.acquire(queued).recordTurn(usage);
        Run finished = running.beginFinishing().settle(FinishCause.GOAL_REACHED, clock.now());
        List<ExecutionStore.Write> writes = List.of(
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 1L, 0,
                        new EntryPayload.SessionCreated(AGENT_KEY))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 2L, 0,
                        new EntryPayload.RunStarted(hash))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 3L, 1,
                        new EntryPayload.UserMessage(QUESTION))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 4L, 1,
                        new EntryPayload.AssistantMessage(answer, usage, FinishReason.STOP))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), 5L, 0,
                        new EntryPayload.RunFinished(RunStatus.COMPLETED, FinishCause.GOAL_REACHED, usage))),
                new ExecutionStore.UpdateRun(finished.record()),
                new ExecutionStore.AppendRunAttempt(new RunAttemptRecord(queued.runId(), 1, "example-model", null,
                        usage, hash.value(), null, clock.now(), clock.now(), null, answer, false)),
                new ExecutionStore.ReleaseExecutionRight());
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, writes)).isTrue();
        return queued.runId();
    }

    /**
     * 等一次同步运行进入终态。
     *
     * @param handle 运行句柄
     */
    private static void await(RunHandle handle) {
        try {
            handle.outcome().toCompletableFuture().get();
        } catch (Exception exception) {
            throw new IllegalStateException("等待运行结束失败", exception);
        }
    }

    /**
     * 一套 ReAct 智能体定义。
     *
     * @param channel 渠道名
     * @param tools   工具白名单
     * @return 智能体定义
     */
    private static AgentDefinition reactDefinition(String channel, String... tools) {
        return AgentDefinition.builder().key(AGENT_KEY).systemPrompt("你是助理。").modelChannel(channel)
                .tools(tools).budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK)).build();
    }

    /**
     * 一份完整已知的渠道有效配置。
     *
     * @param channel     渠道名
     * @param model       模型名
     * @param effort      思考强度，可以为空
     * @param temperature 温度，可以为空
     * @param maxOutput   最大输出，可以为空
     * @param window      上下文窗口
     * @param budget      输入字符预算
     * @return 渠道有效配置
     */
    private static ModelChannelConfig config(String channel, String model, String effort, Double temperature,
            Integer maxOutput, int window, int budget) {
        return config(channel, model, effort, temperature, maxOutput, window, budget, "1");
    }

    /**
     * 一份带投影策略版本的渠道有效配置。
     *
     * @param channel     渠道名
     * @param model       模型名
     * @param effort      思考强度，可以为空
     * @param temperature 温度，可以为空
     * @param maxOutput   最大输出，可以为空
     * @param window      上下文窗口
     * @param budget      输入字符预算
     * @param projection  投影策略版本
     * @return 渠道有效配置
     */
    private static ModelChannelConfig config(String channel, String model, String effort, Double temperature,
            Integer maxOutput, int window, int budget, String projection) {
        return new ModelChannelConfig(channel, model, effort, temperature, maxOutput, window, budget, projection);
    }

    /**
     * 构造一次工具调用。
     *
     * @param callId    调用标识
     * @param toolName  工具名
     * @param arguments 参数 JSON 文本
     * @return 工具调用
     */
    private static ToolCall call(String callId, String toolName, String arguments) {
        return new ToolCall(callId, toolName, arguments);
    }

    /**
     * 与测试定义匹配的模型可见工具描述。
     *
     * @return 工具描述列表
     */
    private static List<ToolSpec> toolSpecs() {
        return List.of(new ToolSpec("echo", "回显", "{\"type\":\"object\"}"),
                new ToolSpec("writeFree", "免确认写工具", "{\"type\":\"object\"}"));
    }

    /**
     * 记录收到渠道配置并按渠道提供假模型的渠道工厂：只有真的给出端口才算还原成功。
     */
    private static final class RecordingFactory implements ModelChannelFactory {

        /** 渠道名到模型端口的映射。 */
        private final Map<String, ModelPort> ports = new java.util.HashMap<>();

        /** 不可还原的渠道集合。 */
        private final java.util.Set<String> unavailable = new java.util.HashSet<>();

        /** 被问到的配置，按发生顺序。 */
        private final List<ModelChannelConfig> asked = new CopyOnWriteArrayList<>();

        /** 真正给出端口的配置，按发生顺序。 */
        private final List<ModelChannelConfig> created = new CopyOnWriteArrayList<>();

        /**
         * 为一个渠道登记可还原的模型端口。
         *
         * @param channel 渠道名
         * @param port    模型端口
         * @return 自身，便于链式调用
         */
        RecordingFactory with(String channel, ModelPort port) {
            ports.put(channel, port);
            return this;
        }

        /**
         * 把一个渠道标记为不可还原。
         *
         * @param channel 渠道名
         * @return 自身，便于链式调用
         */
        RecordingFactory unavailable(String channel) {
            unavailable.add(channel);
            return this;
        }

        /**
         * 按渠道配置给出假模型端口，每次调用都记下被问到的配置。接口说明见渠道工厂。
         *
         * @param config 渠道配置
         * @return 模型端口，不可还原时为空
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

        /**
         * 被问到的配置列表。
         *
         * @return 配置列表
         */
        List<ModelChannelConfig> asked() {
            return List.copyOf(asked);
        }

        /**
         * 真正给出端口的配置列表。
         *
         * @return 配置列表
         */
        List<ModelChannelConfig> configs() {
            return List.copyOf(created);
        }
    }

    /**
     * 区分只读与写调用的计数工具，用来核对三种回放的真实业务写增量为零。
     */
    public static final class CountingTools {

        /** 只读调用次数。 */
        private final AtomicInteger reads = new AtomicInteger();

        /** 写调用次数。 */
        private final AtomicInteger writes = new AtomicInteger();

        /**
         * 只读查询工具。
         *
         * @param text 查询文本
         * @return 查询结果
         */
        @AgentTool(name = "readOrder", description = "查询订单")
        public String readOrder(@ToolParam(value = "文本", name = "text") String text) {
            reads.incrementAndGet();
            return "order:" + text;
        }

        /**
         * 免确认写工具，用来验证回放永不执行写调用。
         *
         * @param text 写入文本
         * @return 写入结果
         */
        @AgentTool(name = "writeNote", description = "写入备注", riskLevel = RiskLevel.WRITE,
                requiresApproval = ToolOption.DISABLED)
        public String writeNote(@ToolParam(value = "文本", name = "text") String text) {
            writes.incrementAndGet();
            return "written:" + text;
        }

        /**
         * 只读调用次数。
         *
         * @return 次数
         */
        int readCalls() {
            return reads.get();
        }

        /**
         * 写调用次数。
         *
         * @return 次数
         */
        int writeCalls() {
            return writes.get();
        }
    }
}
