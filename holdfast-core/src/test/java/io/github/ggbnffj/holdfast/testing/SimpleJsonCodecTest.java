package io.github.ggbnffj.holdfast.testing;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayChannelConfig;
import io.github.ggbnffj.holdfast.replay.ReplayConfigSource;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 轻量 JSON 编解码器的规则测试：条目内容往返、转义与不支持的类型。
 *
 * 测试接缝说明：
 * 这个编解码器随测试包导出给各适配器使用，往返结果必须与输入完全相等，否则存储契约会误判。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class SimpleJsonCodecTest {

    private static final String AGENT_KEY = "assistant";
    private static final String HASH = "abc123";
    private static final String TEXT = "你好 \"引号\" 与\n换行";
    private static final int INPUT_TOKENS = 3;
    private static final int OUTPUT_TOKENS = 5;

    private final SimpleJsonCodec codec = new SimpleJsonCodec();

    @Test
    void payloadsShouldRoundTrip() {
        roundTrip(new EntryPayload.SessionCreated(AGENT_KEY), EntryPayload.SessionCreated.class);
        roundTrip(new EntryPayload.RunStarted(new ConfigSnapshotHash(HASH)), EntryPayload.RunStarted.class);
        roundTrip(new EntryPayload.UserMessage(TEXT), EntryPayload.UserMessage.class);
        roundTrip(new EntryPayload.UserMessage(TEXT, true), EntryPayload.UserMessage.class);
        roundTrip(new EntryPayload.AssistantMessage(TEXT, new Usage(INPUT_TOKENS, OUTPUT_TOKENS),
                FinishReason.TOOL_CALLS), EntryPayload.AssistantMessage.class);
        roundTrip(new EntryPayload.ToolCallRequest("c1", "echo", "{\"text\":\"你好\"}", RiskLevel.READ_ONLY),
                EntryPayload.ToolCallRequest.class);
        roundTrip(new EntryPayload.ToolResult("c1", ToolStatus.SUCCEEDED, TEXT, true),
                EntryPayload.ToolResult.class);
        roundTrip(new EntryPayload.RunFinished(RunStatus.COMPLETED, FinishCause.GOAL_REACHED,
                new Usage(INPUT_TOKENS, OUTPUT_TOKENS)), EntryPayload.RunFinished.class);
        roundTrip(new EntryPayload.SummaryCompaction(TEXT, 2L, 120, new Usage(INPUT_TOKENS, OUTPUT_TOKENS)),
                EntryPayload.SummaryCompaction.class);
        roundTrip(new EntryPayload.ApprovalRequested("c1", "write", "{\"x\":1}", RiskLevel.WRITE, null, "tenant-a",
                Instant.EPOCH.plusSeconds(60)), EntryPayload.ApprovalRequested.class);
        roundTrip(new EntryPayload.ApprovalDecided("c1", ApprovalStatus.APPROVED, "bob", "同意",
                Instant.EPOCH.plusSeconds(5)), EntryPayload.ApprovalDecided.class);
    }

    @Test
    void usageShouldRoundTrip() {
        roundTrip(new Usage(INPUT_TOKENS, OUTPUT_TOKENS), Usage.class);
    }

    @Test
    void configSnapshotsShouldRoundTrip() {
        ConfigSnapshot snapshot = new ConfigSnapshot(new ConfigSnapshotHash(HASH), AGENT_KEY, TEXT, "default",
                List.of("echo", "fail"), "REACT", 12, 40, 40000L, Duration.ofMinutes(5), "FOLLOW_UP", 3,
                Map.of("echo", "a".repeat(64), "fail", "b".repeat(64)));

        roundTrip(snapshot, ConfigSnapshot.class);
    }

    @Test
    void configSnapshotsWithPlansShouldRoundTrip() {
        ConfigSnapshot snapshot = new ConfigSnapshot(new ConfigSnapshotHash(HASH), AGENT_KEY, TEXT, "default",
                List.of("echo"), "CHAINED", 12, 40, 40000L, Duration.ofMinutes(5), "FOLLOW_UP", 3,
                Map.of("echo", "a".repeat(64)), Map.of("skill", "c".repeat(64)),
                "AQAAAAE", "AQAAAAI");

        roundTrip(snapshot, ConfigSnapshot.class);
    }

    @Test
    void configSnapshotsWithParallelismShouldRoundTrip() {
        ConfigSnapshot snapshot = new ConfigSnapshot(new ConfigSnapshotHash(HASH), AGENT_KEY, TEXT, "default",
                List.of("echo"), "REACT", 12, 40, 40000L, Duration.ofMinutes(5), "FOLLOW_UP", 3, 1,
                Map.of("echo", "a".repeat(64)), Map.of());

        roundTrip(snapshot, ConfigSnapshot.class);
    }

    @Test
    void legacyConfigSnapshotsWithoutParallelismShouldDecodeAsTheDefault() {
        ConfigSnapshot snapshot = new ConfigSnapshot(new ConfigSnapshotHash(HASH), AGENT_KEY, TEXT, "default",
                List.of("echo"), "REACT", 12, 40, 40000L, Duration.ofMinutes(5), "FOLLOW_UP", 3,
                Map.of("echo", "a".repeat(64)));
        String legacy = codec.encode(snapshot)
                .replace(",\"parallelism\":" + AgentDefinition.DEFAULT_PARALLELISM, "");

        ConfigSnapshot decoded = codec.decode(legacy, ConfigSnapshot.class);

        assertThat(decoded.parallelism()).isEqualTo(AgentDefinition.DEFAULT_PARALLELISM);
    }

    @Test
    void newConfigSnapshotsWithChannelConfigsShouldRoundTrip() {
        ConfigSnapshot snapshot = new ConfigSnapshot(new ConfigSnapshotHash(HASH), AGENT_KEY, TEXT, "default",
                List.of("echo"), "REACT", 12, 40, 40000L, Duration.ofMinutes(5), "FOLLOW_UP", 3, 1,
                Map.of("echo", "a".repeat(64)), Map.of(), "", "", ConfigSnapshot.CURRENT_FORMAT_VERSION,
                Map.of("default", new ModelChannelConfig("default", "model-a", "high", 0.3, 1000, 40000, 80000,
                        "1")));

        ConfigSnapshot decoded = codec.decode(codec.encode(snapshot), ConfigSnapshot.class);

        assertThat(decoded).isEqualTo(snapshot);
        assertThat(decoded.formatVersion()).isEqualTo(ConfigSnapshot.CURRENT_FORMAT_VERSION);
        assertThat(decoded.channelConfigs().get("default").model()).isEqualTo("model-a");
        assertThat(decoded.channelConfigs().get("default").temperature()).isEqualTo(0.3);
    }

    @Test
    void oldConfigSnapshotsWithoutFormatVersionShouldDecodeAsLegacy() {
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt(TEXT)
                .modelChannel("default")
                .budget(new Budget(12, 40, 40000L, Duration.ofMinutes(5)))
                .build();
        ConfigSnapshot legacy = ConfigSnapshots.legacySnapshot(definition, List.of(), Map.of());
        String oldJson = codec.encode(legacy).replace(",\"formatVersion\":1,\"channelConfigs\":{}", "");

        ConfigSnapshot decoded = codec.decode(oldJson, ConfigSnapshot.class);

        assertThat(decoded.formatVersion()).isEqualTo(ConfigSnapshot.LEGACY_FORMAT_VERSION);
        assertThat(decoded.channelConfigs()).isEmpty();
        assertThat(decoded.hash()).isEqualTo(ConfigSnapshots.legacyHash(definition, Map.of()));
        assertThat(ConfigSnapshots.definition(decoded)).isEqualTo(definition);
    }

    @Test
    void phaseTwoConfigSnapshotRowShouldDecodeAsLegacyWithItsOriginalHashAndUnknownChannels() {
        ConfigSnapshot decoded = codec.decode(PhaseTwoConfigSnapshotJson.JSON, ConfigSnapshot.class);

        assertThat(decoded.hash()).isEqualTo(new ConfigSnapshotHash(PhaseTwoConfigSnapshotJson.HASH));
        assertThat(decoded.formatVersion()).isEqualTo(ConfigSnapshot.LEGACY_FORMAT_VERSION);
        assertThat(decoded.channelConfigs()).isEmpty();
        assertThat(decoded.tools()).containsExactly("lookupOrder", "writeNote");
        assertThat(codec.decode(codec.encode(decoded), ConfigSnapshot.class)).isEqualTo(decoded);
        assertThat(codec.encode(decoded)).contains("\"formatVersion\":1,\"channelConfigs\":{}");
    }

    @Test
    void legacyConfigSnapshotsWithoutPlansShouldDecodeAsEmpty() {
        ConfigSnapshot snapshot = new ConfigSnapshot(new ConfigSnapshotHash(HASH), AGENT_KEY, TEXT, "default",
                List.of("echo"), "REACT", 12, 40, 40000L, Duration.ofMinutes(5), "FOLLOW_UP", 3,
                Map.of("echo", "a".repeat(64)));
        String legacy = codec.encode(snapshot).replace(",\"chainedPlan\":\"\",\"dagPlan\":\"\"", "");

        ConfigSnapshot decoded = codec.decode(legacy, ConfigSnapshot.class);

        assertThat(decoded.chainedPlan()).isEmpty();
        assertThat(decoded.dagPlan()).isEmpty();
    }

    @Test
    void replayReportsWithConfigSourcesShouldRoundTrip() {
        ReplayReport report = new ReplayReport(new RunId("101"), new RunId("201"), new SessionId("301"),
                ReplayMode.HALF, RunStatus.COMPLETED, FinishCause.GOAL_REACHED, new Usage(3, 4), true, true, false,
                List.of(new ReplayReport.EntryDifference(0, "left", "right")),
                List.of(new ReplayReport.ToolReplay("c1", "lookup", "{\"id\":1}",
                        ReplayReport.ToolResultSource.RECORDED, ToolStatus.SUCCEEDED, ToolStatus.SUCCEEDED, true)),
                12L, null,
                List.of(new ReplayChannelConfig("default", ReplayConfigSource.HISTORICAL,
                        new ModelChannelConfig("default", "model-a", "high", 0.3, 1000, 40000, 80000, "1")),
                        new ReplayChannelConfig("backup", ReplayConfigSource.UNKNOWN,
                                ModelChannelConfig.unknown("backup"))),
                List.of("渠道有效配置未知"));

        roundTrip(report, ReplayReport.class);
    }

    @Test
    void oldReplayReportsWithoutConfigSourcesShouldDecodeWithEmptyProvenance() {
        ReplayReport report = new ReplayReport(new RunId("101"), new RunId("201"), new SessionId("301"),
                ReplayMode.FULL, RunStatus.COMPLETED, FinishCause.GOAL_REACHED, new Usage(3, 4), true, true, true,
                List.of(), List.of(), 12L, null);
        String legacy = codec.encode(report).replace(",\"channelConfigs\":[],\"limitations\":[]", "");

        ReplayReport decoded = codec.decode(legacy, ReplayReport.class);

        assertThat(decoded).isEqualTo(report);
        assertThat(decoded.channelConfigs()).isEmpty();
        assertThat(decoded.limitations()).isEmpty();
    }

    @Test
    void quotedTextShouldSurviveEscaping() {
        EntryPayload.UserMessage message = new EntryPayload.UserMessage("反斜杠 \\ 与制表符\t与表情 \uD83D\uDE00");

        roundTrip(message, EntryPayload.UserMessage.class);
    }

    @Test
    void genericJsonValuesShouldRoundTrip() {
        Map<String, Object> body = Map.of(
                "model", "gpt-test",
                "stream", true,
                "messages", List.of(Map.of("role", "user", "content", "你好")),
                "maxTokens", 128L);

        String json = codec.encode(body);

        assertThat(codec.decode(json, Map.class)).isEqualTo(body);
    }

    @Test
    void unsupportedTypesShouldBeRejected() {
        assertThatThrownBy(() -> codec.encode(new Object())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> codec.decode("{}", Object.class)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> codec.decode("{", EntryPayload.UserMessage.class))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 编码后再解码，断言与输入完全相等。
     *
     * @param value 输入对象
     * @param type  目标类型
     * @param <T>   目标类型
     */
    private <T> void roundTrip(T value, Class<T> type) {
        String json = codec.encode(value);

        assertThat(codec.decode(json, type)).as("往返结果").isEqualTo(value);
    }
}
