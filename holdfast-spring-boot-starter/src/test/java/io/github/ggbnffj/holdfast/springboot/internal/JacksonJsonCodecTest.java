package io.github.ggbnffj.holdfast.springboot.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ResumeCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayChannelConfig;
import io.github.ggbnffj.holdfast.replay.ReplayConfigSource;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.testing.PhaseTwoConfigSnapshotJson;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Jackson 编解码器的条目与配置快照兼容性：一期没有 cause 字段的续跑条目必须能读成接管；
 * 二期没有格式版本与渠道配置字段的配置快照必须能读成旧格式。
 *
 * 测试接缝说明：用与自动装配相同的对象映射器配置构造编解码器，不启动 Spring。生产里 JDBC 存储持久化配置快照
 * 用的就是它，二期写下的快照把哈希编码成 {"value":"..."} 对象、时长按 JavaTime 模块编码，没有格式版本与渠道配置字段。
 *
 * @author liushuo
 * @date 2026/12/08
 */
class JacksonJsonCodecTest {

    /** 与自动装配一致：在默认映射器上注册 JavaTime 模块。 */
    private final JacksonJsonCodec codec = new JacksonJsonCodec(
            new ObjectMapper().registerModule(new JavaTimeModule()));

    @Test
    void shouldMigrateALegacyRunResumedPayloadToTakeover() {
        EntryPayload.RunResumed legacy = codec.decode("{}", EntryPayload.RunResumed.class);

        assertThat(legacy.cause()).isEqualTo(ResumeCause.TAKEOVER);
    }

    @Test
    void shouldReadTheResumeCauseWhenItIsPresent() {
        EntryPayload.RunResumed signaled = codec.decode("{\"cause\":\"SIGNAL\"}",
                EntryPayload.RunResumed.class);

        assertThat(signaled.cause()).isEqualTo(ResumeCause.SIGNAL);
    }

    @Test
    void shouldRoundTripANewFormatConfigSnapshotWithChannelConfigs() {
        ModelChannelConfig omitted = new ModelChannelConfig("backup", "model-b", null, null, null, 8_000, 16_000, "1");
        ConfigSnapshot snapshot = new ConfigSnapshot(new ConfigSnapshotHash(PhaseTwoConfigSnapshotJson.HASH),
                "assistant", "你是业务助理。", "default", List.of("lookupOrder"), "REACT", 8, 20, 40000L,
                Duration.ofMinutes(5), "FOLLOW_UP", 3, 4, Map.of("lookupOrder", "a".repeat(64)), Map.of(), "", "",
                ConfigSnapshot.CURRENT_FORMAT_VERSION, Map.of(
                        "default", new ModelChannelConfig("default", "model-a", "high", 0.3, 1000, 40_000, 80_000, "1"),
                        "backup", omitted));

        ConfigSnapshot decoded = codec.decode(codec.encode(snapshot), ConfigSnapshot.class);

        assertThat(decoded).isEqualTo(snapshot);
        assertThat(decoded.formatVersion()).isEqualTo(ConfigSnapshot.CURRENT_FORMAT_VERSION);
        assertThat(decoded.channelConfigs().keySet()).containsExactly("backup", "default");
        assertThat(decoded.channelConfigs().get("default").temperature()).isEqualTo(0.3);
        assertThat(decoded.channelConfigs().get("backup").reasoningEffort()).isNull();
        assertThat(codec.encode(snapshot)).contains("\"formatVersion\":2").contains("\"channelConfigs\":{")
                .doesNotContain("apiKey", "Authorization", "baseUrl");
    }

    @Test
    void shouldKeepZeroTemperatureAndTellItFromOmittedAcrossRoundTrips() {
        ConfigSnapshot zero = snapshotWith(new ModelChannelConfig("default", "model-a", null, 0.0, null, 40_000,
                80_000, "1"));
        ConfigSnapshot omitted = snapshotWith(new ModelChannelConfig("default", "model-a", null, null, null, 40_000,
                80_000, "1"));

        ConfigSnapshot decodedZero = codec.decode(codec.encode(zero), ConfigSnapshot.class);
        ConfigSnapshot decodedOmitted = codec.decode(codec.encode(omitted), ConfigSnapshot.class);

        assertThat(decodedZero).isEqualTo(zero);
        assertThat(decodedZero.channelConfigs().get("default").temperature()).isZero();
        assertThat(decodedOmitted.channelConfigs().get("default").temperature()).isNull();
        assertThat(codec.encode(decodedZero)).contains("\"temperature\":0.0");
        assertThat(codec.encode(decodedOmitted)).contains("\"temperature\":null");
    }

    @Test
    void shouldDecodeAPhaseTwoConfigSnapshotRowAsLegacyWithoutInventingChannelConfigs() {
        String legacy = PhaseTwoConfigSnapshotJson.JSON.replace("\"hash\":\"" + PhaseTwoConfigSnapshotJson.HASH + "\"",
                "\"hash\":{\"value\":\"" + PhaseTwoConfigSnapshotJson.HASH + "\"}");
        ConfigSnapshot decoded = codec.decode(legacy, ConfigSnapshot.class);

        assertThat(decoded.hash()).isEqualTo(new ConfigSnapshotHash(PhaseTwoConfigSnapshotJson.HASH));
        assertThat(decoded.formatVersion()).isEqualTo(ConfigSnapshot.LEGACY_FORMAT_VERSION);
        assertThat(decoded.channelConfigs()).isEmpty();
        assertThat(decoded.maxWallClock()).isEqualTo(Duration.ofMinutes(5));
        assertThat(decoded.toolSchemaHashes()).containsEntry("lookupOrder", "schema-lookup-1");
        assertThat(codec.decode(codec.encode(decoded), ConfigSnapshot.class)).isEqualTo(decoded);
    }

    @Test
    void shouldRoundTripAReplayReportWithConfigSourcesAndLimitations() {
        ReplayReport report = new ReplayReport(new RunId("2002"), new RunId("replay-9001"),
                new SessionId("replay-session-9001"), ReplayMode.HALF, RunStatus.COMPLETED, FinishCause.GOAL_REACHED,
                new Usage(80, 0), true, true, false, List.of(), List.of(), 25L, null,
                List.of(new ReplayChannelConfig("default", ReplayConfigSource.CANDIDATE,
                        new ModelChannelConfig("default", "model-c", "low", 0.7, 2000, 40_000, 80_000, "1"))),
                List.of("渠道有效配置未知"));

        ReplayReport decoded = codec.decode(codec.encode(report), ReplayReport.class);

        assertThat(decoded).isEqualTo(report);
        assertThat(decoded.channelConfigs()).singleElement().satisfies(config -> {
            assertThat(config.source()).isEqualTo(ReplayConfigSource.CANDIDATE);
            assertThat(config.config().model()).isEqualTo("model-c");
            assertThat(config.config().temperature()).isEqualTo(0.7);
        });
    }

    @Test
    void shouldDecodeAPhaseTwoReplayReportWithoutConfigSources() {
        String legacy = "{\"originalRunId\":{\"value\":\"2002\"},\"replayRunId\":{\"value\":\"replay-9001\"},"
                + "\"replaySessionId\":{\"value\":\"replay-session-9001\"},\"mode\":\"FULL\","
                + "\"status\":\"COMPLETED\",\"finishCause\":\"GOAL_REACHED\","
                + "\"usage\":{\"inputTokens\":80,\"outputTokens\":0},\"configHashMatched\":true,"
                + "\"skillHashMatched\":true,\"entriesMatch\":true,\"entryDifferences\":[],\"toolCalls\":[],"
                + "\"elapsedMillis\":25}";

        ReplayReport decoded = codec.decode(legacy, ReplayReport.class);

        assertThat(decoded.originalRunId()).isEqualTo(new RunId("2002"));
        assertThat(decoded.mode()).isEqualTo(ReplayMode.FULL);
        assertThat(decoded.entriesMatch()).isTrue();
        assertThat(decoded.channelConfigs()).isEmpty();
        assertThat(decoded.limitations()).isEmpty();
    }

    private static ConfigSnapshot snapshotWith(ModelChannelConfig config) {
        return new ConfigSnapshot(new ConfigSnapshotHash(PhaseTwoConfigSnapshotJson.HASH), "assistant",
                "你是业务助理。", "default", List.of(), "REACT", 8, 20, 40000L, Duration.ofMinutes(5), "FOLLOW_UP", 3,
                4, Map.of(), Map.of(), "", "", ConfigSnapshot.CURRENT_FORMAT_VERSION, Map.of("default", config));
    }
}
