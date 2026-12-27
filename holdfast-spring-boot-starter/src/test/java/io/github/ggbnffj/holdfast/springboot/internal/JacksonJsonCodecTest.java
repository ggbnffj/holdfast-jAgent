package io.github.ggbnffj.holdfast.springboot.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ResumeCause;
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

    private static ConfigSnapshot snapshotWith(ModelChannelConfig config) {
        return new ConfigSnapshot(new ConfigSnapshotHash(PhaseTwoConfigSnapshotJson.HASH), "assistant",
                "你是业务助理。", "default", List.of(), "REACT", 8, 20, 40000L, Duration.ofMinutes(5), "FOLLOW_UP", 3,
                4, Map.of(), Map.of(), "", "", ConfigSnapshot.CURRENT_FORMAT_VERSION, Map.of("default", config));
    }
}
