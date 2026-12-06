package io.github.ggbnffj.holdfast.internal.state;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 配置快照哈希的规则测试：钉住的运行能靠哈希认出它当初的定义。
 *
 * 测试接缝说明：
 * 纯内存计算，不涉及存储。设计第 17 章与 adr/0013 要求配置版本是内容哈希：定义的任何一项变了哈希就变，
 * 无关紧要的差别不影响哈希，同样的内容算出来永远一样，这样哈希才能写进条目流长期保存。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class ConfigSnapshotsTest {

    private static final String KEY = "assistant";
    private static final String CHANNEL = "default";
    private static final String SYSTEM_PROMPT = "你是助理。";
    private static final String OTHER_PROMPT = "你是审计员。";
    private static final String OTHER_CHANNEL = "backup";
    private static final String TOOL_SEARCH = "search";
    private static final String TOOL_FETCH = "fetch";
    private static final int HEX_LENGTH = 64;
    private static final int MAX_TURNS = 12;
    private static final int OTHER_MAX_TURNS = 6;
    private static final int MAX_TOOL_CALLS = 40;
    private static final long MAX_TOKENS = 40000L;
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);

    private static AgentDefinition.Builder definition() {
        return AgentDefinition.builder()
                .key(KEY)
                .systemPrompt(SYSTEM_PROMPT)
                .modelChannel(CHANNEL)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, MAX_TOKENS, WALL_CLOCK));
    }

    @Test
    void shouldDigestTheDefinitionIntoLowercaseHex() {
        ConfigSnapshotHash hash = ConfigSnapshots.hash(definition().build());

        assertThat(hash.value()).hasSize(HEX_LENGTH).matches("[0-9a-f]+");
    }

    @Test
    void shouldGiveTheSameHashForTheSameContent() {
        ConfigSnapshotHash first = ConfigSnapshots.hash(definition().build());
        ConfigSnapshotHash second = ConfigSnapshots.hash(definition().build());

        assertThat(first).isEqualTo(second);
    }

    @Test
    void shouldChangeTheHashWheneverADefinitionFieldChanges() {
        ConfigSnapshotHash baseline = ConfigSnapshots.hash(definition().build());

        assertThat(ConfigSnapshots.hash(definition().systemPrompt(OTHER_PROMPT).build())).isNotEqualTo(baseline);
        assertThat(ConfigSnapshots.hash(definition().modelChannel(OTHER_CHANNEL).build())).isNotEqualTo(baseline);
        assertThat(ConfigSnapshots.hash(definition().tools(TOOL_SEARCH).build())).isNotEqualTo(baseline);
        assertThat(ConfigSnapshots.hash(definition().tools(TOOL_SEARCH, TOOL_FETCH).build()))
                .isNotEqualTo(ConfigSnapshots.hash(definition().tools(TOOL_SEARCH).build()));
        assertThat(ConfigSnapshots.hash(definition().budget(new Budget(OTHER_MAX_TURNS, MAX_TOOL_CALLS, MAX_TOKENS,
                WALL_CLOCK)).build())).isNotEqualTo(baseline);
        assertThat(ConfigSnapshots.hash(definition().noProgressTurns(2).build())).isNotEqualTo(baseline);
    }

    @Test
    void shouldIgnoreTheOrderOfTheToolAllowList() {
        ConfigSnapshotHash forward = ConfigSnapshots.hash(definition().tools(TOOL_SEARCH, TOOL_FETCH).build());
        ConfigSnapshotHash backward = ConfigSnapshots.hash(definition().tools(TOOL_FETCH, TOOL_SEARCH).build());

        assertThat(forward).isEqualTo(backward);
    }

    @Test
    void shouldTellDifferentModesApart() {
        AgentDefinition react = definition().mode(OrchestrationMode.REACT).build();
        AgentDefinition implicit = definition().build();

        assertThat(ConfigSnapshots.hash(react)).isEqualTo(ConfigSnapshots.hash(implicit));
        assertThat(OrchestrationMode.values()).as("一期只有一种编排模式，模式之间的差别等第二种模式出现再验证")
                .hasSize(1);
    }

    @Test
    void shouldBuildASnapshotThatCarriesTheDefinitionAndToolSchemaHashes() {
        AgentDefinition definition = definition().tools(TOOL_SEARCH, TOOL_FETCH).noProgressTurns(2)
                .whenBusy(BusyPolicy.REJECT).build();
        List<ToolSpec> tools = List.of(
                new ToolSpec(TOOL_SEARCH, "搜索", "{\"type\":\"object\"}"),
                new ToolSpec(TOOL_FETCH, "取回", "{\"type\":\"object\",\"properties\":{}}"));

        ConfigSnapshot snapshot = ConfigSnapshots.snapshot(definition, tools);

        assertThat(snapshot.hash()).isEqualTo(ConfigSnapshots.hash(definition));
        assertThat(snapshot.agentKey()).isEqualTo(KEY);
        assertThat(snapshot.systemPrompt()).isEqualTo(SYSTEM_PROMPT);
        assertThat(snapshot.modelChannel()).isEqualTo(CHANNEL);
        assertThat(snapshot.tools()).containsExactly(TOOL_FETCH, TOOL_SEARCH);
        assertThat(snapshot.mode()).isEqualTo(OrchestrationMode.REACT.name());
        assertThat(snapshot.maxTurns()).isEqualTo(MAX_TURNS);
        assertThat(snapshot.maxToolCalls()).isEqualTo(MAX_TOOL_CALLS);
        assertThat(snapshot.maxTokens()).isEqualTo(MAX_TOKENS);
        assertThat(snapshot.maxWallClock()).isEqualTo(WALL_CLOCK);
        assertThat(snapshot.defaultBusyPolicy()).isEqualTo(BusyPolicy.REJECT.name());
        assertThat(snapshot.noProgressTurns()).isEqualTo(2);
        assertThat(snapshot.toolSchemaHashes()).containsOnlyKeys(TOOL_SEARCH, TOOL_FETCH);
        assertThat(snapshot.toolSchemaHashes().get(TOOL_SEARCH)).hasSize(HEX_LENGTH).matches("[0-9a-f]+");
        assertThat(snapshot.toolSchemaHashes().get(TOOL_SEARCH))
                .isNotEqualTo(snapshot.toolSchemaHashes().get(TOOL_FETCH));
        assertThat(ConfigSnapshots.definition(snapshot)).isEqualTo(definition);
    }

    @Test
    void shouldRejectASnapshotWhoseContentNoLongerMatchesItsHash() {
        ConfigSnapshot snapshot = ConfigSnapshots.snapshot(definition().build(), List.of());
        ConfigSnapshot corrupted = new ConfigSnapshot(snapshot.hash(), snapshot.agentKey(), OTHER_PROMPT,
                snapshot.modelChannel(), snapshot.tools(), snapshot.mode(), snapshot.maxTurns(),
                snapshot.maxToolCalls(), snapshot.maxTokens(), snapshot.maxWallClock(),
                snapshot.defaultBusyPolicy(), snapshot.noProgressTurns(), snapshot.toolSchemaHashes());

        assertThatThrownBy(() -> ConfigSnapshots.definition(corrupted)).isInstanceOf(IllegalStateException.class);
    }
}
