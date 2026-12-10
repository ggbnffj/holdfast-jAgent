package io.github.ggbnffj.holdfast.internal.state;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
        assertThat(ConfigSnapshots.hash(definition().parallelism(1).build())).isNotEqualTo(baseline);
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
        assertThat(OrchestrationMode.values()).containsExactly(OrchestrationMode.REACT,
                OrchestrationMode.CHAINED, OrchestrationMode.DAG);
    }

    @Test
    void shouldDigestTheContentOfAChainedDefinition() {
        AgentDefinition first = definition().tools(TOOL_SEARCH).mode(OrchestrationMode.CHAINED)
                .chained(chained("判断能否继续", ChainedDefinition.InvalidGatePolicy.STAY, false)).build();
        AgentDefinition same = definition().tools(TOOL_SEARCH).mode(OrchestrationMode.CHAINED)
                .chained(chained("判断能否继续", ChainedDefinition.InvalidGatePolicy.STAY, false)).build();
        AgentDefinition otherPolicy = definition().tools(TOOL_SEARCH).mode(OrchestrationMode.CHAINED)
                .chained(chained("判断能否继续", ChainedDefinition.InvalidGatePolicy.FAIL, false)).build();
        AgentDefinition otherSkippable = definition().tools(TOOL_SEARCH).mode(OrchestrationMode.CHAINED)
                .chained(chained("判断能否继续", ChainedDefinition.InvalidGatePolicy.STAY, true)).build();
        AgentDefinition otherGate = definition().tools(TOOL_SEARCH).mode(OrchestrationMode.CHAINED)
                .chained(chained("换一个判断", ChainedDefinition.InvalidGatePolicy.STAY, false)).build();

        assertThat(ConfigSnapshots.hash(first)).isEqualTo(ConfigSnapshots.hash(same));
        assertThat(ConfigSnapshots.hash(first)).isNotEqualTo(ConfigSnapshots.hash(otherPolicy));
        assertThat(ConfigSnapshots.hash(first)).isNotEqualTo(ConfigSnapshots.hash(otherSkippable));
        assertThat(ConfigSnapshots.hash(first)).isNotEqualTo(ConfigSnapshots.hash(otherGate));
    }

    @Test
    void shouldDigestTheContentOfADagDefinition() {
        AgentDefinition first = definition().mode(OrchestrationMode.DAG).dag(dag("draft", 0)).build();
        AgentDefinition same = definition().mode(OrchestrationMode.DAG).dag(dag("draft", 0)).build();
        AgentDefinition otherOutput = definition().mode(OrchestrationMode.DAG).dag(dag("summary", 0)).build();
        AgentDefinition otherRetries = definition().mode(OrchestrationMode.DAG).dag(dag("draft", 2)).build();

        assertThat(ConfigSnapshots.hash(first)).isEqualTo(ConfigSnapshots.hash(same));
        assertThat(ConfigSnapshots.hash(first)).isNotEqualTo(ConfigSnapshots.hash(otherOutput));
        assertThat(ConfigSnapshots.hash(first)).isNotEqualTo(ConfigSnapshots.hash(otherRetries));
    }

    @Test
    void shouldTellAChainedDefinitionAndADagDefinitionApart() {
        AgentDefinition chained = definition().tools(TOOL_SEARCH).mode(OrchestrationMode.CHAINED)
                .chained(chained("判断能否继续", ChainedDefinition.InvalidGatePolicy.STAY, false)).build();
        AgentDefinition dag = definition().mode(OrchestrationMode.DAG).dag(dag("draft", 0)).build();
        AgentDefinition react = definition().build();

        assertThat(ConfigSnapshots.hash(chained)).isNotEqualTo(ConfigSnapshots.hash(dag));
        assertThat(ConfigSnapshots.hash(chained)).isNotEqualTo(ConfigSnapshots.hash(react));
        assertThat(ConfigSnapshots.hash(dag)).isNotEqualTo(ConfigSnapshots.hash(react));
    }

    /**
     * 造一份两阶段的链式定义，门槛指向第二个阶段。
     *
     * @param gateInstruction 门槛指令
     * @param policy          无效输出策略
     * @param skippable       第二个阶段是否可跳过
     * @return 链式定义
     */
    private static ChainedDefinition chained(String gateInstruction, ChainedDefinition.InvalidGatePolicy policy,
            boolean skippable) {
        ChainedDefinition.Gate gate = new ChainedDefinition.Gate(gateInstruction, Set.of("collect"), policy);
        return new ChainedDefinition(List.of(
                new ChainedDefinition.Stage("understand", CHANNEL, "理解需求", Set.of(), gate, false),
                new ChainedDefinition.Stage("collect", CHANNEL, "收集信息", Set.of(TOOL_SEARCH), null, skippable)));
    }

    /**
     * 造一份只有一个模型节点的 DAG 定义。
     *
     * @param outputKey  节点输出键
     * @param maxRetries 重试次数
     * @return DAG 定义
     */
    private static DagDefinition dag(String outputKey, int maxRetries) {
        DagDefinition.Node node = new DagDefinition.Node("draft", DagDefinition.NodeType.MODEL, CHANNEL,
                Map.of("$goal", "goal"), outputKey, false, null, maxRetries, null);
        return new DagDefinition(List.of(node), List.of());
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
        assertThat(snapshot.parallelism()).isEqualTo(AgentDefinition.DEFAULT_PARALLELISM);
        assertThat(snapshot.toolSchemaHashes()).containsOnlyKeys(TOOL_SEARCH, TOOL_FETCH);
        assertThat(snapshot.toolSchemaHashes().get(TOOL_SEARCH)).hasSize(HEX_LENGTH).matches("[0-9a-f]+");
        assertThat(snapshot.toolSchemaHashes().get(TOOL_SEARCH))
                .isNotEqualTo(snapshot.toolSchemaHashes().get(TOOL_FETCH));
        assertThat(snapshot.chainedPlan()).isEmpty();
        assertThat(snapshot.dagPlan()).isEmpty();
        assertThat(ConfigSnapshots.definition(snapshot)).isEqualTo(definition);
    }

    @Test
    void shouldCarryAChainedDefinitionInTheSnapshot() {
        AgentDefinition definition = definition().tools(TOOL_SEARCH).mode(OrchestrationMode.CHAINED)
                .chained(chained("判断能否继续", ChainedDefinition.InvalidGatePolicy.STAY, true)).build();
        ConfigSnapshot snapshot = ConfigSnapshots.snapshot(definition,
                List.of(new ToolSpec(TOOL_SEARCH, "搜索", "{\"type\":\"object\"}")));

        assertThat(snapshot.chainedPlan()).isNotBlank();
        assertThat(snapshot.dagPlan()).isEmpty();

        AgentDefinition restored = ConfigSnapshots.definition(snapshot);

        assertThat(restored).isEqualTo(definition);
        assertThat(restored.chained().stages()).extracting(ChainedDefinition.Stage::name)
                .containsExactly("understand", "collect");
        assertThat(restored.chained().stages().get(0).gate().onInvalid())
                .isEqualTo(ChainedDefinition.InvalidGatePolicy.STAY);
        assertThat(ConfigSnapshots.hash(restored)).isEqualTo(snapshot.hash());
    }

    @Test
    void shouldCarryADagDefinitionInTheSnapshot() {
        DagDefinition.Node model = new DagDefinition.Node("draft", DagDefinition.NodeType.MODEL, CHANNEL,
                Map.of("$goal", "goal"), "draft", false, Duration.ofSeconds(30), 1,
                new Budget(2, 3, 400L, Duration.ofSeconds(10)));
        DagDefinition.Node tool = new DagDefinition.Node("fetch", DagDefinition.NodeType.TOOL, TOOL_SEARCH,
                Map.of("draft", "draft"), "docs", true, null, 0, null);
        DagDefinition dag = new DagDefinition(List.of(model, tool), List.of(new DagDefinition.Edge("draft", "fetch")));
        AgentDefinition definition = definition().tools(TOOL_SEARCH).mode(OrchestrationMode.DAG).dag(dag).build();
        ConfigSnapshot snapshot = ConfigSnapshots.snapshot(definition,
                List.of(new ToolSpec(TOOL_SEARCH, "搜索", "{\"type\":\"object\"}")));

        assertThat(snapshot.dagPlan()).isNotBlank();
        assertThat(snapshot.chainedPlan()).isEmpty();

        AgentDefinition restored = ConfigSnapshots.definition(snapshot);

        assertThat(restored).isEqualTo(definition);
        assertThat(restored.dag().nodes()).extracting(DagDefinition.Node::id).containsExactly("draft", "fetch");
        assertThat(restored.dag().edges()).containsExactly(new DagDefinition.Edge("draft", "fetch"));
        assertThat(restored.dag().nodes().get(0).timeout()).isEqualTo(Duration.ofSeconds(30));
        assertThat(restored.dag().nodes().get(0).budget()).isEqualTo(new Budget(2, 3, 400L, Duration.ofSeconds(10)));
        assertThat(ConfigSnapshots.hash(restored)).isEqualTo(snapshot.hash());
    }

    @Test
    void shouldKeepTheParallelismAcrossTheSnapshotRoundTrip() {
        AgentDefinition definition = definition().mode(OrchestrationMode.DAG).dag(dag("draft", 0)).parallelism(1)
                .build();
        ConfigSnapshot snapshot = ConfigSnapshots.snapshot(definition, List.of());

        assertThat(snapshot.parallelism()).isEqualTo(1);

        AgentDefinition restored = ConfigSnapshots.definition(snapshot);

        assertThat(restored.parallelism()).isEqualTo(1);
        assertThat(restored).isEqualTo(definition);
        assertThat(ConfigSnapshots.hash(restored)).isEqualTo(snapshot.hash());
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
