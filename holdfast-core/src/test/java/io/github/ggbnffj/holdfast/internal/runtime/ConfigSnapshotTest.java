package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.RecordComponent;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 配置快照的端到端契约：启动时落快照、运行钉住哈希、配置改变后仍能按哈希取回旧定义。
 *
 * 测试接缝说明：
 * 内核启动即把每个智能体定义的规范化快照写进存储；用例从存储直接读回快照，核对字段与工具参数结构哈希。
 * 第二个内核用同一份存储、不同的提示词启动，模拟配置变更；旧运行钉住的哈希必须仍能取回旧定义。
 * 执行器是手动的，运行停在排队中，不发模型请求。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(30)
class ConfigSnapshotTest {

    private static final String AGENT_KEY = "assistant";
    private static final String CALLER = "alice";
    private static final String CHANNEL = "default";
    private static final String QUESTION = "你好";
    private static final String PROMPT = "你是助理。";
    private static final String OTHER_PROMPT = "你是审计员。";
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);
    private static final long TOKEN_BUDGET = 40000L;
    private static final int MAX_TURNS = 12;
    private static final int MAX_TOOL_CALLS = 40;
    private static final String HEX = "0123456789abcdef";
    private static final int HEX_LENGTH = 64;

    /** 凭据、授权头与端点地址一类的字段名；配置快照的词汇里不允许出现。 */
    private static final Pattern SENSITIVE_COMPONENT =
            Pattern.compile("(?i).*(api.?key|password|secret|authorization|credential|base.?url|endpoint).*");

    private final VirtualClock clock = new VirtualClock();
    private final ManualExecutor executor = new ManualExecutor();
    private final ScriptedFakeModel model = new ScriptedFakeModel();
    private final FakeTools tools = new FakeTools();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    @Test
    void shouldStoreAConfigSnapshotForEachAgentAtStartup() {
        AgentDefinition definition = definition(PROMPT);
        Kernel kernel = kernel(definition);

        ConfigSnapshot snapshot = store.configSnapshot(ConfigSnapshots.hash(definition)).orElseThrow();

        assertThat(snapshot.agentKey()).isEqualTo(AGENT_KEY);
        assertThat(snapshot.systemPrompt()).isEqualTo(PROMPT);
        assertThat(snapshot.modelChannel()).isEqualTo(CHANNEL);
        assertThat(snapshot.tools()).containsExactly("echo");
        assertThat(snapshot.mode()).isEqualTo("REACT");
        assertThat(snapshot.maxTurns()).isEqualTo(MAX_TURNS);
        assertThat(snapshot.maxToolCalls()).isEqualTo(MAX_TOOL_CALLS);
        assertThat(snapshot.maxTokens()).isEqualTo(TOKEN_BUDGET);
        assertThat(snapshot.maxWallClock()).isEqualTo(WALL_CLOCK);
        assertThat(snapshot.defaultBusyPolicy()).isEqualTo("FOLLOW_UP");
        assertThat(snapshot.noProgressTurns()).isEqualTo(AgentDefinition.DEFAULT_NO_PROGRESS_TURNS);
        assertThat(snapshot.parallelism()).isEqualTo(AgentDefinition.DEFAULT_PARALLELISM);
        assertThat(snapshot.toolSchemaHashes()).containsOnlyKeys("echo");
        for (ToolSpec spec : kernel.toolSpecs(definition)) {
            assertThat(snapshot.toolSchemaHashes().get(spec.name())).isEqualTo(sha256(spec.parametersJson()));
        }
    }

    @Test
    void shouldNotWriteTheSameSnapshotAgainOnTheNextStartup() {
        AgentDefinition definition = definition(PROMPT);
        kernel(definition);
        int saves = store.configSaves();

        kernel(definition);

        assertThat(store.configSaves()).isEqualTo(saves);
    }

    @Test
    void shouldPinTheRunToTheConfigHashAndRetrieveTheOldSnapshotAfterTheConfigChanges() {
        AgentDefinition first = definition(PROMPT);
        Kernel firstKernel = kernel(first);
        AgentSession session = firstKernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(QUESTION));
        ConfigSnapshotHash pinned = ConfigSnapshots.hash(first);

        RunRecord record = store.run(handle.runId()).orElseThrow();
        assertThat(record.configHash()).isEqualTo(pinned);
        assertThat(store.configSnapshot(pinned)).isPresent();

        AgentDefinition second = definition(OTHER_PROMPT);
        Kernel secondKernel = kernel(second);

        assertThat(secondKernel.definition(pinned)).isEqualTo(first);
        assertThat(secondKernel.definition(ConfigSnapshots.hash(second))).isEqualTo(second);
    }

    @Test
    void shouldStoreChannelEffectiveConfigInNewFormatSnapshotWithoutSecrets() {
        ModelChannelConfig config = new ModelChannelConfig(CHANNEL, "model-a", "high", 0.3, 1000, 40_000, 80_000,
                "1");
        AgentDefinition definition = definition(PROMPT);
        kernel(definition, config);

        ConfigSnapshotHash hash = ConfigSnapshots.hash(definition, Map.of(), Map.of(CHANNEL, config));
        ConfigSnapshot snapshot = store.configSnapshot(hash).orElseThrow();
        String json = new SimpleJsonCodec().encode(snapshot);

        assertThat(snapshot.formatVersion()).isEqualTo(ConfigSnapshot.CURRENT_FORMAT_VERSION);
        assertThat(snapshot.channelConfigs()).containsOnlyKeys(CHANNEL);
        assertThat(snapshot.channelConfigs().get(CHANNEL)).isEqualTo(config);
        assertThat(snapshot.hash()).isEqualTo(hash);
        assertThat(ConfigSnapshots.definition(snapshot)).isEqualTo(definition);
        Map<String, Object> encoded = new SimpleJsonCodec().decode(json, Map.class);
        assertThat(encoded).containsOnlyKeys("hash", "agentKey", "systemPrompt", "modelChannel", "tools", "mode",
                "maxTurns", "maxToolCalls", "maxTokens", "maxWallClock", "defaultBusyPolicy", "noProgressTurns",
                "parallelism", "toolSchemaHashes", "skillHashes", "chainedPlan", "dagPlan", "formatVersion",
                "channelConfigs");
        assertThat(encoded.get("formatVersion")).isEqualTo(2L);
        Map<String, Object> channelConfigs = castMap(encoded.get("channelConfigs"));
        assertThat(channelConfigs).containsOnlyKeys(CHANNEL);
        assertThat(channelConfigs.get(CHANNEL)).isEqualTo(Map.of(
                "channel", CHANNEL, "model", "model-a", "reasoningEffort", "high", "temperature", 0.3,
                "maxOutputTokens", 1000L, "contextWindowTokens", 40_000L, "inputCharBudget", 80_000L,
                "projectionStrategyVersion", "1"));
    }

    /**
     * 把解码出来的对象当作映射。
     *
     * @param value 解码出来的对象
     * @return 映射
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> castMap(Object value) {
        return (Map<String, Object>) value;
    }

    @Test
    void shouldKeepCredentialsAndEndpointsOutOfTheSnapshotVocabulary() {
        assertThat(recordComponents(ConfigSnapshot.class)).containsExactly("hash", "agentKey", "systemPrompt",
                "modelChannel", "tools", "mode", "maxTurns", "maxToolCalls", "maxTokens", "maxWallClock",
                "defaultBusyPolicy", "noProgressTurns", "parallelism", "toolSchemaHashes", "skillHashes",
                "chainedPlan", "dagPlan", "formatVersion", "channelConfigs");
        assertThat(recordComponents(ModelChannelConfig.class)).containsExactly("channel", "model", "reasoningEffort",
                "temperature", "maxOutputTokens", "contextWindowTokens", "inputCharBudget",
                "projectionStrategyVersion");
        assertThat(recordComponents(ConfigSnapshot.class)).noneMatch(ConfigSnapshotTest::looksSensitive);
        assertThat(recordComponents(ModelChannelConfig.class)).noneMatch(ConfigSnapshotTest::looksSensitive);
    }

    @Test
    void shouldKeepTheSameHashWhenChannelConfigIsUnchanged() {
        ModelChannelConfig config = new ModelChannelConfig(CHANNEL, "model-a", "high", 0.3, 1000, 40_000, 80_000,
                "1");
        AgentDefinition definition = definition(PROMPT);
        kernel(definition, config);
        ConfigSnapshotHash first = ConfigSnapshots.hash(definition, Map.of(), Map.of(CHANNEL, config));

        Kernel restarted = kernel(definition, new ModelChannelConfig(CHANNEL, "model-a", " HIGH ", 0.30, 1000, 40000,
                80000, " 1 "));
        ConfigSnapshotHash second = ConfigSnapshots.hash(definition, Map.of(), Map.of(CHANNEL, config));

        assertThat(second).isEqualTo(first);
        assertThat(restarted.definition(first)).isEqualTo(definition);
        assertThat(store.configSnapshot(first).orElseThrow().channelConfigs().get(CHANNEL)).isEqualTo(config);
    }

    @Test
    void shouldGiveDifferentHashesWhenChannelConfigChangesAndKeepBothSnapshots() {
        ModelChannelConfig firstConfig = new ModelChannelConfig(CHANNEL, "model-a", "high", 0.3, 1000, 40_000, 80_000,
                "1");
        ModelChannelConfig secondConfig = new ModelChannelConfig(CHANNEL, "model-b", null, 0.0, 500, 8_000, 16_000,
                "1");
        AgentDefinition definition = definition(PROMPT);
        kernel(definition, firstConfig);
        ConfigSnapshotHash firstHash = ConfigSnapshots.hash(definition, Map.of(), Map.of(CHANNEL, firstConfig));

        Kernel secondKernel = kernel(definition, secondConfig);
        ConfigSnapshotHash secondHash = ConfigSnapshots.hash(definition, Map.of(), Map.of(CHANNEL, secondConfig));

        assertThat(secondHash).isNotEqualTo(firstHash);
        assertThat(store.configSnapshot(firstHash)).isPresent();
        assertThat(store.configSnapshot(secondHash)).isPresent();
        assertThat(secondKernel.definition(firstHash)).isEqualTo(definition);
        assertThat(secondKernel.definition(secondHash)).isEqualTo(definition);
        assertThat(store.configSnapshot(firstHash).orElseThrow().channelConfigs().get(CHANNEL)).isEqualTo(firstConfig);
        assertThat(store.configSnapshot(secondHash).orElseThrow().channelConfigs().get(CHANNEL))
                .isEqualTo(secondConfig);
    }

    /**
     * 造一个内核；智能体、渠道、工具与执行器由用例字段提供。
     *
     * @param definition 智能体定义
     * @return 内核
     */
    private Kernel kernel(AgentDefinition definition) {
        return kernel(definition, null);
    }

    /**
     * 造一个带渠道有效配置的内核。
     *
     * @param definition 智能体定义
     * @param config     渠道有效配置，为空时不登记描述符
     * @return 内核
     */
    private Kernel kernel(AgentDefinition definition, ModelChannelConfig config) {
        Kernel.Builder builder = Kernel.builder()
                .executionStore(store)
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(tools)
                .model(CHANNEL, model)
                .agent(definition);
        if (config != null) {
            builder.channelConfig(config);
        }
        return builder.build();
    }

    /**
     * 一套最小可用的智能体定义。
     *
     * @param prompt 系统提示词
     * @return 智能体定义
     */
    private static AgentDefinition definition(String prompt) {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt(prompt)
                .modelChannel(CHANNEL)
                .tools("echo")
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 一个记录类型的组件名，按声明顺序。
     *
     * @param type 记录类型
     * @return 组件名列表
     */
    private static List<String> recordComponents(Class<? extends Record> type) {
        return Arrays.stream(type.getRecordComponents()).map(RecordComponent::getName).toList();
    }

    /**
     * 组件名看起来像凭据、授权头或端点地址：这些内容不允许出现在配置快照的词汇里。
     *
     * @param component 组件名
     * @return 像敏感字段时为 true
     */
    private static boolean looksSensitive(String component) {
        return SENSITIVE_COMPONENT.matcher(component).matches();
    }

    /**
     * 独立算一遍工具参数结构的 SHA-256，避免与实现共用同一段代码。
     *
     * @param text 参数结构文本
     * @return 小写十六进制摘要
     */
    private static String sha256(String text) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(digest.length * 2);
            for (byte value : digest) {
                int raw = value & 0xFF;
                hex.append(HEX.charAt(raw >>> 4)).append(HEX.charAt(raw & 0xF));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException(exception);
        }
    }
}
