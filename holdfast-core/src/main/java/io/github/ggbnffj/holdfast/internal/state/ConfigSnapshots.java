package io.github.ggbnffj.holdfast.internal.state;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.ChainedDefinition;
import io.github.ggbnffj.holdfast.DagDefinition;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ToolSpec;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * 配置快照的内容哈希：把一份智能体定义规范化后算出哈希。
 *
 * 职责说明：
 * 运行在受理时钉住哈希，之后配置怎么改都不影响进行中的运行。规范化时每个字段带长度前缀后依次拼接，
 * 所以字段内容里出现分隔符也不会让两份不同的内容撞在一起；工具白名单先排序，所以工具登记顺序不影响哈希。
 * 链式与 DAG 定义的阶段、节点、依赖与门槛也参与规范化，两个不同编排定义不会得到同一个哈希。
 *
 * 约束说明：
 * 快照的持久化与按哈希取回由执行存储适配器实现，快照文本的编码由存储的 JSON 编解码端口完成；
 * 这里只负责规范化、算哈希以及定义与快照之间的转换。属于内核内部，不在公开面上。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class ConfigSnapshots {

    /** 摘要算法，JDK 自带。 */
    private static final String ALGORITHM = "SHA-256";

    /** 工具白名单规范化时的连接符，排序后再拼接。 */
    private static final String TOOL_SEPARATOR = ",";

    /** 十六进制的输出字符，统一用小写。 */
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    /** 一个字节输出两个十六进制字符。 */
    private static final int HEX_DIGITS_PER_BYTE = 2;

    /** 一个十六进制字符对应的位数。 */
    private static final int BITS_PER_HEX_DIGIT = 4;

    /** 取一个字节的全部八位。 */
    private static final int BYTE_MASK = 0xFF;

    /** 取低四位。 */
    private static final int NIBBLE_MASK = 0xF;

    /** 编排定义缺失时的规范化标记。 */
    private static final String ABSENT = "absent";

    /** 编排定义存在时的规范化标记。 */
    private static final String PRESENT = "present";

    /** 编排定义正文的编码版本，解码时据此拒绝不认识的格式。 */
    private static final int PLAN_VERSION = 1;

    /** 编排定义正文无法编码或解码时报告的原因。 */
    private static final String PLAN_DECODE_FAILED = "配置快照里的编排定义无法解码：";

    /** 编排定义正文的编码格式是确定的字节串，不做文本转义。 */
    private static final Base64.Encoder PLAN_ENCODER = Base64.getUrlEncoder().withoutPadding();

    /** 对应的解码器。 */
    private static final Base64.Decoder PLAN_DECODER = Base64.getUrlDecoder();

    /**
     * 工具类，不允许实例化。
     */
    private ConfigSnapshots() {
    }

    /**
     * 算一份智能体定义的内容哈希，使用当前新格式与未知的渠道配置。
     *
     * @param definition 智能体定义
     * @return 内容哈希
     */
    public static ConfigSnapshotHash hash(AgentDefinition definition) {
        return hash(definition, Map.of());
    }

    /**
     * 算一份智能体定义与一组技能哈希的内容哈希，使用当前新格式与未知的渠道配置。
     *
     * 技能描述与正文的哈希按名称排序后进入规范化文本，所以技能内容变化会让运行钉住的配置快照不同，
     * 接管与回放据此发现技能已经变化。
     *
     * @param definition  智能体定义
     * @param skillHashes 技能名到描述加正文哈希的映射
     * @return 内容哈希
     */
    public static ConfigSnapshotHash hash(AgentDefinition definition, Map<String, String> skillHashes) {
        return hash(definition, skillHashes, Map.of());
    }

    /**
     * 算一份智能体定义、技能哈希与渠道有效配置的内容哈希。
     *
     * 规范化覆盖定义的全部既有字段、技能哈希，以及定义实际引用的每个渠道的模型标识、三项生成参数及省略状态、
     * 输入预算与投影策略版本。等效大小写、数值表示与映射顺序归一后得到同一哈希；任一行为字段变化都会改变哈希。
     * 未提供配置的引用渠道按未知处理，不用当前默认值冒充。
     *
     * @param definition     智能体定义
     * @param skillHashes    技能名到描述加正文哈希的映射
     * @param channelConfigs 渠道名到有效配置描述符的映射，可以为空
     * @return 内容哈希
     */
    public static ConfigSnapshotHash hash(AgentDefinition definition, Map<String, String> skillHashes,
            Map<String, ModelChannelConfig> channelConfigs) {
        Objects.requireNonNull(definition, "智能体定义不能为空");
        Objects.requireNonNull(skillHashes, "技能哈希不能为空");
        Objects.requireNonNull(channelConfigs, "渠道配置不能为空");
        StringBuilder canonical = new StringBuilder();
        append(canonical, String.valueOf(ConfigSnapshot.CURRENT_FORMAT_VERSION));
        appendDefinition(canonical, definition);
        appendStrings(canonical, skillHashes);
        appendChannels(canonical, definition, effectiveChannels(definition, channelConfigs));
        return new ConfigSnapshotHash(digest(canonical.toString()));
    }

    /**
     * 算旧格式快照的内容哈希：不覆盖格式版本与渠道有效配置，供旧快照的只读校验使用，保持历史哈希不变。
     *
     * @param definition  智能体定义
     * @param skillHashes 技能名到描述加正文哈希的映射
     * @return 旧格式内容哈希
     */
    public static ConfigSnapshotHash legacyHash(AgentDefinition definition, Map<String, String> skillHashes) {
        Objects.requireNonNull(definition, "智能体定义不能为空");
        Objects.requireNonNull(skillHashes, "技能哈希不能为空");
        StringBuilder canonical = new StringBuilder();
        appendDefinition(canonical, definition);
        appendStrings(canonical, skillHashes);
        return new ConfigSnapshotHash(digest(canonical.toString()));
    }

    /**
     * 一份定义实际引用的渠道，按名称升序：默认渠道、链式各阶段引用的渠道与 DAG 模型节点引用的渠道。
     *
     * @param definition 智能体定义
     * @return 渠道名列表
     */
    public static List<String> referencedChannels(AgentDefinition definition) {
        Objects.requireNonNull(definition, "智能体定义不能为空");
        Set<String> channels = new TreeSet<>();
        channels.add(definition.modelChannel());
        if (definition.chained() != null) {
            for (ChainedDefinition.Stage stage : definition.chained().stages()) {
                channels.add(stage.modelChannel());
            }
        }
        if (definition.dag() != null) {
            for (DagDefinition.Node node : definition.dag().nodes()) {
                if (node.type() == DagDefinition.NodeType.MODEL) {
                    channels.add(node.reference());
                }
            }
        }
        return List.copyOf(channels);
    }

    /**
     * 把智能体定义的全部既有字段按旧哈希的顺序接到规范化文本后面。
     *
     * @param canonical  规范化文本
     * @param definition 智能体定义
     */
    private static void appendDefinition(StringBuilder canonical, AgentDefinition definition) {
        String tools = definition.tools().stream().sorted().collect(Collectors.joining(TOOL_SEPARATOR));
        append(canonical, definition.key());
        append(canonical, definition.systemPrompt());
        append(canonical, definition.modelChannel());
        append(canonical, tools);
        append(canonical, definition.mode().name());
        append(canonical, String.valueOf(definition.budget().maxTurns()));
        append(canonical, String.valueOf(definition.budget().maxToolCalls()));
        append(canonical, String.valueOf(definition.budget().maxTokens()));
        append(canonical, definition.budget().maxWallClock().toString());
        append(canonical, definition.defaultBusyPolicy().name());
        append(canonical, String.valueOf(definition.noProgressTurns()));
        append(canonical, String.valueOf(definition.parallelism()));
        appendChained(canonical, definition.chained());
        appendDag(canonical, definition.dag());
    }

    /**
     * 为定义引用的每个渠道取有效配置，缺失的渠道补一份未知配置。
     *
     * @param definition     智能体定义
     * @param channelConfigs 宿主提供的渠道配置
     * @return 只含引用渠道的配置映射，按渠道名升序
     */
    private static Map<String, ModelChannelConfig> effectiveChannels(AgentDefinition definition,
            Map<String, ModelChannelConfig> channelConfigs) {
        Map<String, ModelChannelConfig> effective = new TreeMap<>();
        for (String channel : referencedChannels(definition)) {
            ModelChannelConfig config = channelConfigs.get(channel);
            effective.put(channel, config == null ? ModelChannelConfig.unknown(channel) : config);
        }
        return effective;
    }

    /**
     * 把引用的渠道及其有效配置按渠道名升序接到规范化文本后面。
     *
     * @param canonical  规范化文本
     * @param definition 智能体定义
     * @param channels   引用渠道到配置的映射
     */
    private static void appendChannels(StringBuilder canonical, AgentDefinition definition,
            Map<String, ModelChannelConfig> channels) {
        List<String> referenced = referencedChannels(definition);
        append(canonical, String.valueOf(referenced.size()));
        for (String channel : referenced) {
            append(canonical, channel);
            appendChannelConfig(canonical, channels.get(channel));
        }
    }

    /**
     * 把一个渠道有效配置接到规范化文本后面：未知与显式省略用不同标记区分，零温度仍是具体值。
     *
     * @param canonical 规范化文本
     * @param config    渠道配置
     */
    private static void appendChannelConfig(StringBuilder canonical, ModelChannelConfig config) {
        if (config == null) {
            config = ModelChannelConfig.unknown("unknown");
        }
        boolean known = config.known();
        append(canonical, known ? "known" : "unknown");
        if (known) {
            append(canonical, config.model());
            appendOptionalValue(canonical, config.reasoningEffort());
            appendOptionalValue(canonical, config.temperature() == null ? null
                    : canonicalTemperature(config.temperature()));
            appendOptionalValue(canonical, config.maxOutputTokens() == null ? null
                    : String.valueOf(config.maxOutputTokens()));
        }
        appendOptionalNumber(canonical, config.contextWindowTokens());
        appendOptionalNumber(canonical, config.inputCharBudget());
        appendOptionalValue(canonical, config.projectionStrategyVersion());
    }

    /**
     * 接一个可空字符串值：空表示显式省略，非空带上取值。
     *
     * @param canonical 规范化文本
     * @param value     值，可以为空
     */
    private static void appendOptionalValue(StringBuilder canonical, String value) {
        if (value == null) {
            append(canonical, "omitted");
            return;
        }
        append(canonical, "value");
        append(canonical, value);
    }

    /**
     * 接一个可空整数值：空表示未知，非空带上取值。
     *
     * @param canonical 规范化文本
     * @param value     值，可以为空
     */
    private static void appendOptionalNumber(StringBuilder canonical, Integer value) {
        if (value == null) {
            append(canonical, "unknown");
            return;
        }
        append(canonical, "value");
        append(canonical, String.valueOf(value));
    }

    /**
     * 把温度规范成等效数值表示：0.30 与 0.3 得到同一文本，零统一写成 0。
     *
     * @param temperature 温度
     * @return 规范化文本
     */
    private static String canonicalTemperature(double temperature) {
        if (temperature == 0.0) {
            return "0";
        }
        return BigDecimal.valueOf(temperature).stripTrailingZeros().toPlainString();
    }

    /**
     * 把一组技能哈希规范化成一个单一摘要。
     *
     * @param skillHashes 技能名到哈希
     * @return 摘要
     */
    public static ConfigSnapshotHash hashSkills(Map<String, String> skillHashes) {
        Objects.requireNonNull(skillHashes, "技能哈希不能为空");
        StringBuilder canonical = new StringBuilder();
        appendStrings(canonical, skillHashes);
        return new ConfigSnapshotHash(digest(canonical.toString()));
    }

    /**
     * 把一个链式定义带长度前缀接到规范化文本的后面。
     *
     * @param canonical 规范化文本
     * @param chained   链式定义，可以为空
     */
    private static void appendChained(StringBuilder canonical, ChainedDefinition chained) {
        if (chained == null) {
            append(canonical, ABSENT);
            return;
        }
        append(canonical, PRESENT);
        append(canonical, String.valueOf(chained.stages().size()));
        for (ChainedDefinition.Stage stage : chained.stages()) {
            append(canonical, stage.name());
            append(canonical, stage.modelChannel());
            append(canonical, stage.systemPrompt());
            appendStrings(canonical, stage.tools());
            ChainedDefinition.Gate gate = stage.gate();
            if (gate == null) {
                append(canonical, ABSENT);
            } else {
                append(canonical, PRESENT);
                append(canonical, gate.instruction());
                appendStrings(canonical, gate.targets());
                append(canonical, gate.onInvalid().name());
            }
            append(canonical, String.valueOf(stage.skippable()));
        }
    }

    /**
     * 把一个 DAG 定义带长度前缀接到规范化文本的后面。
     *
     * @param canonical 规范化文本
     * @param dag       DAG 定义，可以为空
     */
    private static void appendDag(StringBuilder canonical, DagDefinition dag) {
        if (dag == null) {
            append(canonical, ABSENT);
            return;
        }
        append(canonical, PRESENT);
        append(canonical, String.valueOf(dag.nodes().size()));
        for (DagDefinition.Node node : dag.nodes()) {
            append(canonical, node.id());
            append(canonical, node.type().name());
            append(canonical, node.reference());
            appendStrings(canonical, node.inputs());
            append(canonical, node.outputKey());
            append(canonical, String.valueOf(node.write()));
            append(canonical, node.timeout() == null ? ABSENT : node.timeout().toString());
            append(canonical, String.valueOf(node.maxRetries()));
            appendBudget(canonical, node.budget());
        }
        append(canonical, String.valueOf(dag.edges().size()));
        for (DagDefinition.Edge edge : dag.edges()) {
            append(canonical, edge.from());
            append(canonical, edge.to());
        }
    }

    /**
     * 把一组字符串按字典序带计数与长度前缀接到规范化文本的后面。
     *
     * @param canonical 规范化文本
     * @param values    字符串集合
     */
    private static void appendStrings(StringBuilder canonical, Set<String> values) {
        List<String> sorted = values.stream().sorted().toList();
        append(canonical, String.valueOf(sorted.size()));
        for (String value : sorted) {
            append(canonical, value);
        }
    }

    /**
     * 把一个字符串到字符串的映射按来源键排序后带计数与长度前缀接到规范化文本的后面。
     *
     * @param canonical 规范化文本
     * @param values    映射
     */
    private static void appendStrings(StringBuilder canonical, Map<String, String> values) {
        Map<String, String> sorted = new TreeMap<>(values);
        append(canonical, String.valueOf(sorted.size()));
        for (Map.Entry<String, String> entry : sorted.entrySet()) {
            append(canonical, entry.getKey());
            append(canonical, entry.getValue());
        }
    }

    /**
     * 把一个可空的节点预算接到规范化文本的后面。
     *
     * @param canonical 规范化文本
     * @param budget    预算，可以为空
     */
    private static void appendBudget(StringBuilder canonical, Budget budget) {
        if (budget == null) {
            append(canonical, ABSENT);
            return;
        }
        append(canonical, PRESENT);
        append(canonical, String.valueOf(budget.maxTurns()));
        append(canonical, String.valueOf(budget.maxToolCalls()));
        append(canonical, String.valueOf(budget.maxTokens()));
        append(canonical, budget.maxWallClock().toString());
    }

    /**
     * 把智能体定义与模型可见的工具描述做成一份可持久化的配置快照。
     *
     * @param definition 智能体定义
     * @param tools      模型可见的工具描述，按名称排序
     * @return 配置快照
     */
    public static ConfigSnapshot snapshot(AgentDefinition definition, List<ToolSpec> tools) {
        return snapshot(definition, tools, Map.of());
    }

    /**
     * 把智能体定义、模型可见的工具描述与技能哈希做成一份可持久化的配置快照。
     *
     * @param definition  智能体定义
     * @param tools       模型可见的工具描述，按名称排序
     * @param skillHashes 技能名到描述加正文哈希的映射
     * @return 配置快照
     */
    public static ConfigSnapshot snapshot(AgentDefinition definition, List<ToolSpec> tools,
            Map<String, String> skillHashes) {
        return snapshot(definition, tools, skillHashes, Map.of());
    }

    /**
     * 把智能体定义、模型可见的工具描述、技能哈希与渠道有效配置做成一份当前格式的配置快照。
     *
     * 快照只保留定义实际引用的渠道；未提供配置的引用渠道按未知保存，不拿当前默认值冒充。
     *
     * @param definition     智能体定义
     * @param tools          模型可见的工具描述，按名称排序
     * @param skillHashes    技能名到描述加正文哈希的映射
     * @param channelConfigs 渠道名到有效配置描述符的映射，可以为空
     * @return 配置快照
     */
    public static ConfigSnapshot snapshot(AgentDefinition definition, List<ToolSpec> tools,
            Map<String, String> skillHashes, Map<String, ModelChannelConfig> channelConfigs) {
        Objects.requireNonNull(definition, "智能体定义不能为空");
        Objects.requireNonNull(tools, "工具描述不能为空");
        Objects.requireNonNull(skillHashes, "技能哈希不能为空");
        Objects.requireNonNull(channelConfigs, "渠道配置不能为空");
        Map<String, ModelChannelConfig> effective = effectiveChannels(definition, channelConfigs);
        Map<String, String> schemaHashes = new TreeMap<>();
        for (ToolSpec tool : tools) {
            schemaHashes.put(tool.name(), digest(tool.parametersJson()));
        }
        return new ConfigSnapshot(hash(definition, skillHashes, effective), definition.key(),
                definition.systemPrompt(), definition.modelChannel(), tools.stream().map(ToolSpec::name).toList(),
                definition.mode().name(), definition.budget().maxTurns(), definition.budget().maxToolCalls(),
                definition.budget().maxTokens(), definition.budget().maxWallClock(),
                definition.defaultBusyPolicy().name(), definition.noProgressTurns(), definition.parallelism(),
                schemaHashes, skillHashes,
                definition.chained() == null ? "" : encodeChained(definition.chained()),
                definition.dag() == null ? "" : encodeDag(definition.dag()),
                ConfigSnapshot.CURRENT_FORMAT_VERSION, effective);
    }

    /**
     * 做一份旧格式的配置快照，供兼容测试模拟升级前的历史数据；哈希按旧算法计算并保持不变。
     *
     * @param definition  智能体定义
     * @param tools       模型可见的工具描述
     * @param skillHashes 技能名到描述加正文哈希的映射
     * @return 旧格式配置快照
     */
    public static ConfigSnapshot legacySnapshot(AgentDefinition definition, List<ToolSpec> tools,
            Map<String, String> skillHashes) {
        Objects.requireNonNull(definition, "智能体定义不能为空");
        Objects.requireNonNull(tools, "工具描述不能为空");
        Objects.requireNonNull(skillHashes, "技能哈希不能为空");
        Map<String, String> schemaHashes = new TreeMap<>();
        for (ToolSpec tool : tools) {
            schemaHashes.put(tool.name(), digest(tool.parametersJson()));
        }
        return new ConfigSnapshot(legacyHash(definition, skillHashes), definition.key(), definition.systemPrompt(),
                definition.modelChannel(), tools.stream().map(ToolSpec::name).toList(),
                definition.mode().name(), definition.budget().maxTurns(), definition.budget().maxToolCalls(),
                definition.budget().maxTokens(), definition.budget().maxWallClock(),
                definition.defaultBusyPolicy().name(), definition.noProgressTurns(), definition.parallelism(),
                schemaHashes, skillHashes,
                definition.chained() == null ? "" : encodeChained(definition.chained()),
                definition.dag() == null ? "" : encodeDag(definition.dag()),
                ConfigSnapshot.LEGACY_FORMAT_VERSION, Map.of());
    }

    /**
     * 由配置快照重建智能体定义，并复核内容哈希，供接管与回放取回运行钉住的那份配置。
     *
     * @param snapshot 配置快照
     * @return 智能体定义
     * @throws IllegalStateException 快照里的枚举或预算不合法，或内容与哈希不一致
     */
    public static AgentDefinition definition(ConfigSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "配置快照不能为空");
        AgentDefinition definition;
        try {
            AgentDefinition.Builder builder = AgentDefinition.builder()
                    .key(snapshot.agentKey())
                    .systemPrompt(snapshot.systemPrompt())
                    .modelChannel(snapshot.modelChannel())
                    .tools(snapshot.tools().toArray(String[]::new))
                    .mode(OrchestrationMode.valueOf(snapshot.mode()))
                    .budget(new Budget(snapshot.maxTurns(), snapshot.maxToolCalls(), snapshot.maxTokens(),
                            snapshot.maxWallClock()))
                    .whenBusy(BusyPolicy.valueOf(snapshot.defaultBusyPolicy()))
                    .noProgressTurns(snapshot.noProgressTurns())
                    .parallelism(snapshot.parallelism());
            if (!snapshot.chainedPlan().isEmpty()) {
                builder.chained(decodeChained(snapshot.chainedPlan(), snapshot.hash()));
            }
            if (!snapshot.dagPlan().isEmpty()) {
                builder.dag(decodeDag(snapshot.dagPlan(), snapshot.hash()));
            }
            definition = builder.build();
        } catch (IllegalArgumentException exception) {
            throw new IllegalStateException("配置快照的内容不合法：" + snapshot.hash().value(), exception);
        }
        ConfigSnapshotHash expected = snapshot.formatVersion() == ConfigSnapshot.LEGACY_FORMAT_VERSION
                ? legacyHash(definition, snapshot.skillHashes())
                : hash(definition, snapshot.skillHashes(), snapshot.channelConfigs());
        if (!expected.equals(snapshot.hash())) {
            throw new IllegalStateException("配置快照的内容与哈希不一致：" + snapshot.hash().value());
        }
        return definition;
    }

    /**
     * 把链式定义编码成可随配置快照持久化的确定性文本。
     *
     * 编码是纯 JDK 的二进制格式：版本号、计数、UTF-8 字节串、布尔与可选字段，最后做 Base64 URL 编码。
     * 集合与映射按名称排序，所以同一份定义每次编码的结果相同，重建后再算哈希也仍然一致。
     *
     * @param chained 链式定义
     * @return 编码文本
     */
    private static String encodeChained(ChainedDefinition chained) {
        try (ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(buffer)) {
            out.writeInt(PLAN_VERSION);
            out.writeInt(chained.stages().size());
            for (ChainedDefinition.Stage stage : chained.stages()) {
                writeString(out, stage.name());
                writeString(out, stage.modelChannel());
                writeString(out, stage.systemPrompt());
                writeStrings(out, stage.tools());
                ChainedDefinition.Gate gate = stage.gate();
                out.writeBoolean(gate != null);
                if (gate != null) {
                    writeString(out, gate.instruction());
                    writeStrings(out, gate.targets());
                    writeString(out, gate.onInvalid().name());
                }
                out.writeBoolean(stage.skippable());
            }
            out.flush();
            return PLAN_ENCODER.encodeToString(buffer.toByteArray());
        } catch (IOException exception) {
            throw new IllegalStateException("链式定义无法编码", exception);
        }
    }

    /**
     * 把 DAG 定义编码成可随配置快照持久化的确定性文本。
     *
     * @param dag DAG 定义
     * @return 编码文本
     */
    private static String encodeDag(DagDefinition dag) {
        try (ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(buffer)) {
            out.writeInt(PLAN_VERSION);
            out.writeInt(dag.nodes().size());
            for (DagDefinition.Node node : dag.nodes()) {
                writeString(out, node.id());
                writeString(out, node.type().name());
                writeString(out, node.reference());
                writeMap(out, node.inputs());
                writeString(out, node.outputKey());
                out.writeBoolean(node.write());
                out.writeBoolean(node.timeout() != null);
                if (node.timeout() != null) {
                    writeString(out, node.timeout().toString());
                }
                out.writeInt(node.maxRetries());
                writeBudget(out, node.budget());
            }
            out.writeInt(dag.edges().size());
            for (DagDefinition.Edge edge : dag.edges()) {
                writeString(out, edge.from());
                writeString(out, edge.to());
            }
            out.flush();
            return PLAN_ENCODER.encodeToString(buffer.toByteArray());
        } catch (IOException exception) {
            throw new IllegalStateException("DAG 定义无法编码", exception);
        }
    }

    /**
     * 从配置快照里的编码文本重建链式定义。
     *
     * @param encoded 编码文本
     * @param hash    快照哈希，只用于错误说明
     * @return 链式定义
     * @throws IllegalStateException 编码损坏、版本不认识或定义内容不合法
     */
    private static ChainedDefinition decodeChained(String encoded, ConfigSnapshotHash hash) {
        try (DataInputStream in = openPlan(encoded)) {
            checkVersion(in);
            int count = in.readInt();
            List<ChainedDefinition.Stage> stages = new ArrayList<>(Math.max(1, count));
            for (int index = 0; index < count; index++) {
                String name = readString(in);
                String modelChannel = readString(in);
                String systemPrompt = readString(in);
                Set<String> tools = readStrings(in);
                ChainedDefinition.Gate gate = null;
                if (in.readBoolean()) {
                    String instruction = readString(in);
                    Set<String> targets = readStrings(in);
                    ChainedDefinition.InvalidGatePolicy policy =
                            ChainedDefinition.InvalidGatePolicy.valueOf(readString(in));
                    gate = new ChainedDefinition.Gate(instruction, targets, policy);
                }
                stages.add(new ChainedDefinition.Stage(name, modelChannel, systemPrompt, tools, gate,
                        in.readBoolean()));
            }
            return new ChainedDefinition(stages);
        } catch (IOException | RuntimeException exception) {
            throw new IllegalStateException(PLAN_DECODE_FAILED + hash.value(), exception);
        }
    }

    /**
     * 从配置快照里的编码文本重建 DAG 定义。
     *
     * @param encoded 编码文本
     * @param hash    快照哈希，只用于错误说明
     * @return DAG 定义
     * @throws IllegalStateException 编码损坏、版本不认识或定义内容不合法
     */
    private static DagDefinition decodeDag(String encoded, ConfigSnapshotHash hash) {
        try (DataInputStream in = openPlan(encoded)) {
            checkVersion(in);
            int nodeCount = in.readInt();
            List<DagDefinition.Node> nodes = new ArrayList<>(Math.max(1, nodeCount));
            for (int index = 0; index < nodeCount; index++) {
                String id = readString(in);
                DagDefinition.NodeType type = DagDefinition.NodeType.valueOf(readString(in));
                String reference = readString(in);
                Map<String, String> inputs = readMap(in);
                String outputKey = readString(in);
                boolean write = in.readBoolean();
                Duration timeout = in.readBoolean() ? Duration.parse(readString(in)) : null;
                int maxRetries = in.readInt();
                Budget budget = in.readBoolean()
                        ? new Budget(in.readInt(), in.readInt(), in.readLong(), Duration.parse(readString(in)))
                        : null;
                nodes.add(new DagDefinition.Node(id, type, reference, inputs, outputKey, write, timeout, maxRetries,
                        budget));
            }
            int edgeCount = in.readInt();
            List<DagDefinition.Edge> edges = new ArrayList<>(Math.max(1, edgeCount));
            for (int index = 0; index < edgeCount; index++) {
                edges.add(new DagDefinition.Edge(readString(in), readString(in)));
            }
            return new DagDefinition(nodes, edges);
        } catch (IOException | RuntimeException exception) {
            throw new IllegalStateException(PLAN_DECODE_FAILED + hash.value(), exception);
        }
    }

    /**
     * 打开编码文本对应的数据流。
     *
     * @param encoded Base64 URL 编码的文本
     * @return 数据输入流
     */
    private static DataInputStream openPlan(String encoded) {
        return new DataInputStream(new ByteArrayInputStream(PLAN_DECODER.decode(encoded)));
    }

    /**
     * 读取并校验编排定义正文的版本号。
     *
     * @param in 数据输入流
     * @throws IOException 读取失败
     */
    private static void checkVersion(DataInputStream in) throws IOException {
        int version = in.readInt();
        if (version != PLAN_VERSION) {
            throw new IllegalArgumentException("不支持的编排定义正文版本：" + version);
        }
    }

    /**
     * 写一个带长度前缀的 UTF-8 字符串。
     *
     * @param out   数据输出流
     * @param value 字符串
     * @throws IOException 写入失败
     */
    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    /**
     * 读一个带长度前缀的 UTF-8 字符串。
     *
     * @param in 数据输入流
     * @return 字符串
     * @throws IOException 读取失败
     */
    private static String readString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            throw new IllegalArgumentException("字符串长度不能为负数：" + length);
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /**
     * 按名称升序写一组字符串。
     *
     * @param out    数据输出流
     * @param values 字符串集合
     * @throws IOException 写入失败
     */
    private static void writeStrings(DataOutputStream out, Set<String> values) throws IOException {
        List<String> sorted = values.stream().sorted().toList();
        out.writeInt(sorted.size());
        for (String value : sorted) {
            writeString(out, value);
        }
    }

    /**
     * 读一组字符串。
     *
     * @param in 数据输入流
     * @return 字符串集合，按写入顺序
     * @throws IOException 读取失败
     */
    private static Set<String> readStrings(DataInputStream in) throws IOException {
        int count = in.readInt();
        Set<String> values = new LinkedHashSet<>(Math.max(1, count));
        for (int index = 0; index < count; index++) {
            values.add(readString(in));
        }
        return values;
    }

    /**
     * 按来源键升序写一个字符串映射。
     *
     * @param out    数据输出流
     * @param values 映射
     * @throws IOException 写入失败
     */
    private static void writeMap(DataOutputStream out, Map<String, String> values) throws IOException {
        Map<String, String> sorted = new TreeMap<>(values);
        out.writeInt(sorted.size());
        for (Map.Entry<String, String> entry : sorted.entrySet()) {
            writeString(out, entry.getKey());
            writeString(out, entry.getValue());
        }
    }

    /**
     * 读一个字符串映射。
     *
     * @param in 数据输入流
     * @return 映射，按写入顺序
     * @throws IOException 读取失败
     */
    private static Map<String, String> readMap(DataInputStream in) throws IOException {
        int count = in.readInt();
        Map<String, String> values = new LinkedHashMap<>(Math.max(1, count));
        for (int index = 0; index < count; index++) {
            values.put(readString(in), readString(in));
        }
        return values;
    }

    /**
     * 写一个可空的节点预算。
     *
     * @param out    数据输出流
     * @param budget 预算，可以为空
     * @throws IOException 写入失败
     */
    private static void writeBudget(DataOutputStream out, Budget budget) throws IOException {
        out.writeBoolean(budget != null);
        if (budget != null) {
            out.writeInt(budget.maxTurns());
            out.writeInt(budget.maxToolCalls());
            out.writeLong(budget.maxTokens());
            writeString(out, budget.maxWallClock().toString());
        }
    }

    /**
     * 算一段文本的 SHA-256，转成小写的十六进制。
     *
     * @param text 文本
     * @return 十六进制摘要
     */
    private static String digest(String text) {
        try {
            byte[] digest = MessageDigest.getInstance(ALGORITHM).digest(text.getBytes(StandardCharsets.UTF_8));
            return toHex(digest);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("运行环境不支持 " + ALGORITHM, exception);
        }
    }

    /**
     * 把一个字段带长度前缀接到规范化文本的后面。
     *
     * @param canonical 规范化文本
     * @param field     字段内容
     */
    private static void append(StringBuilder canonical, String field) {
        canonical.append(field.length()).append(':').append(field);
    }

    /**
     * 把摘要转成小写的十六进制文本。
     *
     * @param bytes 摘要的原始字节
     * @return 十六进制文本，长度是字节数的两倍
     */
    private static String toHex(byte[] bytes) {
        StringBuilder text = new StringBuilder(bytes.length * HEX_DIGITS_PER_BYTE);
        for (byte value : bytes) {
            int raw = value & BYTE_MASK;
            text.append(HEX[raw >>> BITS_PER_HEX_DIGIT]).append(HEX[raw & NIBBLE_MASK]);
        }
        return text.toString();
    }
}
