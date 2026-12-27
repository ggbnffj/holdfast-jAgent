package io.github.ggbnffj.holdfast.port;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 配置快照：按内容哈希保存的一份智能体定义，加上每个工具的参数结构哈希与渠道有效配置。
 *
 * 职责说明：
 * 运行在受理时钉住快照哈希，接管与回放时按哈希取回这份快照，恢复当时的提示词、模型渠道、工具白名单、
 * 编排模式、预算与策略。工具白名单按名称排序，工具参数结构哈希也按名称排序，所以同一份配置的快照文本稳定，
 * 存储适配器可以原样存成 JSON 文本。
 *
 * 格式版本：
 * 版本 1 是旧格式，没有格式版本字段也没有渠道配置，仍按旧算法校验哈希；版本 2 带格式版本与按渠道名排序的
 * 渠道有效配置描述符，规范化哈希覆盖实际模型标识、三项生成参数及省略状态、输入预算与投影策略版本。
 * 旧格式快照缺失的新字段保持为空，表示未知，不用当前默认值冒充。
 *
 * 约束说明：
 * 属于公开面里的端口词汇，只依赖 JDK 与端口包。字段是智能体定义的规范化形式；哈希的校验与定义的重建由内核完成。
 *
 * @param hash              内容哈希，快照的主键
 * @param agentKey          智能体键
 * @param systemPrompt      系统提示词
 * @param modelChannel      模型渠道的键
 * @param tools             工具白名单，按名称升序
 * @param mode              编排模式的名字
 * @param maxTurns          回合数上限
 * @param maxToolCalls      工具调用数上限
 * @param maxTokens         输入加输出的 token 上限
 * @param maxWallClock      墙钟时限
 * @param defaultBusyPolicy 会话忙时默认的繁忙策略的名字
 * @param noProgressTurns   无进展阈值
 * @param parallelism       只读节点并行度，至少一
 * @param toolSchemaHashes  工具名到参数结构哈希的映射，按名称升序
 * @param skillHashes       技能名到描述加正文哈希的映射，按名称升序
 * @param chainedPlan       链式编排定义的正文，可以为空；由内核按确定性格式编码，端口只负责原样保存
 * @param dagPlan           DAG 编排定义的正文，可以为空；由内核按确定性格式编码，端口只负责原样保存
 * @param formatVersion     快照格式版本：1 为旧格式，2 为带渠道有效配置的新格式
 * @param channelConfigs    渠道名到有效配置描述符的映射，按名称升序；旧格式为空
 * @author liushuo
 * @date 2026/12/06
 */
public record ConfigSnapshot(ConfigSnapshotHash hash, String agentKey, String systemPrompt, String modelChannel,
        List<String> tools, String mode, int maxTurns, int maxToolCalls, long maxTokens, Duration maxWallClock,
        String defaultBusyPolicy, int noProgressTurns, int parallelism, Map<String, String> toolSchemaHashes,
        Map<String, String> skillHashes, String chainedPlan, String dagPlan, int formatVersion,
        Map<String, ModelChannelConfig> channelConfigs) {

    /** 旧格式版本：没有格式版本字段，也没有渠道有效配置。 */
    public static final int LEGACY_FORMAT_VERSION = 1;

    /** 当前新格式版本：带渠道有效配置与投影策略版本。 */
    public static final int CURRENT_FORMAT_VERSION = 2;

    /** 智能体键、渠道、模式或策略为空白时报告的原因。 */
    private static final String BLANK_IDENTIFIER = "配置快照里的智能体键、模型渠道、编排模式与繁忙策略不能为空白";

    /** 工具名或哈希为空白时报告的原因。 */
    private static final String BLANK = "配置快照里的工具名与参数结构哈希不能为空白";

    /** 预算、阈值或并行度不是正数时报告的原因。 */
    private static final String NOT_POSITIVE = "配置快照里的预算、无进展阈值与并行度必须是正数";

    /** 快照格式版本不认识时报告的原因。 */
    private static final String UNSUPPORTED_FORMAT = "不支持的配置快照格式版本：";

    /** 旧格式快照携带渠道配置时报告的原因。 */
    private static final String LEGACY_WITH_CHANNELS = "旧格式配置快照不能携带渠道有效配置";

    /** 渠道配置的键与描述符渠道名不一致时报告的原因。 */
    private static final String CHANNEL_MISMATCH = "配置快照里的渠道配置键与描述符渠道名不一致：";

    /** 旧构造重载未指定并行度时的默认值，与智能体定义的默认一致。 */
    private static final int DEFAULT_PARALLELISM = 4;

    /**
     * 校验各字段存在且为正，把工具白名单与参数结构哈希冻结成按名称排序的形式，并归一格式版本与渠道配置。
     */
    public ConfigSnapshot {
        Objects.requireNonNull(hash, "配置快照哈希不能为空");
        Objects.requireNonNull(agentKey, "智能体键不能为空");
        Objects.requireNonNull(systemPrompt, "系统提示词不能为空");
        Objects.requireNonNull(modelChannel, "模型渠道不能为空");
        Objects.requireNonNull(tools, "工具白名单不能为空");
        Objects.requireNonNull(mode, "编排模式不能为空");
        Objects.requireNonNull(maxWallClock, "墙钟时限不能为空");
        Objects.requireNonNull(defaultBusyPolicy, "繁忙策略不能为空");
        Objects.requireNonNull(toolSchemaHashes, "工具参数结构哈希不能为空");
        skillHashes = skillHashes == null ? Map.of() : skillHashes;
        chainedPlan = chainedPlan == null ? "" : chainedPlan;
        dagPlan = dagPlan == null ? "" : dagPlan;
        if (formatVersion == 0) {
            formatVersion = LEGACY_FORMAT_VERSION;
        }
        if (formatVersion != LEGACY_FORMAT_VERSION && formatVersion != CURRENT_FORMAT_VERSION) {
            throw new IllegalArgumentException(UNSUPPORTED_FORMAT + formatVersion);
        }
        if (channelConfigs == null) {
            channelConfigs = Map.of();
        }
        if (formatVersion == LEGACY_FORMAT_VERSION && !channelConfigs.isEmpty()) {
            throw new IllegalArgumentException(LEGACY_WITH_CHANNELS);
        }
        if (agentKey.isBlank() || modelChannel.isBlank() || mode.isBlank() || defaultBusyPolicy.isBlank()) {
            throw new IllegalArgumentException(BLANK_IDENTIFIER);
        }
        if (tools.stream().anyMatch(String::isBlank)
                || toolSchemaHashes.entrySet().stream()
                        .anyMatch(entry -> entry.getKey().isBlank() || entry.getValue().isBlank())
                || skillHashes.entrySet().stream()
                        .anyMatch(entry -> entry.getKey().isBlank() || entry.getValue().isBlank())) {
            throw new IllegalArgumentException(BLANK);
        }
        if (maxTurns < 1 || maxToolCalls < 1 || maxTokens < 1L || maxWallClock.isZero()
                || maxWallClock.isNegative() || noProgressTurns < 1 || parallelism < 1) {
            throw new IllegalArgumentException(NOT_POSITIVE);
        }
        Map<String, ModelChannelConfig> sortedConfigs = new TreeMap<>();
        for (Map.Entry<String, ModelChannelConfig> entry : channelConfigs.entrySet()) {
            String channel = entry.getKey();
            ModelChannelConfig config = entry.getValue();
            Objects.requireNonNull(channel, "渠道配置的键不能为空");
            Objects.requireNonNull(config, "渠道配置描述符不能为空：" + channel);
            if (channel.isBlank() || !channel.equals(config.channel())) {
                throw new IllegalArgumentException(CHANNEL_MISMATCH + channel + " / " + config.channel());
            }
            sortedConfigs.put(channel, config);
        }
        tools = tools.stream().sorted().toList();
        toolSchemaHashes = Collections.unmodifiableMap(new TreeMap<>(toolSchemaHashes));
        skillHashes = Collections.unmodifiableMap(new TreeMap<>(skillHashes));
        channelConfigs = Collections.unmodifiableMap(sortedConfigs);
    }

    /**
     * 旧格式的规范构造：不指定格式版本与渠道配置，兼容旧调用方与旧快照；格式版本按旧格式处理。
     *
     * @param hash              内容哈希
     * @param agentKey          智能体键
     * @param systemPrompt      系统提示词
     * @param modelChannel      模型渠道的键
     * @param tools             工具白名单
     * @param mode              编排模式的名字
     * @param maxTurns          回合数上限
     * @param maxToolCalls      工具调用数上限
     * @param maxTokens         token 上限
     * @param maxWallClock      墙钟时限
     * @param defaultBusyPolicy 繁忙策略的名字
     * @param noProgressTurns   无进展阈值
     * @param parallelism       只读节点并行度
     * @param toolSchemaHashes  工具参数结构哈希
     * @param skillHashes       技能名到哈希的映射
     * @param chainedPlan       链式编排定义的正文
     * @param dagPlan           DAG 编排定义的正文
     */
    public ConfigSnapshot(ConfigSnapshotHash hash, String agentKey, String systemPrompt, String modelChannel,
            List<String> tools, String mode, int maxTurns, int maxToolCalls, long maxTokens, Duration maxWallClock,
            String defaultBusyPolicy, int noProgressTurns, int parallelism, Map<String, String> toolSchemaHashes,
            Map<String, String> skillHashes, String chainedPlan, String dagPlan) {
        this(hash, agentKey, systemPrompt, modelChannel, tools, mode, maxTurns, maxToolCalls, maxTokens, maxWallClock,
                defaultBusyPolicy, noProgressTurns, parallelism, toolSchemaHashes, skillHashes, chainedPlan, dagPlan,
                LEGACY_FORMAT_VERSION, Map.of());
    }

    /**
     * 不指定并行度的配置快照，兼容只关心智能体级字段的旧调用方与旧快照，并行度按默认值处理。
     *
     * @param hash              内容哈希
     * @param agentKey          智能体键
     * @param systemPrompt      系统提示词
     * @param modelChannel      模型渠道的键
     * @param tools             工具白名单
     * @param mode              编排模式的名字
     * @param maxTurns          回合数上限
     * @param maxToolCalls      工具调用数上限
     * @param maxTokens         token 上限
     * @param maxWallClock      墙钟时限
     * @param defaultBusyPolicy 繁忙策略的名字
     * @param noProgressTurns   无进展阈值
     * @param toolSchemaHashes  工具参数结构哈希
     * @param skillHashes       技能名到哈希的映射
     * @param chainedPlan       链式编排定义的正文
     * @param dagPlan           DAG 编排定义的正文
     */
    public ConfigSnapshot(ConfigSnapshotHash hash, String agentKey, String systemPrompt, String modelChannel,
            List<String> tools, String mode, int maxTurns, int maxToolCalls, long maxTokens, Duration maxWallClock,
            String defaultBusyPolicy, int noProgressTurns, Map<String, String> toolSchemaHashes,
            Map<String, String> skillHashes, String chainedPlan, String dagPlan) {
        this(hash, agentKey, systemPrompt, modelChannel, tools, mode, maxTurns, maxToolCalls, maxTokens, maxWallClock,
                defaultBusyPolicy, noProgressTurns, DEFAULT_PARALLELISM, toolSchemaHashes, skillHashes, chainedPlan,
                dagPlan);
    }

    /**
     * 不携带编排定义正文但指定并行度的配置快照。
     *
     * @param hash              内容哈希
     * @param agentKey          智能体键
     * @param systemPrompt      系统提示词
     * @param modelChannel      模型渠道的键
     * @param tools             工具白名单
     * @param mode              编排模式的名字
     * @param maxTurns          回合数上限
     * @param maxToolCalls      工具调用数上限
     * @param maxTokens         token 上限
     * @param maxWallClock      墙钟时限
     * @param defaultBusyPolicy 繁忙策略的名字
     * @param noProgressTurns   无进展阈值
     * @param parallelism       只读节点并行度
     * @param toolSchemaHashes  工具参数结构哈希
     * @param skillHashes       技能名到哈希的映射
     */
    public ConfigSnapshot(ConfigSnapshotHash hash, String agentKey, String systemPrompt, String modelChannel,
            List<String> tools, String mode, int maxTurns, int maxToolCalls, long maxTokens, Duration maxWallClock,
            String defaultBusyPolicy, int noProgressTurns, int parallelism, Map<String, String> toolSchemaHashes,
            Map<String, String> skillHashes) {
        this(hash, agentKey, systemPrompt, modelChannel, tools, mode, maxTurns, maxToolCalls, maxTokens, maxWallClock,
                defaultBusyPolicy, noProgressTurns, parallelism, toolSchemaHashes, skillHashes, "", "");
    }

    /**
     * 不携带编排定义正文的配置快照，兼容只关心智能体级字段的旧调用方与旧快照。
     *
     * @param hash              内容哈希
     * @param agentKey          智能体键
     * @param systemPrompt      系统提示词
     * @param modelChannel      模型渠道的键
     * @param tools             工具白名单
     * @param mode              编排模式的名字
     * @param maxTurns          回合数上限
     * @param maxToolCalls      工具调用数上限
     * @param maxTokens         token 上限
     * @param maxWallClock      墙钟时限
     * @param defaultBusyPolicy 繁忙策略的名字
     * @param noProgressTurns   无进展阈值
     * @param toolSchemaHashes  工具参数结构哈希
     * @param skillHashes       技能名到哈希的映射
     */
    public ConfigSnapshot(ConfigSnapshotHash hash, String agentKey, String systemPrompt, String modelChannel,
            List<String> tools, String mode, int maxTurns, int maxToolCalls, long maxTokens, Duration maxWallClock,
            String defaultBusyPolicy, int noProgressTurns, Map<String, String> toolSchemaHashes,
            Map<String, String> skillHashes) {
        this(hash, agentKey, systemPrompt, modelChannel, tools, mode, maxTurns, maxToolCalls, maxTokens, maxWallClock,
                defaultBusyPolicy, noProgressTurns, toolSchemaHashes, skillHashes, "", "");
    }

    /**
     * 不带技能哈希的配置快照，兼容尚未实现技能或旧数据的调用方。
     *
     * @param hash              内容哈希
     * @param agentKey          智能体键
     * @param systemPrompt      系统提示词
     * @param modelChannel      模型渠道的键
     * @param tools             工具白名单
     * @param mode              编排模式的名字
     * @param maxTurns          回合数上限
     * @param maxToolCalls      工具调用数上限
     * @param maxTokens         token 上限
     * @param maxWallClock      墙钟时限
     * @param defaultBusyPolicy 繁忙策略的名字
     * @param noProgressTurns   无进展阈值
     * @param toolSchemaHashes  工具参数结构哈希
     */
    public ConfigSnapshot(ConfigSnapshotHash hash, String agentKey, String systemPrompt, String modelChannel,
            List<String> tools, String mode, int maxTurns, int maxToolCalls, long maxTokens, Duration maxWallClock,
            String defaultBusyPolicy, int noProgressTurns, Map<String, String> toolSchemaHashes) {
        this(hash, agentKey, systemPrompt, modelChannel, tools, mode, maxTurns, maxToolCalls, maxTokens, maxWallClock,
                defaultBusyPolicy, noProgressTurns, toolSchemaHashes, Map.of());
    }
}
