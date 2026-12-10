package io.github.ggbnffj.holdfast.port;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 配置快照：按内容哈希保存的一份智能体定义，加上每个工具的参数结构哈希。
 *
 * 职责说明：
 * 运行在受理时钉住快照哈希，接管与回放时按哈希取回这份快照，恢复当时的提示词、模型渠道、工具白名单、
 * 编排模式、预算与策略。工具白名单按名称排序，工具参数结构哈希也按名称排序，所以同一份配置的快照文本稳定，
 * 存储适配器可以原样存成 JSON 文本。
 *
 * 约束说明：
 * 属于公开面里的端口词汇，只依赖 JDK 与端口包。字段是智能体定义的规范化形式；哈希的校验与定义的重建由内核完成。
 *
 * @param hash             内容哈希，快照的主键
 * @param agentKey         智能体键
 * @param systemPrompt     系统提示词
 * @param modelChannel     模型渠道的键
 * @param tools            工具白名单，按名称升序
 * @param mode             编排模式的名字
 * @param maxTurns         回合数上限
 * @param maxToolCalls     工具调用数上限
 * @param maxTokens        输入加输出的 token 上限
 * @param maxWallClock     墙钟时限
 * @param defaultBusyPolicy 会话忙时默认的繁忙策略的名字
 * @param noProgressTurns  无进展阈值
 * @param parallelism      只读节点并行度，至少一
 * @param toolSchemaHashes 工具名到参数结构哈希的映射，按名称升序
 * @param skillHashes      技能名到描述加正文哈希的映射，按名称升序
 * @param chainedPlan      链式编排定义的正文，可以为空；由内核按确定性格式编码，端口只负责原样保存
 * @param dagPlan          DAG 编排定义的正文，可以为空；由内核按确定性格式编码，端口只负责原样保存
 * @author liushuo
 * @date 2026/12/06
 */
public record ConfigSnapshot(ConfigSnapshotHash hash, String agentKey, String systemPrompt, String modelChannel,
        List<String> tools, String mode, int maxTurns, int maxToolCalls, long maxTokens, Duration maxWallClock,
        String defaultBusyPolicy, int noProgressTurns, int parallelism, Map<String, String> toolSchemaHashes,
        Map<String, String> skillHashes, String chainedPlan, String dagPlan) {

    /** 智能体键、渠道、模式或策略为空白时报告的原因。 */
    private static final String BLANK_IDENTIFIER = "配置快照里的智能体键、模型渠道、编排模式与繁忙策略不能为空白";

    /** 工具名或哈希为空白时报告的原因。 */
    private static final String BLANK = "配置快照里的工具名与参数结构哈希不能为空白";

    /** 预算、阈值或并行度不是正数时报告的原因。 */
    private static final String NOT_POSITIVE = "配置快照里的预算、无进展阈值与并行度必须是正数";

    /** 旧构造重载未指定并行度时的默认值，与智能体定义的默认一致。 */
    private static final int DEFAULT_PARALLELISM = 4;

    /**
     * 校验各字段存在且为正，把工具白名单与参数结构哈希冻结成按名称排序的形式。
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
        tools = tools.stream().sorted().toList();
        toolSchemaHashes = Collections.unmodifiableMap(new TreeMap<>(toolSchemaHashes));
        skillHashes = Collections.unmodifiableMap(new TreeMap<>(skillHashes));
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
