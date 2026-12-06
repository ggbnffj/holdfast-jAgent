package io.github.ggbnffj.holdfast;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * 智能体定义：一份配置在内核里的形式，可以编程构造，不依赖 Spring 或配置文件格式。
 *
 * 职责说明：
 * 定义由系统提示词、模型渠道、工具白名单、编排模式、预算、默认繁忙策略与无进展阈值组成。
 * 内核按内容算出配置快照哈希，运行受理时钉住这个哈希，之后配置怎么改都不影响进行中的运行。
 *
 * @param key          智能体键，在内核里唯一
 * @param systemPrompt 系统提示词
 * @param modelChannel 模型渠道的键
 * @param tools        工具白名单，工具名集合
 * @param mode         编排模式
 * @param budget       预算
 * @param defaultBusyPolicy 会话忙时默认的繁忙策略
 * @param noProgressTurns 连续多少个没有新工具结果的回合判为无进展，至少一回合
 * @author liushuo
 * @date 2026/12/05
 */
public record AgentDefinition(String key, String systemPrompt, String modelChannel, Set<String> tools,
        OrchestrationMode mode, Budget budget, BusyPolicy defaultBusyPolicy, int noProgressTurns) {

    /** 没有指定无进展阈值时使用的回合数。 */
    public static final int DEFAULT_NO_PROGRESS_TURNS = 3;

    /** 智能体键缺失或为空白时报告的原因。 */
    private static final String KEY_REQUIRED = "智能体键不能为空白";

    /** 系统提示词缺失时报告的原因。 */
    private static final String PROMPT_REQUIRED = "系统提示词不能为空";

    /** 模型渠道缺失或为空白时报告的原因。 */
    private static final String CHANNEL_REQUIRED = "模型渠道不能为空白";

    /** 工具白名单里出现空白工具名时报告的原因。 */
    private static final String TOOL_BLANK = "工具名不能是空白";

    /** 构建器里工具白名单的初始容量，大多数智能体用不到这么多个工具。 */
    private static final int INITIAL_TOOL_CAPACITY = 8;

    /**
     * 校验各组成部分存在，并把工具白名单冻结成不可变的集合。
     */
    public AgentDefinition {
        Objects.requireNonNull(key, KEY_REQUIRED);
        Objects.requireNonNull(systemPrompt, PROMPT_REQUIRED);
        Objects.requireNonNull(modelChannel, CHANNEL_REQUIRED);
        Objects.requireNonNull(tools, "工具白名单不能为空");
        Objects.requireNonNull(mode, "编排模式不能为空");
        Objects.requireNonNull(budget, "预算不能为空");
        Objects.requireNonNull(defaultBusyPolicy, "默认繁忙策略不能为空");
        if (key.isBlank() || modelChannel.isBlank()) {
            throw new IllegalArgumentException(KEY_REQUIRED + "，" + CHANNEL_REQUIRED);
        }
        if (tools.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException(TOOL_BLANK);
        }
        if (noProgressTurns < 1) {
            throw new IllegalArgumentException("无进展阈值至少是一回合，实际是 " + noProgressTurns);
        }
        tools = Set.copyOf(tools);
    }

    /**
     * 不指定默认繁忙策略与无进展阈值的定义，默认是跟进与三回合。
     *
     * @param key          智能体键
     * @param systemPrompt 系统提示词
     * @param modelChannel 模型渠道的键
     * @param tools        工具白名单
     * @param mode         编排模式
     * @param budget       预算
     */
    public AgentDefinition(String key, String systemPrompt, String modelChannel, Set<String> tools,
            OrchestrationMode mode, Budget budget) {
        this(key, systemPrompt, modelChannel, tools, mode, budget, BusyPolicy.FOLLOW_UP,
                DEFAULT_NO_PROGRESS_TURNS);
    }

    /**
     * 不指定无进展阈值的定义，默认是三回合。
     *
     * @param key          智能体键
     * @param systemPrompt 系统提示词
     * @param modelChannel 模型渠道的键
     * @param tools        工具白名单
     * @param mode         编排模式
     * @param budget       预算
     * @param defaultBusyPolicy 会话忙时默认的繁忙策略
     */
    public AgentDefinition(String key, String systemPrompt, String modelChannel, Set<String> tools,
            OrchestrationMode mode, Budget budget, BusyPolicy defaultBusyPolicy) {
        this(key, systemPrompt, modelChannel, tools, mode, budget, defaultBusyPolicy, DEFAULT_NO_PROGRESS_TURNS);
    }

    /**
     * 创建一个构建器。
     *
     * @return 构建器
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 智能体定义的构建器。编排模式默认是 ReAct，预算必须显式给出，内核不替宿主猜上限。
     */
    public static final class Builder {

        /** 智能体键，构建时必须已经给出。 */
        private String key;

        /** 系统提示词，不指定就是空串。 */
        private String systemPrompt = "";

        /** 模型渠道的键，构建时必须已经给出。 */
        private String modelChannel;

        /** 工具白名单，按登记顺序累计。 */
        private final Set<String> tools = new HashSet<>(INITIAL_TOOL_CAPACITY);

        /** 编排模式，不指定就是 ReAct。 */
        private OrchestrationMode mode = OrchestrationMode.REACT;

        /** 预算，构建时必须已经给出。 */
        private Budget budget;

        /** 默认繁忙策略，不指定就是跟进。 */
        private BusyPolicy defaultBusyPolicy = BusyPolicy.FOLLOW_UP;

        /** 无进展阈值，不指定就是三回合。 */
        private int noProgressTurns = DEFAULT_NO_PROGRESS_TURNS;

        /**
         * 由智能体定义创建构建器。
         */
        private Builder() {
        }

        /**
         * 指定智能体键。
         *
         * @param value 智能体键
         * @return 自身，便于链式调用
         */
        public Builder key(String value) {
            this.key = value;
            return this;
        }

        /**
         * 指定系统提示词。
         *
         * @param prompt 系统提示词
         * @return 自身，便于链式调用
         */
        public Builder systemPrompt(String prompt) {
            this.systemPrompt = prompt;
            return this;
        }

        /**
         * 指定模型渠道的键。
         *
         * @param channel 模型渠道的键
         * @return 自身，便于链式调用
         */
        public Builder modelChannel(String channel) {
            this.modelChannel = channel;
            return this;
        }

        /**
         * 加入工具白名单。
         *
         * @param names 工具名
         * @return 自身，便于链式调用
         */
        public Builder tools(String... names) {
            tools.addAll(Arrays.asList(names));
            return this;
        }

        /**
         * 指定编排模式。
         *
         * @param value 编排模式
         * @return 自身，便于链式调用
         */
        public Builder mode(OrchestrationMode value) {
            this.mode = value;
            return this;
        }

        /**
         * 指定预算。
         *
         * @param value 预算
         * @return 自身，便于链式调用
         */
        public Builder budget(Budget value) {
            this.budget = value;
            return this;
        }

        /**
         * 指定会话忙时默认的繁忙策略，不指定就是跟进。
         *
         * @param value 繁忙策略
         * @return 自身，便于链式调用
         */
        public Builder whenBusy(BusyPolicy value) {
            this.defaultBusyPolicy = value;
            return this;
        }

        /**
         * 指定连续多少个没有新工具结果的回合判为无进展，不指定就是三回合。
         *
         * @param value 回合数，至少一
         * @return 自身，便于链式调用
         */
        public Builder noProgressTurns(int value) {
            this.noProgressTurns = value;
            return this;
        }

        /**
         * 构建定义。智能体键、模型渠道与预算必须给出。
         *
         * @return 智能体定义
         */
        public AgentDefinition build() {
            return new AgentDefinition(key, systemPrompt, modelChannel, tools, mode, budget, defaultBusyPolicy,
                    noProgressTurns);
        }
    }
}
