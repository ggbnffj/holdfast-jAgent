package io.github.ggbnffj.holdfast;

import java.util.Objects;

/**
 * 一次性运行的请求：没有会话，各建一个私有会话。
 *
 * 职责说明：
 * 典型场景是批处理与同步能力。三个必填项是智能体、调用者与输入；请求标识可选，带了就参与受理幂等。
 * 一次性运行的私有会话总是空闲的，繁忙策略对它不适用。
 *
 * @param agentKey  智能体键
 * @param callerRef 调用者标识
 * @param input     用户输入
 * @param requestId 请求标识，不带时为空
 * @param scopeRef  宿主传入的租户或业务范围标识，不带时为空
 * @param plan      请求级执行计划，不带时为空
 * @author liushuo
 * @date 2026/12/05
 */
public record RunSpec(String agentKey, String callerRef, String input, String requestId, String scopeRef,
        PlanSpec plan) {

    /** 智能体键缺失或为空白时报告的原因。 */
    private static final String AGENT_REQUIRED = "智能体键不能为空白";

    /** 调用者标识缺失或为空白时报告的原因。 */
    private static final String CALLER_REQUIRED = "调用者标识不能为空白";

    /** 用户输入缺失或为空白时报告的原因。 */
    private static final String INPUT_REQUIRED = "用户输入不能为空白";

    /** 请求标识带了却是空白时报告的原因。 */
    private static final String REQUEST_BLANK = "请求标识不带时传空，带了不能是空白";

    /** 范围标识带了却是空白时报告的原因。 */
    private static final String SCOPE_BLANK = "范围标识不带时传空，带了不能是空白";

    /** 请求级计划与编排模式不匹配时报告的原因。 */
    private static final String PLAN_MODE_INVALID = "请求级执行计划不能是 ReAct 模式";

    /**
     * 校验三个必填项存在且不为空白，并校验可选的范围标识与执行计划。
     */
    public RunSpec {
        Objects.requireNonNull(agentKey, AGENT_REQUIRED);
        Objects.requireNonNull(callerRef, CALLER_REQUIRED);
        Objects.requireNonNull(input, INPUT_REQUIRED);
        if (agentKey.isBlank() || callerRef.isBlank() || input.isBlank()) {
            throw new IllegalArgumentException(AGENT_REQUIRED + "，" + CALLER_REQUIRED + "，" + INPUT_REQUIRED);
        }
        if (requestId != null && requestId.isBlank()) {
            throw new IllegalArgumentException(REQUEST_BLANK);
        }
        if (scopeRef != null && scopeRef.isBlank()) {
            throw new IllegalArgumentException(SCOPE_BLANK);
        }
        if (plan != null && plan.mode() == OrchestrationMode.REACT) {
            throw new IllegalArgumentException(PLAN_MODE_INVALID);
        }
    }

    /**
     * 不带范围标识与请求级执行计划的一次性运行请求。
     *
     * @param agentKey  智能体键
     * @param callerRef 调用者标识
     * @param input     用户输入
     * @param requestId 请求标识，不带时为空
     */
    public RunSpec(String agentKey, String callerRef, String input, String requestId) {
        this(agentKey, callerRef, input, requestId, null, null);
    }

    /**
     * 一次性运行请求的构建器。
     */
    public static final class Builder {

        /** 智能体键，构建时必须已经给出。 */
        private String agentKey;

        /** 调用者标识，构建时必须已经给出。 */
        private String callerRef;

        /** 用户输入，构建时必须已经给出。 */
        private String input;

        /** 请求标识，不指定就不参与受理幂等。 */
        private String requestId;

        /** 范围标识，不指定就是空。 */
        private String scopeRef;

        /** 请求级执行计划，不指定就是空。 */
        private PlanSpec plan;

        /**
         * 由一次性运行请求创建构建器。
         */
        private Builder() {
        }

        /**
         * 指定智能体。
         *
         * @param key 智能体键
         * @return 自身，便于链式调用
         */
        public Builder agent(String key) {
            this.agentKey = key;
            return this;
        }

        /**
         * 指定调用者。
         *
         * @param ref 调用者标识
         * @return 自身，便于链式调用
         */
        public Builder caller(String ref) {
            this.callerRef = ref;
            return this;
        }

        /**
         * 指定用户输入。
         *
         * @param text 用户输入
         * @return 自身，便于链式调用
         */
        public Builder input(String text) {
            this.input = text;
            return this;
        }

        /**
         * 指定请求标识，参与受理幂等。
         *
         * @param id 请求标识
         * @return 自身，便于链式调用
         */
        public Builder requestId(String id) {
            this.requestId = id;
            return this;
        }

        /**
         * 指定范围标识，会原样透传给内核。
         *
         * @param ref 范围标识
         * @return 自身，便于链式调用
         */
        public Builder scopeRef(String ref) {
            this.scopeRef = ref;
            return this;
        }

        /**
         * 指定请求级执行计划。
         *
         * @param value 执行计划规格
         * @return 自身，便于链式调用
         */
        public Builder plan(PlanSpec value) {
            this.plan = value;
            return this;
        }

        /**
         * 构建请求，三个必填项缺一不可。
         *
         * @return 一次性运行请求
         */
        public RunSpec build() {
            return new RunSpec(agentKey, callerRef, input, requestId, scopeRef, plan);
        }
    }

    /**
     * 创建一个构建器。
     *
     * @return 构建器
     */
    public static Builder builder() {
        return new Builder();
    }
}
