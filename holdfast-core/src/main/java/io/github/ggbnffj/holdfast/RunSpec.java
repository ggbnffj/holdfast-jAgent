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
 * @author liushuo
 * @date 2026/12/05
 */
public record RunSpec(String agentKey, String callerRef, String input, String requestId) {

    /** 智能体键缺失或为空白时报告的原因。 */
    private static final String AGENT_REQUIRED = "智能体键不能为空白";

    /** 调用者标识缺失或为空白时报告的原因。 */
    private static final String CALLER_REQUIRED = "调用者标识不能为空白";

    /** 用户输入缺失或为空白时报告的原因。 */
    private static final String INPUT_REQUIRED = "用户输入不能为空白";

    /** 请求标识带了却是空白时报告的原因。 */
    private static final String REQUEST_BLANK = "请求标识不带时传空，带了不能是空白";

    /**
     * 校验三个必填项存在且不为空白。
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
         * 构建请求，三个必填项缺一不可。
         *
         * @return 一次性运行请求
         */
        public RunSpec build() {
            return new RunSpec(agentKey, callerRef, input, requestId);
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
