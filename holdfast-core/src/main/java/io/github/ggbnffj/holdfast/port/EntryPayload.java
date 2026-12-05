package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 条目的内容：每种条目类型对应一种内容。
 *
 * 职责说明：
 * 条目由类型与内容组成。内容做成带类型的记录，内核用模式匹配处理，宿主读取条目时不必解析文本。
 * 存储适配器负责把内容持久化，并在读出时原样还原。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public sealed interface EntryPayload {

    /**
     * 这条内容对应的条目类型。
     *
     * @return 条目类型
     */
    EntryType type();

    /**
     * 会话创建条目的内容。
     *
     * @param agentKey 会话归属的智能体
     */
    record SessionCreated(String agentKey) implements EntryPayload {

        /** 智能体键缺失时报告的原因。 */
        private static final String AGENT_REQUIRED = "智能体键不能为空";

        /**
         * 校验智能体键存在。
         */
        public SessionCreated {
            Objects.requireNonNull(agentKey, AGENT_REQUIRED);
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 会话创建
         */
        @Override
        public EntryType type() {
            return EntryType.SESSION_CREATED;
        }
    }

    /**
     * 运行开始条目的内容。
     *
     * @param configHash 运行钉住的配置快照哈希
     */
    record RunStarted(ConfigSnapshotHash configHash) implements EntryPayload {

        /** 配置快照哈希缺失时报告的原因。 */
        private static final String HASH_REQUIRED = "配置快照哈希不能为空";

        /**
         * 校验配置快照哈希存在。
         */
        public RunStarted {
            Objects.requireNonNull(configHash, HASH_REQUIRED);
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 运行开始
         */
        @Override
        public EntryType type() {
            return EntryType.RUN_STARTED;
        }
    }

    /**
     * 用户输入条目的内容。
     *
     * @param text 用户输入的文本
     */
    record UserMessage(String text) implements EntryPayload {

        /** 用户输入缺失时报告的原因。 */
        private static final String TEXT_REQUIRED = "用户输入不能为空";

        /**
         * 校验文本存在。
         */
        public UserMessage {
            Objects.requireNonNull(text, TEXT_REQUIRED);
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 用户输入
         */
        @Override
        public EntryType type() {
            return EntryType.MESSAGE_USER;
        }
    }

    /**
     * 助手回复条目的内容：一次模型响应的完整文本与用量。
     *
     * @param text  回复的完整文本
     * @param usage 这次响应的用量
     */
    record AssistantMessage(String text, Usage usage) implements EntryPayload {

        /** 回复文本缺失时报告的原因。 */
        private static final String TEXT_REQUIRED = "回复文本不能为空";

        /**
         * 校验文本与用量存在。
         */
        public AssistantMessage {
            Objects.requireNonNull(text, TEXT_REQUIRED);
            Objects.requireNonNull(usage, "用量不能为空");
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 助手回复
         */
        @Override
        public EntryType type() {
            return EntryType.MESSAGE_ASSISTANT;
        }
    }

    /**
     * 运行结束条目的内容：终态、结束原因与累计用量。
     *
     * @param status 运行的终态
     * @param cause  结束原因
     * @param usage  整个运行的累计用量
     */
    record RunFinished(RunStatus status, FinishCause cause, Usage usage) implements EntryPayload {

        /** 运行状态缺失时报告的原因。 */
        private static final String STATUS_REQUIRED = "运行状态不能为空";

        /**
         * 校验三个组成部分都存在，且状态是终态。
         */
        public RunFinished {
            Objects.requireNonNull(status, STATUS_REQUIRED);
            Objects.requireNonNull(cause, "结束原因不能为空");
            Objects.requireNonNull(usage, "用量不能为空");
            if (!status.terminal()) {
                throw new IllegalArgumentException("结束条目里的运行状态必须是终态，实际是 " + status);
            }
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 运行结束
         */
        @Override
        public EntryType type() {
            return EntryType.RUN_FINISHED;
        }
    }
}
