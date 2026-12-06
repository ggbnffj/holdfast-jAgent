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
     * 用户输入条目的内容。插话是在运行中补充进来的输入，回合结束时从收件箱取走并落成这种条目。
     *
     * @param text      用户输入的文本
     * @param interjection 是否是运行中的插话
     */
    record UserMessage(String text, boolean interjection) implements EntryPayload {

        /** 用户输入缺失时报告的原因。 */
        private static final String TEXT_REQUIRED = "用户输入不能为空";

        /**
         * 校验文本存在。
         */
        public UserMessage {
            Objects.requireNonNull(text, TEXT_REQUIRED);
        }

        /**
         * 一条不是插话的用户输入。
         *
         * @param text 用户输入的文本
         */
        public UserMessage(String text) {
            this(text, false);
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
     * 助手回复条目的内容：一次模型响应的完整文本、用量与结束原因。
     *
     * @param text         回复的完整文本
     * @param usage        这次响应的用量
     * @param finishReason 结束原因，长度截断时留下痕迹
     */
    record AssistantMessage(String text, Usage usage, FinishReason finishReason) implements EntryPayload {

        /** 回复文本缺失时报告的原因。 */
        private static final String TEXT_REQUIRED = "回复文本不能为空";

        /**
         * 校验文本、用量与结束原因存在。
         */
        public AssistantMessage {
            Objects.requireNonNull(text, TEXT_REQUIRED);
            Objects.requireNonNull(usage, "用量不能为空");
            Objects.requireNonNull(finishReason, "结束原因不能为空");
        }

        /**
         * 正常结束的助手回复。
         *
         * @param text  回复的完整文本
         * @param usage 这次响应的用量
         */
        public AssistantMessage(String text, Usage usage) {
            this(text, usage, FinishReason.STOP);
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
     * 工具调用条目的内容：模型请求调用哪个工具、参数是什么、风险等级如何。
     *
     * @param callId     调用标识
     * @param toolName   工具名
     * @param arguments  参数 JSON 文本
     * @param riskLevel  风险等级
     */
    record ToolCallRequest(String callId, String toolName, String arguments, RiskLevel riskLevel)
            implements EntryPayload {

        /** 调用标识、工具名或风险等级缺失时报告的原因。 */
        private static final String REQUIRED = "调用标识、工具名与风险等级都不能为空";

        /** 调用标识或工具名为空白时报告的原因。 */
        private static final String ID_REQUIRED = "调用标识与工具名不能为空白";

        /**
         * 校验调用标识、工具名、参数与风险等级存在。
         */
        public ToolCallRequest {
            Objects.requireNonNull(callId, REQUIRED);
            Objects.requireNonNull(toolName, REQUIRED);
            Objects.requireNonNull(arguments, "参数不能为空");
            Objects.requireNonNull(riskLevel, REQUIRED);
            if (callId.isBlank() || toolName.isBlank()) {
                throw new IllegalArgumentException(ID_REQUIRED);
            }
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 工具调用
         */
        @Override
        public EntryType type() {
            return EntryType.TOOL_CALL;
        }
    }

    /**
     * 工具结果条目的内容：调用标识、终态、正文与是否截断。
     *
     * @param callId    调用标识
     * @param status    终态，不能是运行中
     * @param content   结果正文
     * @param truncated 落库时是否截断过
     */
    record ToolResult(String callId, ToolStatus status, String content, boolean truncated) implements EntryPayload {

        /** 调用标识或终态缺失时报告的原因。 */
        private static final String REQUIRED = "调用标识与状态不能为空";

        /** 结果条目里的状态不能是运行中。 */
        private static final String NOT_TERMINAL = "工具结果条目的状态不能是运行中";

        /**
         * 校验调用标识、终态与正文存在，且状态不是运行中。
         */
        public ToolResult {
            Objects.requireNonNull(callId, REQUIRED);
            Objects.requireNonNull(status, REQUIRED);
            Objects.requireNonNull(content, "结果正文不能为空");
            if (status == ToolStatus.RUNNING) {
                throw new IllegalArgumentException(NOT_TERMINAL);
            }
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 工具结果
         */
        @Override
        public EntryType type() {
            return EntryType.TOOL_RESULT;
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
