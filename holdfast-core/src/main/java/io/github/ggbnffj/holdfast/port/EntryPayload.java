package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.Map;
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
     * 运行续跑条目的内容：新的持有者已经重建状态，从安全点继续。
     *
     * @param cause 续跑原因：接管、信号到达或截止时间先到
     */
    record RunResumed(ResumeCause cause) implements EntryPayload {

        /**
         * 校验续跑原因存在；旧数据缺这个字段时按接管处理。
         */
        public RunResumed {
            if (cause == null) {
                cause = ResumeCause.TAKEOVER;
            }
        }

        /**
         * 接管续跑，兼容一期没有原因的写法。
         */
        public RunResumed() {
            this(ResumeCause.TAKEOVER);
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 运行续跑
         */
        @Override
        public EntryType type() {
            return EntryType.RUN_RESUMED;
        }
    }

    /**
     * 路由决策条目的内容：一次请求选择的智能体、配置版本、A/B 分配与原因。
     *
     * 由受理时写在开场提交里；回放读取它即可复现当时的路由结果，不重新询问路由器。
     *
     * @param agentKey      选中的智能体键
     * @param configVersion 配置版本名，可空
     * @param variant       A/B 分配标识，可空
     * @param reason        决策说明，可空
     */
    record RouteDecided(String agentKey, String configVersion, String variant, String reason) implements EntryPayload {

        /** 智能体键缺失或为空白时报告的原因。 */
        private static final String AGENT_REQUIRED = "路由决策条目必须给出智能体键";

        /**
         * 校验智能体键，可选字段为空白时按空处理。
         */
        public RouteDecided {
            Objects.requireNonNull(agentKey, AGENT_REQUIRED);
            if (agentKey.isBlank()) {
                throw new IllegalArgumentException(AGENT_REQUIRED);
            }
            configVersion = configVersion == null || configVersion.isBlank() ? null : configVersion;
            variant = variant == null || variant.isBlank() ? null : variant;
            reason = reason == null ? "" : reason;
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 路由决策
         */
        @Override
        public EntryType type() {
            return EntryType.ROUTE_DECIDED;
        }
    }

    /**
     * 技能加载条目的内容：技能名、正文与描述加正文的哈希。
     *
     * 正文随条目落库，所以接管与回放不依赖当前技能目录；技能变化不影响进行中的运行。
     *
     * @param name 技能名
     * @param body 技能正文
     * @param hash 描述与正文的哈希
     */
    record SkillLoaded(String name, String body, String hash) implements EntryPayload {

        /** 技能名、正文或哈希缺失时报告的原因。 */
        private static final String REQUIRED = "技能名、正文与哈希都不能为空";

        /**
         * 校验组成部分存在，技能名与哈希非空白。
         */
        public SkillLoaded {
            Objects.requireNonNull(name, REQUIRED);
            Objects.requireNonNull(body, REQUIRED);
            Objects.requireNonNull(hash, REQUIRED);
            if (name.isBlank() || hash.isBlank()) {
                throw new IllegalArgumentException(REQUIRED);
            }
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 技能加载
         */
        @Override
        public EntryType type() {
            return EntryType.SKILL_LOADED;
        }
    }

    /**
     * 技能卸载条目的内容：技能名与卸载原因。
     *
     * @param name   技能名
     * @param reason 卸载原因，例如预算不足
     */
    record SkillUnloaded(String name, String reason) implements EntryPayload {

        /** 技能名或原因为空白时报告的原因。 */
        private static final String REQUIRED = "技能名与卸载原因不能为空白";

        /**
         * 校验技能名与原因。
         */
        public SkillUnloaded {
            Objects.requireNonNull(name, REQUIRED);
            Objects.requireNonNull(reason, REQUIRED);
            if (name.isBlank() || reason.isBlank()) {
                throw new IllegalArgumentException(REQUIRED);
            }
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 技能卸载
         */
        @Override
        public EntryType type() {
            return EntryType.SKILL_UNLOADED;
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
     * 工具结果条目的内容：调用标识、终态、正文、是否截断、源序号与大对象引用。
     *
     * @param callId      调用标识
     * @param status      终态，不能是运行中
     * @param content     结果正文
     * @param truncated   落库时是否截断过
     * @param sourceIndex 同一助手回合里的源序号，顺序执行或旧数据为 -1
     * @param blobRef     大对象引用，没有转存时为空
     */
    record ToolResult(String callId, ToolStatus status, String content, boolean truncated, int sourceIndex,
            String blobRef) implements EntryPayload {

        /** 调用标识或终态缺失时报告的原因。 */
        private static final String REQUIRED = "调用标识与状态不能为空";

        /** 结果条目里的状态不能是运行中。 */
        private static final String NOT_TERMINAL = "工具结果条目的状态不能是运行中";

        /** 没有源序号时使用的值。 */
        private static final int NO_SOURCE_INDEX = -1;

        /**
         * 不带源序号与大对象引用的工具结果，兼容顺序执行与旧数据。
         *
         * @param callId    调用标识
         * @param status    终态
         * @param content   结果正文
         * @param truncated 是否截断
         */
        public ToolResult(String callId, ToolStatus status, String content, boolean truncated) {
            this(callId, status, content, truncated, NO_SOURCE_INDEX, null);
        }

        /**
         * 不带大对象引用的工具结果，兼容旧调用。
         *
         * @param callId      调用标识
         * @param status      终态
         * @param content     结果正文
         * @param truncated   是否截断
         * @param sourceIndex 源序号
         */
        public ToolResult(String callId, ToolStatus status, String content, boolean truncated, int sourceIndex) {
            this(callId, status, content, truncated, sourceIndex, null);
        }

        /**
         * 校验调用标识、终态与正文存在，且状态不是运行中；源序号不小于 -1。
         */
        public ToolResult {
            Objects.requireNonNull(callId, REQUIRED);
            Objects.requireNonNull(status, REQUIRED);
            Objects.requireNonNull(content, "结果正文不能为空");
            if (status == ToolStatus.RUNNING) {
                throw new IllegalArgumentException(NOT_TERMINAL);
            }
            if (sourceIndex < NO_SOURCE_INDEX) {
                throw new IllegalArgumentException("源序号不能小于 -1，实际是 " + sourceIndex);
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
     * 摘要条目的内容：早先对话的摘要，以及从哪一条条目开始保留原文。
     *
     * @param text            摘要正文
     * @param firstRetainedSeq 首个不进入摘要的条目顺序号，近期条目从这里开始
     * @param sizeBefore      压缩前的估算规模，按字符数计
     * @param usage           生成这条摘要的模型用量
     */
    record SummaryCompaction(String text, long firstRetainedSeq, int sizeBefore, Usage usage)
            implements EntryPayload {

        /** 摘要正文或用量缺失时报告的原因。 */
        private static final String REQUIRED = "摘要正文与用量不能为空";

        /** 首个保留条目的顺序号不是正数时报告的原因。 */
        private static final String SEQ_REQUIRED = "首个保留条目的顺序号必须是正数，实际是 ";

        /** 压缩前规模为负数时报告的原因。 */
        private static final String SIZE_NEGATIVE = "压缩前的规模不能是负数，实际是 ";

        /**
         * 校验正文与用量存在，保留位置为正数，规模非负。
         */
        public SummaryCompaction {
            Objects.requireNonNull(text, REQUIRED);
            Objects.requireNonNull(usage, REQUIRED);
            if (firstRetainedSeq < 1L) {
                throw new IllegalArgumentException(SEQ_REQUIRED + firstRetainedSeq);
            }
            if (sizeBefore < 0) {
                throw new IllegalArgumentException(SIZE_NEGATIVE + sizeBefore);
            }
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 摘要压缩
         */
        @Override
        public EntryType type() {
            return EntryType.SUMMARY_COMPACTION;
        }
    }

    /**
     * 审批请求条目的内容：一次待确认工具调用的工具、参数、风险、建议、作用域与截止时间。
     *
     * @param callId     调用标识
     * @param toolName   工具名
     * @param parameters 调用参数，JSON 文本
     * @param riskLevel  风险等级
     * @param suggestion 审批建议，可空
     * @param scopeRef   作用域引用，可空
     * @param deadline   审批截止时间，可空
     */
    record ApprovalRequested(String callId, String toolName, String parameters, RiskLevel riskLevel,
            String suggestion, String scopeRef, Instant deadline) implements EntryPayload {

        /** 调用标识、工具名、参数或风险等级缺失时报告的原因。 */
        private static final String REQUIRED = "调用标识、工具名、参数与风险等级都不能为空";

        /** 调用标识或工具名为空白时报告的原因。 */
        private static final String BLANK = "调用标识与工具名不能为空白";

        /**
         * 校验组成部分存在，标识非空白。
         */
        public ApprovalRequested {
            Objects.requireNonNull(callId, REQUIRED);
            Objects.requireNonNull(toolName, REQUIRED);
            Objects.requireNonNull(parameters, REQUIRED);
            Objects.requireNonNull(riskLevel, REQUIRED);
            if (callId.isBlank() || toolName.isBlank()) {
                throw new IllegalArgumentException(BLANK);
            }
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 审批请求
         */
        @Override
        public EntryType type() {
            return EntryType.APPROVAL_REQUESTED;
        }
    }

    /**
     * 审批决定条目的内容：调用标识、最终结论、审批人、理由与决定时间。
     *
     * @param callId      调用标识
     * @param status      最终结论，不能是待确认
     * @param approverRef 审批人标识
     * @param reason      决定理由，可以为空
     * @param decidedAt   决定时间
     */
    record ApprovalDecided(String callId, ApprovalStatus status, String approverRef, String reason, Instant decidedAt)
            implements EntryPayload {

        /** 调用标识、结论、审批人或决定时间缺失时报告的原因。 */
        private static final String REQUIRED = "调用标识、结论、审批人与决定时间都不能为空";

        /** 结论仍是待确认时报告的原因。 */
        private static final String PENDING = "审批决定条目的结论不能是待确认";

        /**
         * 校验组成部分存在，结论已经离开待确认；理由为空时按空字符串保存。
         */
        public ApprovalDecided {
            Objects.requireNonNull(callId, REQUIRED);
            Objects.requireNonNull(status, REQUIRED);
            Objects.requireNonNull(approverRef, REQUIRED);
            Objects.requireNonNull(decidedAt, REQUIRED);
            if (callId.isBlank() || approverRef.isBlank()) {
                throw new IllegalArgumentException(REQUIRED);
            }
            if (!status.decided()) {
                throw new IllegalArgumentException(PENDING);
            }
            reason = reason == null ? "" : reason;
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 审批决定
         */
        @Override
        public EntryType type() {
            return EntryType.APPROVAL_DECIDED;
        }
    }

    /**
     * 人工对账裁决条目的内容：原运行、调用、结论、裁决人、理由与时间。
     *
     * 由后继运行的持有者在启动提交里补写，决策 API 自己不写会话条目，保持单写者。
     *
     * @param callId       原工具调用标识
     * @param decision     人工裁决
     * @param decidedBy    裁决人标识
     * @param reason       裁决理由或人工结论，可以为空
     * @param decidedAt    裁决时间
     * @param originalRunId 原运行标识
     */
    record ReconciliationDecided(String callId, ReconciliationDecision decision, String decidedBy, String reason,
            Instant decidedAt, RunId originalRunId) implements EntryPayload {

        /** 调用标识、裁决、裁决人、决定时间或原运行缺失时报告的原因。 */
        private static final String REQUIRED = "调用标识、裁决、裁决人、决定时间与原运行都不能为空";

        /**
         * 校验组成部分存在，调用标识与裁决人非空白；理由为空时按空字符串保存。
         */
        public ReconciliationDecided {
            Objects.requireNonNull(callId, REQUIRED);
            Objects.requireNonNull(decision, REQUIRED);
            Objects.requireNonNull(decidedBy, REQUIRED);
            Objects.requireNonNull(decidedAt, REQUIRED);
            Objects.requireNonNull(originalRunId, REQUIRED);
            if (callId.isBlank() || decidedBy.isBlank()) {
                throw new IllegalArgumentException(REQUIRED);
            }
            reason = reason == null ? "" : reason;
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 对账裁决
         */
        @Override
        public EntryType type() {
            return EntryType.RECONCILIATION_DECIDED;
        }
    }

    /**
     * 链式阶段开始条目的内容：阶段名、阶段起点的累计用量与开始时间。
     *
     * @param stage         阶段名
     * @param usageAtStart  阶段开始时运行的累计用量，用来在阶段结束时算出阶段用量
     * @param startedAt     阶段开始时间
     */
    record StageStarted(String stage, Usage usageAtStart, Instant startedAt) implements EntryPayload {

        /** 阶段名、用量或开始时间缺失时报告的原因。 */
        private static final String REQUIRED = "阶段名、起点用量与开始时间都不能为空";

        /**
         * 校验组成部分存在，阶段名非空白。
         */
        public StageStarted {
            Objects.requireNonNull(stage, REQUIRED);
            Objects.requireNonNull(usageAtStart, REQUIRED);
            Objects.requireNonNull(startedAt, REQUIRED);
            if (stage.isBlank()) {
                throw new IllegalArgumentException(REQUIRED);
            }
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 阶段开始
         */
        @Override
        public EntryType type() {
            return EntryType.STAGE_STARTED;
        }
    }

    /**
     * 链式阶段结束条目的内容：阶段名、转移、原因、阶段用量、结束时间与下一阶段。
     *
     * 下一阶段为空表示运行不再进入新的阶段；转移是停留、前进、跳过或退出里的最终结论，
     * 停留只在门槛没通过时留在原阶段，不会写成结束条目。
     *
     * @param stage      阶段名
     * @param transition 转移结论：ADVANCE、SKIP 或 EXIT
     * @param reason     转移原因
     * @param usage      这个阶段累计的用量
     * @param finishedAt 阶段结束时间
     * @param nextStage  进入的下一阶段，没有时为 null
     */
    record StageFinished(String stage, String transition, String reason, Usage usage, Instant finishedAt,
            String nextStage) implements EntryPayload {

        /** 阶段名、转移、原因、用量或结束时间缺失时报告的原因。 */
        private static final String REQUIRED = "阶段名、转移、原因、用量与结束时间都不能为空";

        /**
         * 校验组成部分存在，阶段名与转移非空白；下一阶段为空或非空白。
         */
        public StageFinished {
            Objects.requireNonNull(stage, REQUIRED);
            Objects.requireNonNull(transition, REQUIRED);
            Objects.requireNonNull(reason, REQUIRED);
            Objects.requireNonNull(usage, REQUIRED);
            Objects.requireNonNull(finishedAt, REQUIRED);
            if (stage.isBlank() || transition.isBlank()) {
                throw new IllegalArgumentException(REQUIRED);
            }
            if (nextStage != null && nextStage.isBlank()) {
                throw new IllegalArgumentException("下一阶段名不能为空白");
            }
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 阶段结束
         */
        @Override
        public EntryType type() {
            return EntryType.STAGE_FINISHED;
        }
    }

    /**
     * DAG 节点开始条目的内容：节点标识、输入引用与开始时间。
     *
     * @param nodeId    节点标识
     * @param inputs    输入来源到输入键的映射
     * @param startedAt 节点开始时间
     */
    record NodeStarted(String nodeId, Map<String, String> inputs, Instant startedAt) implements EntryPayload {

        /** 节点标识、输入映射或开始时间缺失时报告的原因。 */
        private static final String REQUIRED = "节点标识、输入映射与开始时间都不能为空";

        /**
         * 校验组成部分存在，节点标识非空白，输入映射冻结成不可变副本。
         */
        public NodeStarted {
            Objects.requireNonNull(nodeId, REQUIRED);
            Objects.requireNonNull(inputs, REQUIRED);
            Objects.requireNonNull(startedAt, REQUIRED);
            if (nodeId.isBlank()) {
                throw new IllegalArgumentException(REQUIRED);
            }
            inputs = Map.copyOf(inputs);
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 节点开始
         */
        @Override
        public EntryType type() {
            return EntryType.NODE_STARTED;
        }
    }

    /**
     * DAG 节点结束条目的内容：节点、终态、输出引用、输出正文、用量与错误说明。
     *
     * @param nodeId    节点标识
     * @param status    节点终态，不能是运行中
     * @param outputKey 节点的输出键
     * @param outputRef 输出引用，指向这个节点的可重建输出
     * @param output    输出正文，失败时为空串
     * @param usage     这个节点消耗的用量
     * @param error     错误说明，成功时为空串
     * @param finishedAt 节点结束时间
     */
    record NodeFinished(String nodeId, ToolStatus status, String outputKey, String outputRef, String output,
            Usage usage, String error, Instant finishedAt) implements EntryPayload {

        /** 节点标识、终态、输出键、输出引用、用量或结束时间缺失时报告的原因。 */
        private static final String REQUIRED = "节点标识、终态、输出键、输出引用、用量与结束时间都不能为空";

        /** 节点结束条目的状态不能是运行中。 */
        private static final String NOT_TERMINAL = "节点结束条目的状态不能是运行中";

        /**
         * 校验组成部分存在，状态已经离开运行中；输出与错误为空时按空字符串保存。
         */
        public NodeFinished {
            Objects.requireNonNull(nodeId, REQUIRED);
            Objects.requireNonNull(status, REQUIRED);
            Objects.requireNonNull(outputKey, REQUIRED);
            Objects.requireNonNull(outputRef, REQUIRED);
            Objects.requireNonNull(usage, REQUIRED);
            Objects.requireNonNull(finishedAt, REQUIRED);
            if (nodeId.isBlank() || outputKey.isBlank() || outputRef.isBlank()) {
                throw new IllegalArgumentException(REQUIRED);
            }
            if (status == ToolStatus.RUNNING) {
                throw new IllegalArgumentException(NOT_TERMINAL);
            }
            output = output == null ? "" : output;
            error = error == null ? "" : error;
        }

        /**
         * 这条内容对应的条目类型。
         *
         * @return 节点结束
         */
        @Override
        public EntryType type() {
            return EntryType.NODE_FINISHED;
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
