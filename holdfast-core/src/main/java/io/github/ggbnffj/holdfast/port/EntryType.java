package io.github.ggbnffj.holdfast.port;

/**
 * 条目类型：条目流里每一条事实的种类，用稳定的小写代码标识。
 *
 * 职责说明：
 * 条目类型属于公开面。代码出现在 REST 与 SSE 的载荷里，回放时也按它辨认条目。
 * 新类型只在新的 ticket 里加入，已有类型的代码不变。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public enum EntryType {

    /** 会话创建，记录会话归属的智能体。 */
    SESSION_CREATED("session.created"),

    /** 运行开始，记录运行钉住的配置快照。 */
    RUN_STARTED("run.started"),

    /** 运行被新的持有者接管续跑。 */
    RUN_RESUMED("run.resumed"),

    /** 请求路由决策：选中的智能体、配置版本与 A/B 分配。 */
    ROUTE_DECIDED("route.decided"),

    /** 技能正文被加载进已加载技能分区。 */
    SKILL_LOADED("skill.loaded"),

    /** 技能正文从已加载技能分区卸载。 */
    SKILL_UNLOADED("skill.unloaded"),

    /** 用户输入。 */
    MESSAGE_USER("message.user"),

    /** 助手的完整回复与用量。 */
    MESSAGE_ASSISTANT("message.assistant"),

    /** 模型发起的一次工具调用。 */
    TOOL_CALL("tool.call"),

    /** 一次工具调用的结果。 */
    TOOL_RESULT("tool.result"),

    /** 运行结束，记录终态与结束原因。 */
    RUN_FINISHED("run.finished"),

    /** 压缩生成的摘要，记录摘要正文与首个保留条目的位置。 */
    SUMMARY_COMPACTION("summary.compaction"),

    /** 审批请求，记录待确认调用的工具、参数、风险与截止时间。 */
    APPROVAL_REQUESTED("approval.requested"),

    /** 审批决定，记录审批人、结论、理由与时间。 */
    APPROVAL_DECIDED("approval.decided"),

    /** 人工对账裁决，记录原运行、调用、结论与裁决人。 */
    RECONCILIATION_DECIDED("reconciliation.decided"),

    /** 链式阶段开始，记录阶段名与阶段起点的累计用量。 */
    STAGE_STARTED("stage.started"),

    /** 链式阶段结束，记录阶段名、转移、原因、阶段用量与下一阶段。 */
    STAGE_FINISHED("stage.finished"),

    /** DAG 节点开始，记录节点、输入引用与开始时间。 */
    NODE_STARTED("node.started"),

    /** DAG 节点结束，记录节点、状态、输出引用、用量与错误。 */
    NODE_FINISHED("node.finished");

    /** 条目类型的代码，例如 message.user。 */
    private final String code;

    /**
     * 用稳定的代码构造一个条目类型。
     *
     * @param code 条目类型的代码
     */
    EntryType(String code) {
        this.code = code;
    }

    /**
     * 条目类型的代码。
     *
     * @return 代码
     */
    public String code() {
        return code;
    }

    /**
     * 按代码取条目类型。
     *
     * @param code 条目类型的代码
     * @return 条目类型
     * @throws IllegalArgumentException 没有这个代码
     */
    public static EntryType fromCode(String code) {
        for (EntryType type : values()) {
            if (type.code.equals(code)) {
                return type;
            }
        }
        throw new IllegalArgumentException("没有这个条目类型代码：" + code);
    }
}
