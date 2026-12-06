package io.github.ggbnffj.holdfast.internal.context;

/**
 * 模型输入的分区：稳定分区在前，易变分区在后。
 *
 * 职责说明：
 * 每个分区有稳定的代码、说明、预算与是否为必需分区。位置一旦发布就不再移动，新增分区只能追加在末尾之前
 * 预先留出的位置上；一期只填系统指令、人设与规则、业务对象快照、短期摘要与近期条目，
 * 技能目录、已加载技能、输出契约与长期记忆只留位置。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。预算按字符数计，是装配时裁剪可选分区的上限；必需分区不因预算被裁剪。
 *
 * @author liushuo
 * @date 2026/12/06
 */
enum ContextPartition {

    /** 内核生成的系统指令，运行内不变。 */
    SYSTEM("system", "系统指令", true, 2_000),

    /** 智能体配置里的提示词，版本内不变。 */
    PERSONA("persona", "人设与规则", true, 8_000),

    /** 技能目录，二期实现，一期只留位置。 */
    SKILL_CATALOG("skill_catalog", "技能目录", false, 1_000),

    /** 已加载技能，二期实现，一期只留位置。 */
    LOADED_SKILLS("loaded_skills", "已加载技能", false, 4_000),

    /** 输出契约，一期只留位置。 */
    OUTPUT_CONTRACT("output_contract", "输出契约", false, 2_000),

    /** 业务对象快照，调用方或工具注入，每次请求可能变化，可以截断。 */
    BUSINESS_SNAPSHOT("business_snapshot", "业务对象快照", false, 8_000),

    /** 短期摘要，由压缩产生。 */
    SUMMARY("summary", "短期摘要", true, 8_000),

    /** 长期记忆，三期实现，一期只留位置。 */
    LONG_TERM_MEMORY("long_term_memory", "长期记忆", false, 2_000),

    /** 近期条目，自最近摘要的保留边界起，占用剩余空间。 */
    RECENT_ENTRIES("recent_entries", "近期条目", true, Integer.MAX_VALUE);

    /** 分区代码，进入来源清单。 */
    private final String code;

    /** 分区标题，进入系统提示词。 */
    private final String title;

    /** 是否必需：必需分区不因预算被裁剪。 */
    private final boolean required;

    /** 分区预算，按字符数计；近期条目取剩余空间。 */
    private final int budgetChars;

    /**
     * 用代码、标题、是否必需与预算构造。
     *
     * @param code       分区代码
     * @param title      分区标题
     * @param required   是否必需分区
     * @param budgetChars 预算字符数
     */
    ContextPartition(String code, String title, boolean required, int budgetChars) {
        this.code = code;
        this.title = title;
        this.required = required;
        this.budgetChars = budgetChars;
    }

    /**
     * 分区代码。
     *
     * @return 代码
     */
    String code() {
        return code;
    }

    /**
     * 分区标题。
     *
     * @return 标题
     */
    String title() {
        return title;
    }

    /**
     * 是否必需分区。
     *
     * @return 必需时为 true
     */
    boolean required() {
        return required;
    }

    /**
     * 分区预算字符数。
     *
     * @return 预算字符数
     */
    int budgetChars() {
        return budgetChars;
    }
}
