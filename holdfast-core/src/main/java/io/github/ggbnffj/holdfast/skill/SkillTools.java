package io.github.ggbnffj.holdfast.skill;

/**
 * 技能相关的稳定名称：内置加载工具的名字与卸载原因。
 *
 * 职责说明：
 * 技能不定义工具；内核只提供一个内置的加载工具，按名称取正文。宿主与测试可以引用这里的常量，
 * 不必依赖内核内部类。
 *
 * 约束说明：
 * 属于公开面。工具名一旦发布不再更改。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class SkillTools {

    /** 内置加载工具的名字。 */
    public static final String LOAD = "skill_load";

    /** 因为已加载技能分区预算不足而被 LRU 卸载的原因。 */
    public static final String UNLOAD_BUDGET = "BUDGET";

    /**
     * 工具类，不允许实例化。
     */
    private SkillTools() {
    }
}
