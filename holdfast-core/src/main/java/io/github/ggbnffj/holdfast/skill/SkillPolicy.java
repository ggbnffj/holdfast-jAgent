package io.github.ggbnffj.holdfast.skill;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * 技能策略：配置钉住的必载技能、向模型暴露名称与描述的白名单，以及只允许显式加载的技能。
 *
 * 职责说明：
 * 必载技能在运行开始时由内核直接加载；白名单里的其余技能只把名称与描述给模型，由模型通过内置加载工具按需取正文；
 * 显式加载技能不进入技能目录，只能通过加载工具按名称取用。三者都必须是启动时扫描到的技能。
 *
 * 约束说明：
 * 名称不能为空白，同一个技能不能既必载又只允许显式加载，也不能既在白名单又只允许显式加载。
 * 属于公开面；技能的扫描与存储属于内核内部。
 *
 * @param required     必载技能名
 * @param allowed      白名单技能名
 * @param explicitOnly 只允许显式加载的技能名
 * @author liushuo
 * @date 2026/12/09
 */
public record SkillPolicy(List<String> required, List<String> allowed, List<String> explicitOnly) {

    /** 名称为空白时报告的原因。 */
    private static final String BLANK = "技能名不能为空白";

    /** 同一个技能出现在互斥分类里时报告的原因。 */
    private static final String CONFLICT = "技能不能同时是必载或白名单与只允许显式加载：";

    /**
     * 冻结三组名称，并校验互斥关系。
     */
    public SkillPolicy {
        required = copy(required);
        allowed = copy(allowed);
        explicitOnly = copy(explicitOnly);
        Set<String> explicit = new LinkedHashSet<>(explicitOnly);
        for (String name : required) {
            if (explicit.contains(name)) {
                throw new IllegalArgumentException(CONFLICT + name);
            }
        }
        for (String name : allowed) {
            if (explicit.contains(name)) {
                throw new IllegalArgumentException(CONFLICT + name);
            }
        }
    }

    /**
     * 空策略：不加载、不暴露任何技能。
     *
     * @return 空策略
     */
    public static SkillPolicy none() {
        return new SkillPolicy(List.of(), List.of(), List.of());
    }

    /**
     * 全部技能都作为白名单，供只配来源、不细分策略的场景使用。
     *
     * @param names 技能名
     * @return 策略
     */
    public static SkillPolicy allAllowed(List<String> names) {
        return new SkillPolicy(List.of(), names, List.of());
    }

    /**
     * 向模型暴露名称与描述的技能：必载与白名单，显式加载技能不暴露。
     *
     * @return 技能名集合
     */
    public Set<String> advertised() {
        Set<String> names = new LinkedHashSet<>(required);
        names.addAll(allowed);
        return names;
    }

    /**
     * 是否允许按名称加载。必载、白名单与显式加载技能都允许；其余一律不允许。
     *
     * @param name 技能名
     * @return 允许时为 true
     */
    public boolean authorized(String name) {
        return required.contains(name) || allowed.contains(name) || explicitOnly.contains(name);
    }

    /**
     * 策略里引用到的全部技能名。
     *
     * @return 技能名集合
     */
    public Set<String> names() {
        Set<String> names = new LinkedHashSet<>(required);
        names.addAll(allowed);
        names.addAll(explicitOnly);
        return names;
    }

    /**
     * 复制并校验一组技能名。
     *
     * @param values 技能名
     * @return 不可变副本
     */
    private static List<String> copy(List<String> values) {
        List<String> names = values == null ? List.of() : List.copyOf(values);
        for (String name : names) {
            Objects.requireNonNull(name, BLANK);
            if (name.isBlank()) {
                throw new IllegalArgumentException(BLANK);
            }
        }
        return names;
    }
}
