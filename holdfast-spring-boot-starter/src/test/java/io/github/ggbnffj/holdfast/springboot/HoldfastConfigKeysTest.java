package io.github.ggbnffj.holdfast.springboot;

import io.github.ggbnffj.holdfast.architecture.PublicSurfaceList;
import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 一期与二期配置项清单与设计的对照：漏绑、多绑与三期的项都要被发现。
 *
 * 测试接缝说明：
 * 从 HoldfastProperties 的记录结构推导属性键，与设计里的一期与二期清单逐项比较；
 * models 与 agents 是名称到对象的映射，按设计清单只登记组键，渠道生成参数三项与凭据故障切换两项
 * （备用密钥列表、故障切换开关）按通配键单独登记，其余内部字段由装配测试逐项验证。
 * 二期分组只有属性骨架，行为在对应实现票接入；三期键仍不得提前绑定。
 *
 * @author liushuo
 * @date 2026/12/07
 */
class HoldfastConfigKeysTest {

    /** 设计承诺的配置项，与公开面清单的对照测试共用同一份常量。 */
    private static final Set<String> DESIGN_KEYS = PublicSurfaceList.DESIGN_PROPERTY_KEYS;

    /** 渠道配置里按 models 映射的通配键登记的字段名：生成参数三项与凭据故障切换两项。 */
    private static final Set<String> MODEL_WILDCARD_FIELDS = Set.of(
            "reasoning-effort", "temperature", "max-output-tokens", "api-keys", "credential-failover");

    @Test
    void boundKeysShouldMatchThePhaseOneAndTwoDesignList() {
        assertThat(actualKeys()).isEqualTo(DESIGN_KEYS);
    }

    @Test
    void phaseThreeKeysShouldNotBeBound() {
        assertThat(actualKeys()).doesNotContain("holdfast.tools.parallel-enabled",
                "holdfast.tools.eager-dispatch");
    }

    /**
     * 从配置属性记录的结构推导属性键。
     *
     * @return 全部键，按字典序
     */
    private static Set<String> actualKeys() {
        Set<String> keys = new TreeSet<>();
        for (RecordComponent component : HoldfastProperties.class.getRecordComponents()) {
            String group = "holdfast." + kebab(component.getName());
            Class<?> type = component.getType();
            boolean mapping = "models".equals(component.getName()) || "agents".equals(component.getName());
            if (type.isRecord() && !mapping) {
                for (RecordComponent nested : type.getRecordComponents()) {
                    keys.add(group + "." + kebab(nested.getName()));
                }
            } else {
                keys.add(group);
                if ("models".equals(component.getName())) {
                    for (RecordComponent nested : HoldfastProperties.ModelProperties.class.getRecordComponents()) {
                        String name = kebab(nested.getName());
                        if (MODEL_WILDCARD_FIELDS.contains(name)) {
                            keys.add(group + ".*." + name);
                        }
                    }
                }
            }
        }
        return keys;
    }

    /**
     * 把驼峰字段名转成点分属性使用的短横线形式。
     *
     * @param camel 驼峰名
     * @return 短横线名
     */
    private static String kebab(String camel) {
        StringBuilder name = new StringBuilder(camel.length() + 8);
        for (char character : camel.toCharArray()) {
            if (Character.isUpperCase(character)) {
                name.append('-').append(Character.toLowerCase(character));
            } else {
                name.append(character);
            }
        }
        return name.toString();
    }
}
