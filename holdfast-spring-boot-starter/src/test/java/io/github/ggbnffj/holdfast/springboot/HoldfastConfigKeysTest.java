package io.github.ggbnffj.holdfast.springboot;

import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 一期配置项清单与设计第 17 章的对照：漏绑、多绑与二期三期的项都要被发现。
 *
 * 测试接缝说明：
 * 从 HoldfastProperties 的记录结构推导属性键，与设计里的一期清单逐项比较；
 * models 与 agents 是名称到对象的映射，按设计清单只登记组键，内部字段由装配测试逐项验证。
 *
 * @author liushuo
 * @date 2026/12/07
 */
class HoldfastConfigKeysTest {

    private static final Set<String> DESIGN_KEYS = Set.of(
            "holdfast.models",
            "holdfast.agents",
            "holdfast.executor.mode",
            "holdfast.executor.max-concurrent-runs",
            "holdfast.session.queue-limit",
            "holdfast.session.when-busy",
            "holdfast.lease.ttl",
            "holdfast.lease.heartbeat",
            "holdfast.recovery.enabled",
            "holdfast.recovery.scan-interval",
            "holdfast.recovery.restart-limit",
            "holdfast.cancel.grace",
            "holdfast.progress.persist-interval",
            "holdfast.model.first-token-timeout",
            "holdfast.model.idle-timeout",
            "holdfast.model.total-timeout",
            "holdfast.tools.timeout",
            "holdfast.tools.result-max-bytes",
            "holdfast.store.connection-pool-size",
            "holdfast.store.auto-upgrade",
            "holdfast.events.poll-interval",
            "holdfast.web.enabled",
            "holdfast.web.base-path",
            "holdfast.tables-prefix",
            "holdfast.telemetry.enabled");

    @Test
    void boundKeysShouldMatchThePhaseOneDesignList() {
        assertThat(actualKeys()).isEqualTo(DESIGN_KEYS);
    }

    @Test
    void phaseTwoAndThreeKeysShouldNotBeBound() {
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
