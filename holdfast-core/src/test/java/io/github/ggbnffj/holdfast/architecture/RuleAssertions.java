package io.github.ggbnffj.holdfast.architecture;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 规则自检的断言工具。
 *
 * 职责说明：
 * 各组规则的测试都用同样的方式核对：违规信息里出现某条规则的条款出处。出处文字互不相同，所以按出处匹配
 * 就等于按规则匹配。失败信息里带上规则名，一眼看出是哪条规则没有发现自己的样例。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class RuleAssertions {

    private static final String REFERENCE_OPEN = "[";
    private static final String REFERENCE_CLOSE = "]";

    private RuleAssertions() {
    }

    /**
     * 断言违规信息里有一条属于给定规则。
     *
     * @param violations 某组规则对样例的检查结果
     * @param rule       期望被报出的规则
     */
    static void assertFlagged(List<String> violations, Rule rule) {
        assertThat(violations).as(rule.name())
                .anyMatch(violation -> violation.contains(REFERENCE_OPEN + rule.reference() + REFERENCE_CLOSE));
    }
}
