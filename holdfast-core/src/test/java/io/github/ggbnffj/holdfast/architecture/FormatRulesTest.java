package io.github.ggbnffj.holdfast.architecture;

import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 代码格式规则的规则测试。
 *
 * 测试接缝说明：
 * 格式一节的九条规则加上注释规约第 4 条（单行注释写在语句上方），每条都用自己的违规样例核对。
 * 运算符空格最容易误报，所以另用一份样例确认一元运算符、强转、泛型都不报，
 * 再确认三目运算符不留空格与 else 另起一行确实会报。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class FormatRulesTest {

    private static final Set<Rule> FORMAT_RULES = EnumSet.of(Rule.BRACE_PLACEMENT, Rule.BRACKET_SPACING,
            Rule.KEYWORD_SPACING, Rule.OPERATOR_SPACING, Rule.TAB_CHARACTER, Rule.INDENTATION,
            Rule.LINE_COMMENT_SPACING, Rule.LINE_LENGTH, Rule.COMMA_SPACING, Rule.COMMENT_ON_OWN_LINE);

    @Test
    void shouldFlagTheSampleOfEveryFormatRule() {
        for (Rule rule : FORMAT_RULES) {
            RuleAssertions.assertFlagged(FormatRules.check(List.of(RuleSamples.violating().get(rule))), rule);
        }
    }

    @Test
    void shouldNotFlagUnaryOperatorsCastsAndGenerics() {
        Parsed sample = Snippets.main("""
                void run() {
                    int step = -1;
                    step = -step;
                    step = (int) -step;
                    java.util.Map<String, java.util.List<String>> table = new java.util.HashMap<>(16);
                    int mask = 1 << 3;
                    int width = Math.max(step, -step) * 2;
                }
                """);

        assertThat(FormatRules.check(List.of(sample))).isEmpty();
    }

    @Test
    void shouldFlagUnspacedTernary() {
        Parsed sample = Snippets.main("""
                void run() {
                    int value = ready?1:0;
                }
                """);

        RuleAssertions.assertFlagged(FormatRules.check(List.of(sample)), Rule.OPERATOR_SPACING);
    }

    @Test
    void shouldFlagElseOnItsOwnLineAfterBrace() {
        Parsed sample = Snippets.main("""
                void run() {
                    if (ready) {
                        call();
                    }
                    else {
                        call();
                    }
                }
                """);

        RuleAssertions.assertFlagged(FormatRules.check(List.of(sample)), Rule.BRACE_PLACEMENT);
    }

    @Test
    void shouldNotFlagAWellFormedLineComment() {
        Parsed sample = Snippets.main("""
                void run() {
                    // 说明
                    int value = 1;
                }
                """);

        assertThat(FormatRules.check(List.of(sample))).isEmpty();
    }
}
