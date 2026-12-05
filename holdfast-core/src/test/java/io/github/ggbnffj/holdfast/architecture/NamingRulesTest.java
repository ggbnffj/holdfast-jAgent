package io.github.ggbnffj.holdfast.architecture;

import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 命名与字面量规则的规则测试。
 *
 * 测试接缝说明：
 * 命名一节的十条规则加上常量定义第 2 条，每条都用自己的违规样例核对。再补两个边界：
 * Java 风格的数组声明不报，继承异常类却不用 Exception 结尾的类要报。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class NamingRulesTest {

    private static final Set<Rule> NAMING_RULES = EnumSet.of(Rule.NAME_EDGE_SYMBOL, Rule.NAME_IN_ENGLISH,
            Rule.NO_DISCRIMINATORY_WORD, Rule.TYPE_UPPER_CAMEL_CASE, Rule.MEMBER_LOWER_CAMEL_CASE,
            Rule.CONSTANT_UPPER_CASE, Rule.SPECIAL_TYPE_NAMES, Rule.ARRAY_AFTER_TYPE, Rule.BOOLEAN_WITHOUT_IS_PREFIX,
            Rule.PACKAGE_NAME, Rule.LONG_LITERAL_UPPER_CASE);

    @Test
    void shouldFlagTheSampleOfEveryNamingRule() {
        for (Rule rule : NAMING_RULES) {
            RuleAssertions.assertFlagged(NamingRules.check(List.of(RuleSamples.violating().get(rule))), rule);
        }
    }

    @Test
    void shouldFlagExceptionWithoutSuffix() {
        Parsed sample = Snippets.main("""
                class Failure extends RuntimeException {
                }
                """);

        RuleAssertions.assertFlagged(NamingRules.check(List.of(sample)), Rule.SPECIAL_TYPE_NAMES);
    }

    @Test
    void shouldAcceptJavaStyleArrayDeclarations() {
        Parsed sample = Snippets.main("""
                void run(String[] args, int... values) {
                    int[] copy = new int[args.length];
                }
                """);

        assertThat(NamingRules.check(List.of(sample))).isEmpty();
    }
}
