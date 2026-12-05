package io.github.ggbnffj.holdfast.architecture;

import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 语句规则的规则测试。
 *
 * 测试接缝说明：
 * 六条规则每条都用自己的违规样例核对。另补三个边界：default 不在最后要报，
 * finally 里的 lambda 返回不算 finally 返回，小写 y 的日期格式不报。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class StatementRulesTest {

    private static final Set<Rule> STATEMENT_RULES = EnumSet.of(Rule.SWITCH_DEFAULT, Rule.BRACES_REQUIRED,
            Rule.PATTERN_PRECOMPILED, Rule.NO_RETURN_IN_FINALLY, Rule.YEAR_PATTERN_LOWER_CASE, Rule.NO_SQL_DATE_TYPES);

    @Test
    void shouldFlagTheSampleOfEveryStatementRule() {
        for (Rule rule : STATEMENT_RULES) {
            RuleAssertions.assertFlagged(StatementRules.check(List.of(RuleSamples.violating().get(rule))), rule);
        }
    }

    @Test
    void shouldFlagDefaultThatIsNotLast() {
        Parsed sample = Snippets.main("""
                void run() {
                    int value = 1;
                    switch (value) {
                        default -> call();
                        case 1 -> call();
                    }
                }
                """);

        RuleAssertions.assertFlagged(StatementRules.check(List.of(sample)), Rule.SWITCH_DEFAULT);
    }

    @Test
    void shouldNotFlagReturnInsideALambdaInFinally() {
        Parsed sample = Snippets.main("""
                void run() {
                    try {
                        call();
                    } finally {
                        Runnable cleanup = () -> {
                            return;
                        };
                    }
                }
                """);

        assertThat(StatementRules.check(List.of(sample))).isEmpty();
    }

    @Test
    void shouldNotFlagLowerCaseYearPattern() {
        Parsed sample = Snippets.main("""
                void run() {
                    java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd");
                }
                """);

        assertThat(StatementRules.check(List.of(sample))).isEmpty();
    }
}
