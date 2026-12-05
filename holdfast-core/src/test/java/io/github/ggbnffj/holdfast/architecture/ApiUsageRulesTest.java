package io.github.ggbnffj.holdfast.architecture;

import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 接口用法规则的规则测试。
 *
 * 测试接缝说明：
 * 五条规则每条都用自己的违规样例核对。另补三个边界：虚拟线程工厂不报，
 * size() 与 0 以外的数比较不报，测试代码里直接建线程不报。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class ApiUsageRulesTest {

    private static final Set<Rule> API_USAGE_RULES = EnumSet.of(Rule.NO_STANDARD_OUTPUT,
            Rule.NO_MANUAL_VERIFICATION_OUTPUT, Rule.IS_EMPTY, Rule.NO_EXPLICIT_THREAD, Rule.NO_EXECUTORS_POOL);

    @Test
    void shouldFlagTheSampleOfEveryApiUsageRule() {
        for (Rule rule : API_USAGE_RULES) {
            RuleAssertions.assertFlagged(ApiUsageRules.check(List.of(RuleSamples.violating().get(rule))), rule);
        }
    }

    @Test
    void shouldNotFlagVirtualThreadFactoryInProductionCode() {
        Parsed sample = Snippets.main("""
                void run() {
                    java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor();
                }
                """);

        assertThat(ApiUsageRules.check(List.of(sample))).isEmpty();
    }

    @Test
    void shouldNotFlagSizeComparedWithOtherNumbers() {
        Parsed sample = Snippets.main("""
                void run() {
                    boolean single = list.size() == 1;
                }
                """);

        assertThat(ApiUsageRules.check(List.of(sample))).isEmpty();
    }

    @Test
    void shouldNotFlagThreadsCreatedInTests() {
        Parsed sample = Snippets.test("""
                void run() {
                    Thread worker = new Thread(() -> call());
                }
                """);

        assertThat(ApiUsageRules.check(List.of(sample))).isEmpty();
    }
}
