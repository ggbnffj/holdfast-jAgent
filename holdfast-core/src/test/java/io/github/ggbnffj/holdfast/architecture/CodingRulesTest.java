package io.github.ggbnffj.holdfast.architecture;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 编码规则检查的总测试：真实仓库必须零违规，每条规则必须发现自己的样例。
 *
 * 测试接缝说明：
 * 真实仓库的部分对本仓库全部源文件执行全部规则，规则自己写的代码也在被扫的范围里，
 * 所以规则写得不对或者自己的代码不合规范都会在这里暴露。样例的部分遍历规则目录，
 * 任何一条规则没有登记样例，或者登记的样例没被报出来，测试都会失败。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class CodingRulesTest {

    private static RepoLayout repo;

    @BeforeAll
    static void locateRepository() {
        repo = RepoLayout.detect();
    }

    @Test
    void repositoryShouldPassEveryCodingRule() throws IOException {
        List<String> violations = CodingRules.all(SourceScanner.scanRepository(repo));

        assertThat(violations).isEmpty();
    }

    @Test
    void samplesShouldCoverEveryRule() {
        assertThat(RuleSamples.violating().keySet()).containsExactlyInAnyOrder(Rule.values());
    }

    @ParameterizedTest
    @EnumSource(Rule.class)
    void shouldFlagTheSampleOfEveryRule(Rule rule) {
        List<String> violations = CodingRules.all(List.of(RuleSamples.violating().get(rule)));

        RuleAssertions.assertFlagged(violations, rule);
    }

    @Test
    void shouldAcceptCompliantSamples() {
        List<String> violations = CodingRules.all(List.of(RuleSamples.compliantMain(), RuleSamples.compliantTest()));

        assertThat(violations).isEmpty();
    }
}
