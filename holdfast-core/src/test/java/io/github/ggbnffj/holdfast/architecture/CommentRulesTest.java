package io.github.ggbnffj.holdfast.architecture;

import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 注释规则的规则测试。
 *
 * 测试接缝说明：
 * 注释规约一节的五条里有四条由本组实现，加上 README 的三条约定，每条都用自己的违规样例核对。
 * 单行注释写在语句上方那条在格式组里实现。另外确认纯文本检查能分别认出反引号与 Javadoc 行内标签。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class CommentRulesTest {

    private static final Set<Rule> COMMENT_RULES = EnumSet.of(Rule.JAVADOC_REQUIRED, Rule.ABSTRACT_METHOD_DOCUMENTED,
            Rule.AUTHOR_AND_DATE, Rule.ENUM_CONSTANT_DOCUMENTED, Rule.PLAIN_TEXT_COMMENTS, Rule.TYPE_DOCUMENTED,
            Rule.PUBLIC_METHOD_DOCUMENTED);

    @Test
    void shouldFlagTheSampleOfEveryCommentRule() {
        for (Rule rule : COMMENT_RULES) {
            RuleAssertions.assertFlagged(CommentRules.check(List.of(RuleSamples.violating().get(rule))), rule);
        }
    }

    @Test
    void shouldFlagBacktickAndInlineTag() {
        Parsed backtick = Snippets.main("""
                /**
                 * 样例，带 `反引号`。
                 */
                private int count;
                """);
        Parsed inlineTag = Snippets.main("""
                /**
                 * 样例，带 {@code 行内标签}。
                 */
                private int size;
                """);

        RuleAssertions.assertFlagged(CommentRules.check(List.of(backtick)), Rule.PLAIN_TEXT_COMMENTS);
        RuleAssertions.assertFlagged(CommentRules.check(List.of(inlineTag)), Rule.PLAIN_TEXT_COMMENTS);
    }

    @Test
    void shouldAcceptFieldCommentsWithoutAuthorAndDate() {
        Parsed sample = Snippets.main("""
                /**
                 * 数量。
                 */
                private int count;
                """);

        assertThat(CommentRules.check(List.of(sample))).isEmpty();
    }
}
