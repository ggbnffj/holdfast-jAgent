package io.github.ggbnffj.holdfast.architecture;

import java.util.EnumMap;
import java.util.Map;

import static io.github.ggbnffj.holdfast.architecture.Snippets.MAIN_LABEL;
import static io.github.ggbnffj.holdfast.architecture.Snippets.TEST_LABEL;
import static io.github.ggbnffj.holdfast.architecture.Snippets.inMethod;
import static io.github.ggbnffj.holdfast.architecture.Snippets.main;
import static io.github.ggbnffj.holdfast.architecture.Snippets.test;

/**
 * 规则样例：每条规则一个违规样例，外加一份合规的生产代码与测试代码。
 *
 * 职责说明：
 * 自检测试靠它证明两件事：违规样例会被对应的规则报出来，合规样例不会被任何规则报出来。
 * 样例一律放进 Snippets 的外壳类，所以样例里除了目标违规之外最多只带注释类违规。
 *
 * 约束说明：
 * 违规片段写在文本块里，对本文件做检查时文本块内容被遮蔽，不会把样例误报成本仓库的违规。
 * 新增规则时必须同时登记样例，CodingRulesTest 会核对样例覆盖了全部规则。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class RuleSamples {

    private static final String LONG_TEXT = "a".repeat(110);

    private RuleSamples() {
    }

    /**
     * 每条规则对应的违规样例。
     *
     * @return 规则到样例的映射，键覆盖全部规则
     */
    static Map<Rule, Parsed> violating() {
        Map<Rule, Parsed> samples = new EnumMap<>(Rule.class);
        samples.put(Rule.NAME_EDGE_SYMBOL, main("""
                private int _count;
                """));
        samples.put(Rule.NAME_IN_ENGLISH, main("""
                private int total数量;
                """));
        samples.put(Rule.NO_DISCRIMINATORY_WORD, main("""
                private java.util.List<String> blackList;
                """));
        samples.put(Rule.TYPE_UPPER_CAMEL_CASE, SourceScanner.parse(MAIN_LABEL, "class lowerCase {\n}\n"));
        samples.put(Rule.MEMBER_LOWER_CAMEL_CASE, main(inMethod("int Total = 1")));
        samples.put(Rule.CONSTANT_UPPER_CASE, main("""
                private static final int maxSize = 1;
                """));
        samples.put(Rule.SPECIAL_TYPE_NAMES, main("""
                abstract class Worker {

                    abstract void work();
                }
                """));
        samples.put(Rule.ARRAY_AFTER_TYPE, main("""
                void run(String args[]) {
                }
                """));
        samples.put(Rule.BOOLEAN_WITHOUT_IS_PREFIX, main("""
                private boolean isActive;
                """));
        samples.put(Rule.PACKAGE_NAME, SourceScanner.parse(MAIN_LABEL,
                "package sample.UpperCase;\n\nclass Pkg {\n}\n"));
        samples.put(Rule.LONG_LITERAL_UPPER_CASE, main(inMethod("long value = 10l")));
        samples.put(Rule.BRACE_PLACEMENT, main("""
                void run() {
                    if (ready) {
                        call();
                    }else {
                        call();
                    }
                }
                """));
        samples.put(Rule.BRACKET_SPACING, main("""
                void run() {
                    compute( value );
                }
                """));
        samples.put(Rule.KEYWORD_SPACING, main("""
                void run() {
                    if(ready) {
                        call();
                    }
                }
                """));
        samples.put(Rule.OPERATOR_SPACING, main("""
                void run() {
                    int sum = left+right;
                }
                """));
        samples.put(Rule.TAB_CHARACTER, main("void run() {\n\tint value = 1;\n    }\n"));
        samples.put(Rule.INDENTATION, main("void run() {\n   int value = 1;\n    }\n"));
        samples.put(Rule.LINE_COMMENT_SPACING, main("""
                void run() {
                    //说明文字
                    int value = 1;
                }
                """));
        samples.put(Rule.LINE_LENGTH, main(inMethod("String text = \"" + LONG_TEXT + "\"")));
        samples.put(Rule.COMMA_SPACING, main("""
                void run() {
                    compute(left,right);
                }
                """));
        samples.put(Rule.JAVADOC_REQUIRED, main("""
                private int count;
                """));
        samples.put(Rule.ABSTRACT_METHOD_DOCUMENTED, test("""
                /**
                 * 样例抽象类。
                 */
                abstract static class Gate {

                    abstract void open();
                }
                """));
        samples.put(Rule.AUTHOR_AND_DATE, SourceScanner.parse(MAIN_LABEL, "class Plain {\n}\n"));
        samples.put(Rule.COMMENT_ON_OWN_LINE, main("""
                void run() {
                    int value = 1; // 说明
                }
                """));
        samples.put(Rule.ENUM_CONSTANT_DOCUMENTED, main("""
                enum Color {

                    RED
                }
                """));
        samples.put(Rule.SWITCH_DEFAULT, main("""
                void run() {
                    int value = 1;
                    switch (value) {
                        case 1 -> call();
                    }
                }
                """));
        samples.put(Rule.BRACES_REQUIRED, main("""
                void run() {
                    if (ready) call();
                }
                """));
        samples.put(Rule.PATTERN_PRECOMPILED, main("""
                void run() {
                    java.util.regex.Pattern pattern = java.util.regex.Pattern.compile("x");
                }
                """));
        samples.put(Rule.NO_RETURN_IN_FINALLY, main("""
                void run() {
                    try {
                        call();
                    } finally {
                        return;
                    }
                }
                """));
        samples.put(Rule.NO_STANDARD_OUTPUT, main("""
                void run() {
                    System.out.println("人肉验证");
                }
                """));
        samples.put(Rule.NO_MANUAL_VERIFICATION_OUTPUT, test("""
                void run() {
                    System.err.println("人肉验证");
                }
                """));
        samples.put(Rule.YEAR_PATTERN_LOWER_CASE, main("""
                void run() {
                    java.time.format.DateTimeFormatter.ofPattern("YYYY");
                }
                """));
        samples.put(Rule.NO_SQL_DATE_TYPES, SourceScanner.parse(MAIN_LABEL,
                "import java.sql.Date;\n\nclass Pkg {\n}\n"));
        samples.put(Rule.IS_EMPTY, main("""
                void run() {
                    boolean empty = list.size() == 0;
                }
                """));
        samples.put(Rule.NO_EXPLICIT_THREAD, main("""
                void run() {
                    Thread worker = new Thread(() -> call());
                }
                """));
        samples.put(Rule.NO_EXECUTORS_POOL, main("""
                void run() {
                    java.util.concurrent.Executors.newFixedThreadPool(1);
                }
                """));
        samples.put(Rule.PLAIN_TEXT_COMMENTS, SourceScanner.parse(MAIN_LABEL, """
                /**
                 * 样例，用 **星号** 加粗。
                 *
                 * @author liushuo
                 * @date 2026/12/05
                 */
                class Plain {
                }
                """));
        samples.put(Rule.TYPE_DOCUMENTED, test("""
                class Helper {
                }
                """));
        samples.put(Rule.PUBLIC_METHOD_DOCUMENTED, test("""
                public static class Helper {

                    public int load() {
                        return 1;
                    }
                }
                """));
        samples.put(Rule.PARSABLE, SourceScanner.parse(MAIN_LABEL, "class {{{\n"));
        return samples;
    }

    /**
     * 一份完全合规的生产代码样例。
     *
     * @return 解析结果
     */
    static Parsed compliantMain() {
        return main("""
                /**
                 * 空白处的正则，预编译成常量。
                 */
                private static final java.util.regex.Pattern WHITESPACE = java.util.regex.Pattern.compile(" ");

                /**
                 * 上限。
                 */
                private static final int MAX_SIZE = 16;

                /**
                 * 示例计算，说明它做什么。
                 *
                 * @param value 入参
                 * @return 结果
                 */
                int compute(int value) {
                    java.util.List<String> items = new java.util.ArrayList<>(MAX_SIZE);
                    if (value > 0) {
                        items.add(WHITESPACE.matcher("a b").replaceFirst("-"));
                    } else {
                        items.clear();
                    }
                    return items.isEmpty() ? value : 0;
                }
                """);
    }

    /**
     * 一份完全合规的测试代码样例。
     *
     * @return 解析结果
     */
    static Parsed compliantTest() {
        return test("""
                /**
                 * 样例内部类，说明它做什么。
                 */
                static final class Holder {

                    /**
                     * 示例方法。
                     *
                     * @return 结果
                     */
                    int load() {
                        return 1;
                    }
                }
                """);
    }
}
