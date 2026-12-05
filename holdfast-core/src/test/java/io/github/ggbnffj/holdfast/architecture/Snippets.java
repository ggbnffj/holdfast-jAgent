package io.github.ggbnffj.holdfast.architecture;

/**
 * 源码样例的骨架：用一段完全合规的类包住被检查的代码，得到一份完整的源文件。
 *
 * 职责说明：
 * 规则自检时不可能只写一条违规语句，否则其余规则会一起报出来，分不清是谁发现的。所以违规片段一律放进
 * 一个命名、注释、格式都合规的外壳类里，片段自己用四空格缩进，读起来与真实源码一致。
 *
 * 约束说明：
 * 文件标签决定样例算生产代码还是测试代码。标签里含 src/main/java 的按生产代码检查。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class Snippets {

    /** 生产代码样例的文件标签。 */
    static final String MAIN_LABEL = "src/main/java/sample/Sample.java";

    /** 测试代码样例的文件标签。 */
    static final String TEST_LABEL = "src/test/java/sample/Sample.java";

    private static final String STATEMENT_END = ";\n";
    private static final String STATEMENT_INDENT = "        ";
    private static final String METHOD_OPEN = "    void run() {\n";
    private static final String METHOD_CLOSE = "    }\n";
    private static final String TYPE_END = "}\n";

    private Snippets() {
    }

    /**
     * 生产代码样例。
     *
     * @param body 类的成员，四空格缩进
     * @return 解析结果
     */
    static Parsed main(String body) {
        return SourceScanner.parse(MAIN_LABEL, wrap(body));
    }

    /**
     * 测试代码样例。
     *
     * @param body 类的成员，四空格缩进
     * @return 解析结果
     */
    static Parsed test(String body) {
        return SourceScanner.parse(TEST_LABEL, wrap(body));
    }

    /**
     * 把几条单行语句放进一个方法里。
     *
     * @param statements 语句，不带分号与行尾换行
     * @return 方法的源码，四空格缩进
     */
    static String inMethod(String... statements) {
        StringBuilder body = new StringBuilder(METHOD_OPEN);
        for (String statement : statements) {
            body.append(STATEMENT_INDENT).append(statement).append(STATEMENT_END);
        }
        return body.append(METHOD_CLOSE).toString();
    }

    /**
     * 外壳类的源码：包名、带创建者与日期的 Javadoc、类头，后面接片段与类的右大括号。
     *
     * @param body 类的成员
     * @return 完整的源文件
     */
    static String wrap(String body) {
        return """
                package sample;

                /**
                 * 样例类型，用来承载被检查的代码。
                 *
                 * @author liushuo
                 * @date 2026/12/05
                 */
                public final class Sample {
                """ + body + TYPE_END;
    }
}
