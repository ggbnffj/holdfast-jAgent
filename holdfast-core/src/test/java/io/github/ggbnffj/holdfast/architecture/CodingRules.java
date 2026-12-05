package io.github.ggbnffj.holdfast.architecture;

import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.body.TypeDeclaration;
import com.github.javaparser.ast.expr.ObjectCreationExpr;
import com.github.javaparser.ast.stmt.Statement;

import java.util.ArrayList;
import java.util.List;

/**
 * 编码规则检查的总入口：把一批源文件依次交给各组规则，汇总成违规信息。
 *
 * 职责说明：
 * 规则按检查手段分成五组，各自是一个类。命名与字面量看语法树，格式看掩码文本，注释看语法树上挂着的注释，
 * 语句看控制流的语法树，接口用法看方法调用与字段访问。这里只负责调度、汇总，以及几处共用的定位工具。
 *
 * 约束说明：
 * 解析失败的文件只报一条基线违规，不再进入其余规则，避免在同一个错误上重复报。
 * 违规信息的格式固定为：文件标签:行号 [条款出处] 说明，方便人与工具按条款归类。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class CodingRules {

    private static final String SEPARATOR = ":";
    private static final String OPEN_BRACKET = " [";
    private static final String CLOSE_BRACKET = "] ";
    private static final char LINE_BREAK = '\n';
    private static final int FIRST_LINE = 1;
    private static final int LINE_OFFSET = 1;

    private CodingRules() {
    }

    /**
     * 对一批源文件执行全部编码规则。
     *
     * @param sources 源文件
     * @return 违规信息，每条形如：文件标签:行号 [条款出处] 说明
     */
    static List<String> all(List<Parsed> sources) {
        List<Parsed> parsed = sources.stream().filter(Parsed::parsable).toList();
        List<String> violations = new ArrayList<>(parsable(sources));
        violations.addAll(NamingRules.check(parsed));
        violations.addAll(FormatRules.check(parsed));
        violations.addAll(CommentRules.check(parsed));
        violations.addAll(StatementRules.check(parsed));
        violations.addAll(ApiUsageRules.check(parsed));
        return violations;
    }

    /**
     * 找出解析失败的源文件。
     *
     * @param sources 源文件
     * @return 违规信息
     */
    static List<String> parsable(List<Parsed> sources) {
        List<String> violations = new ArrayList<>();
        for (Parsed source : sources) {
            if (!source.parsable()) {
                violations.add(violation(source, FIRST_LINE, Rule.PARSABLE, "源文件无法按 Java 17 语法解析"));
            }
        }
        return violations;
    }

    /**
     * 生成一条违规信息。
     *
     * @param source 源文件
     * @param line   行号，从 1 开始
     * @param rule   被违反的规则
     * @param detail 说明
     * @return 形如：文件标签:行号 [条款出处] 说明
     */
    static String violation(Parsed source, int line, Rule rule, String detail) {
        return source.label() + SEPARATOR + line + OPEN_BRACKET + rule.reference() + CLOSE_BRACKET + detail;
    }

    /**
     * 语法树节点所在的行号。
     *
     * @param node 语法树节点
     * @return 行号，节点没有位置信息时为 1
     */
    static int line(Node node) {
        return node.getRange().map(range -> range.begin.line).orElse(FIRST_LINE);
    }

    /**
     * 掩码文本里某个下标所在的行号。掩码与原文等长且保留换行，所以两边算出的行号一致。
     *
     * @param text  掩码文本
     * @param index 下标
     * @return 行号，从 1 开始
     */
    static int line(String text, int index) {
        long breaks = text.substring(0, index).chars().filter(character -> character == LINE_BREAK).count();
        return (int) breaks + LINE_OFFSET;
    }

    /**
     * 判断一个类型声明是不是方法里的局部类或匿名类。它们的命名与注释随所在方法走，不单独检查。
     *
     * @param type 类型声明
     * @return 是局部类或匿名类的内部表示时为 true
     */
    static boolean isLocalType(TypeDeclaration<?> type) {
        return type.getParentNode()
                .map(parent -> parent instanceof Statement || parent instanceof ObjectCreationExpr)
                .orElse(false);
    }
}
