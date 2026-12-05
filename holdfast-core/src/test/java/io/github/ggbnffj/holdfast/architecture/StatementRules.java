package io.github.ggbnffj.holdfast.architecture;

import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.NodeList;
import com.github.javaparser.ast.body.ClassOrInterfaceDeclaration;
import com.github.javaparser.ast.body.CompactConstructorDeclaration;
import com.github.javaparser.ast.body.ConstructorDeclaration;
import com.github.javaparser.ast.body.FieldDeclaration;
import com.github.javaparser.ast.body.MethodDeclaration;
import com.github.javaparser.ast.body.TypeDeclaration;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.LambdaExpr;
import com.github.javaparser.ast.expr.MethodCallExpr;
import com.github.javaparser.ast.expr.ObjectCreationExpr;
import com.github.javaparser.ast.expr.StringLiteralExpr;
import com.github.javaparser.ast.expr.SwitchExpr;
import com.github.javaparser.ast.stmt.BlockStmt;
import com.github.javaparser.ast.stmt.DoStmt;
import com.github.javaparser.ast.stmt.ForEachStmt;
import com.github.javaparser.ast.stmt.ForStmt;
import com.github.javaparser.ast.stmt.IfStmt;
import com.github.javaparser.ast.stmt.ReturnStmt;
import com.github.javaparser.ast.stmt.Statement;
import com.github.javaparser.ast.stmt.SwitchEntry;
import com.github.javaparser.ast.stmt.SwitchStmt;
import com.github.javaparser.ast.stmt.TryStmt;
import com.github.javaparser.ast.stmt.WhileStmt;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 语句规则，对应手册里关于控制语句、finally、正则预编译与日期类型的强制条款。
 *
 * 职责说明：
 * 看控制流的语法树：条件与循环必须带大括号，switch 必须以 default 结尾，finally 里不能 return；
 * 再看方法调用与类型引用：方法体里不现编正则，日期格式的年份用小写 y，不用 java.sql 的日期类型。
 *
 * 约束说明：
 * finally 里的 return 只查直接属于 finally 块的语句，lambda 或嵌套方法里的 return 另算。
 * 正则预编译只查以 Pattern 为接收者的 compile 调用。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class StatementRules {

    private static final String COMPILE = "compile";
    private static final String OF_PATTERN = "ofPattern";
    private static final String SIMPLE_DATE_FORMAT = "SimpleDateFormat";
    private static final char UPPER_YEAR = 'Y';
    private static final Set<String> PATTERN_OWNERS = Set.of("Pattern", "java.util.regex.Pattern");
    private static final Pattern SQL_DATE_USAGE = Pattern.compile("\\bjava\\.sql\\.(?:Date|Time|Timestamp)\\b");

    private StatementRules() {
    }

    /**
     * 检查一批源文件的语句。
     *
     * @param sources 已解析的源文件
     * @return 违规信息
     */
    static List<String> check(List<Parsed> sources) {
        List<String> violations = new ArrayList<>();
        for (Parsed source : sources) {
            braces(source, violations);
            for (SwitchStmt statement : source.unit().findAll(SwitchStmt.class)) {
                switchDefault(source, statement.getEntries(), CodingRules.line(statement), violations);
            }
            for (SwitchExpr expression : source.unit().findAll(SwitchExpr.class)) {
                switchDefault(source, expression.getEntries(), CodingRules.line(expression), violations);
            }
            returnsInFinally(source, violations);
            for (MethodCallExpr call : source.unit().findAll(MethodCallExpr.class)) {
                String owner = call.getScope().map(Expression::toString).orElse("");
                boolean compiles = COMPILE.equals(call.getNameAsString()) && PATTERN_OWNERS.contains(owner);
                if (compiles && insideExecutableBody(call)) {
                    violations.add(CodingRules.violation(source, CodingRules.line(call), Rule.PATTERN_PRECOMPILED,
                            "正则表达式要预编译成常量，不在方法体里调用 Pattern.compile"));
                }
                if (OF_PATTERN.equals(call.getNameAsString())) {
                    yearPattern(source, literalArgument(call.getArguments()), call, violations);
                }
            }
            for (ObjectCreationExpr creation : source.unit().findAll(ObjectCreationExpr.class)) {
                if (SIMPLE_DATE_FORMAT.equals(creation.getTypeAsString())) {
                    yearPattern(source, literalArgument(creation.getArguments()), creation, violations);
                }
            }
            Matcher sqlDate = SQL_DATE_USAGE.matcher(source.code());
            while (sqlDate.find()) {
                violations.add(CodingRules.violation(source, CodingRules.line(source.code(), sqlDate.start()),
                        Rule.NO_SQL_DATE_TYPES, "不要用 " + sqlDate.group() + "，改用 java.time 的类型"));
            }
        }
        return violations;
    }

    private static void braces(Parsed source, List<String> violations) {
        for (IfStmt statement : source.unit().findAll(IfStmt.class)) {
            requireBlock(source, statement.getThenStmt(), "if 分支", violations);
            Statement elseBranch = statement.getElseStmt().filter(branch -> !(branch instanceof IfStmt)).orElse(null);
            requireBlock(source, elseBranch, "else 分支", violations);
        }
        for (ForStmt statement : source.unit().findAll(ForStmt.class)) {
            requireBlock(source, statement.getBody(), "for 循环体", violations);
        }
        for (ForEachStmt statement : source.unit().findAll(ForEachStmt.class)) {
            requireBlock(source, statement.getBody(), "foreach 循环体", violations);
        }
        for (WhileStmt statement : source.unit().findAll(WhileStmt.class)) {
            requireBlock(source, statement.getBody(), "while 循环体", violations);
        }
        for (DoStmt statement : source.unit().findAll(DoStmt.class)) {
            requireBlock(source, statement.getBody(), "do 循环体", violations);
        }
    }

    private static void requireBlock(Parsed source, Statement body, String what, List<String> violations) {
        if (body != null && !(body instanceof BlockStmt)) {
            violations.add(CodingRules.violation(source, CodingRules.line(body), Rule.BRACES_REQUIRED,
                    what + "必须用大括号，即使只有一行"));
        }
    }

    private static void switchDefault(Parsed source, NodeList<SwitchEntry> entries, int line, List<String> violations) {
        boolean endsWithDefault = !entries.isEmpty() && entries.get(entries.size() - 1).getLabels().isEmpty();
        if (!endsWithDefault) {
            violations.add(CodingRules.violation(source, line, Rule.SWITCH_DEFAULT,
                    "switch 必须包含 default 分支并且放在最后"));
        }
    }

    private static void returnsInFinally(Parsed source, List<String> violations) {
        for (TryStmt statement : source.unit().findAll(TryStmt.class)) {
            BlockStmt finallyBlock = statement.getFinallyBlock().orElse(null);
            if (finallyBlock == null) {
                continue;
            }
            for (ReturnStmt returnStatement : finallyBlock.findAll(ReturnStmt.class)) {
                if (belongsTo(finallyBlock, returnStatement)) {
                    violations.add(CodingRules.violation(source, CodingRules.line(returnStatement),
                            Rule.NO_RETURN_IN_FINALLY, "不要在 finally 块中使用 return"));
                }
            }
        }
    }

    private static boolean belongsTo(BlockStmt block, Node node) {
        Node current = node;
        while (current != block && current.getParentNode().isPresent()) {
            Node parent = current.getParentNode().orElseThrow();
            boolean nestedBody = parent instanceof LambdaExpr || parent instanceof MethodDeclaration
                    || parent instanceof ConstructorDeclaration || parent instanceof ClassOrInterfaceDeclaration;
            if (nestedBody) {
                return false;
            }
            current = parent;
        }
        return current == block;
    }

    private static boolean insideExecutableBody(Node node) {
        Node current = node;
        while (current.getParentNode().isPresent()) {
            Node parent = current.getParentNode().orElseThrow();
            boolean executable = parent instanceof MethodDeclaration || parent instanceof ConstructorDeclaration
                    || parent instanceof CompactConstructorDeclaration
                    || parent instanceof TypeDeclaration && current instanceof BlockStmt;
            boolean declaration = parent instanceof FieldDeclaration || parent instanceof TypeDeclaration;
            if (executable) {
                return true;
            }
            if (declaration) {
                return false;
            }
            current = parent;
        }
        return false;
    }

    private static String literalArgument(NodeList<Expression> arguments) {
        if (arguments.isEmpty() || !(arguments.get(0) instanceof StringLiteralExpr literal)) {
            return null;
        }
        return literal.asString();
    }

    private static void yearPattern(Parsed source, String pattern, Node node, List<String> violations) {
        if (pattern != null && pattern.indexOf(UPPER_YEAR) >= 0) {
            violations.add(CodingRules.violation(source, CodingRules.line(node), Rule.YEAR_PATTERN_LOWER_CASE,
                    "日期格式里的年份用小写 y，实际是 " + pattern));
        }
    }
}
