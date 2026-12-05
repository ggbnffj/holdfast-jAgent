package io.github.ggbnffj.holdfast.architecture;

import com.github.javaparser.ast.CompilationUnit;
import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.body.AnnotationMemberDeclaration;
import com.github.javaparser.ast.body.ClassOrInterfaceDeclaration;
import com.github.javaparser.ast.body.CompactConstructorDeclaration;
import com.github.javaparser.ast.body.ConstructorDeclaration;
import com.github.javaparser.ast.body.EnumConstantDeclaration;
import com.github.javaparser.ast.body.FieldDeclaration;
import com.github.javaparser.ast.body.MethodDeclaration;
import com.github.javaparser.ast.body.TypeDeclaration;
import com.github.javaparser.ast.body.VariableDeclarator;
import com.github.javaparser.ast.comments.Comment;
import com.github.javaparser.ast.comments.JavadocComment;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 注释规则，对应手册的注释规约一节的强制条款与 README 架构规范的注释规约。
 *
 * 职责说明：
 * 看语法树上挂在各声明前面的注释。生产代码里类、字段、方法都必须用 Javadoc；抽象方法与接口方法还要先说清楚做什么；
 * 顶层类型要写创建者与创建日期；枚举项逐个有注释。任何注释都不得带 Markdown 标记、HTML 标签或 Javadoc 行内标签。
 *
 * 约束说明：
 * 手册的条款针对生产代码。测试代码只要求类型有注释、公开方法有注释，因为测试工具类会随测试包导出给适配器使用。
 * 注释挂靠位置由解析器决定，注解写在 Javadoc 与声明之间时可能挂到别的节点上，这种写法本身也不该出现。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class CommentRules {

    private static final char BACKTICK = '`';
    private static final String BLOCK_TAG_PREFIX = "@";
    private static final Pattern BOLD_MARKER = Pattern.compile("\\*\\*");
    private static final Pattern HTML_TAG = Pattern.compile(
            "</?(?:a|b|big|blockquote|br|center|code|dd|div|dl|dt|em|font|h[1-6]|hr|i|img|li|ol|p|pre|s|small|span"
                    + "|strong|sub|sup|table|tbody|td|th|thead|tr|tt|u|ul)\\b[^>]*>");
    private static final Pattern TYPE_PARAMETER_DOC = Pattern.compile("@param\\s+<[^>]*>");
    private static final Pattern INLINE_TAG = Pattern.compile("\\{@\\w+");
    private static final Pattern MARKDOWN_HEADING = Pattern.compile("(?m)^[ \\t]*\\*?[ \\t]*#+[ \\t]*\\S");
    private static final Pattern AUTHOR_TAG = Pattern.compile("@author\\s+\\S+");
    private static final Pattern DATE_TAG = Pattern.compile("@date\\s+\\d{4}/\\d{2}/\\d{2}");
    private static final Pattern LETTER_OR_DIGIT = Pattern.compile("[\\p{L}\\p{N}]");

    private CommentRules() {
    }

    /**
     * 检查一批源文件的注释。
     *
     * @param sources 已解析的源文件
     * @return 违规信息
     */
    static List<String> check(List<Parsed> sources) {
        List<String> violations = new ArrayList<>();
        for (Parsed source : sources) {
            commentText(source, violations);
            CompilationUnit unit = source.unit();
            for (TypeDeclaration<?> type : unit.findAll(TypeDeclaration.class)) {
                if (!CodingRules.isLocalType(type)) {
                    typeComments(source, type, violations);
                }
            }
            for (EnumConstantDeclaration constant : unit.findAll(EnumConstantDeclaration.class)) {
                requireJavadoc(source, constant, Rule.ENUM_CONSTANT_DOCUMENTED, "枚举项 " + constant.getNameAsString(),
                        violations);
            }
            for (AnnotationMemberDeclaration member : unit.findAll(AnnotationMemberDeclaration.class)) {
                String what = "注解成员 " + member.getNameAsString();
                if (source.main()) {
                    requireJavadoc(source, member, Rule.JAVADOC_REQUIRED, what, violations);
                }
                requireDescription(source, member, what, violations);
            }
            for (MethodDeclaration method : unit.findAll(MethodDeclaration.class)) {
                String what = "方法 " + method.getNameAsString();
                boolean contract = isContractMethod(method);
                if (source.main()) {
                    requireJavadoc(source, method, Rule.JAVADOC_REQUIRED, what, violations);
                } else if (method.isPublic() && !contract) {
                    requireJavadoc(source, method, Rule.PUBLIC_METHOD_DOCUMENTED, what, violations);
                }
                if (contract) {
                    requireDescription(source, method, what, violations);
                }
            }
            fields(source, unit, violations);
            constructors(source, unit, violations);
        }
        return violations;
    }

    private static void fields(Parsed source, CompilationUnit unit, List<String> violations) {
        if (!source.main()) {
            return;
        }
        for (FieldDeclaration field : unit.findAll(FieldDeclaration.class)) {
            String names = field.getVariables().stream().map(VariableDeclarator::getNameAsString)
                    .collect(Collectors.joining(", "));
            requireJavadoc(source, field, Rule.JAVADOC_REQUIRED, "字段 " + names, violations);
        }
    }

    private static void constructors(Parsed source, CompilationUnit unit, List<String> violations) {
        for (ConstructorDeclaration constructor : unit.findAll(ConstructorDeclaration.class)) {
            Rule missing = source.main() ? Rule.JAVADOC_REQUIRED : Rule.PUBLIC_METHOD_DOCUMENTED;
            if (source.main() || constructor.isPublic()) {
                requireJavadoc(source, constructor, missing, "构造器 " + constructor.getNameAsString(), violations);
            }
        }
        for (CompactConstructorDeclaration constructor : unit.findAll(CompactConstructorDeclaration.class)) {
            Rule missing = source.main() ? Rule.JAVADOC_REQUIRED : Rule.PUBLIC_METHOD_DOCUMENTED;
            if (source.main() || constructor.isPublic()) {
                requireJavadoc(source, constructor, missing, "紧凑构造器 " + constructor.getNameAsString(), violations);
            }
        }
    }

    private static void commentText(Parsed source, List<String> violations) {
        for (Comment comment : source.unit().getAllComments()) {
            String content = comment.getContent();
            String text = TYPE_PARAMETER_DOC.matcher(content).replaceAll(" ");
            int line = CodingRules.line(comment);
            String detail = plainTextProblem(content, text);
            if (detail != null) {
                violations.add(CodingRules.violation(source, line, Rule.PLAIN_TEXT_COMMENTS, detail));
            }
        }
    }

    private static String plainTextProblem(String content, String text) {
        if (content.indexOf(BACKTICK) >= 0) {
            return "注释是纯文本，不要用反引号";
        }
        if (BOLD_MARKER.matcher(content).find()) {
            return "注释是纯文本，不要用星号加粗";
        }
        if (HTML_TAG.matcher(text).find()) {
            return "注释是纯文本，不要用 HTML 标签";
        }
        if (INLINE_TAG.matcher(text).find()) {
            return "注释是纯文本，不要用 Javadoc 行内标签";
        }
        if (MARKDOWN_HEADING.matcher(text).find()) {
            return "注释是纯文本，不要用 Markdown 标题";
        }
        return null;
    }

    private static void typeComments(Parsed source, TypeDeclaration<?> type, List<String> violations) {
        String what = "类型 " + type.getNameAsString();
        requireJavadoc(source, type, source.main() ? Rule.JAVADOC_REQUIRED : Rule.TYPE_DOCUMENTED, what, violations);
        boolean topLevel = type.getParentNode().map(parent -> parent instanceof CompilationUnit).orElse(false);
        Optional<String> javadoc = javadocOf(type);
        boolean signed = javadoc.isPresent() && AUTHOR_TAG.matcher(javadoc.get()).find()
                && DATE_TAG.matcher(javadoc.get()).find();
        if (topLevel && !signed) {
            violations.add(CodingRules.violation(source, CodingRules.line(type), Rule.AUTHOR_AND_DATE,
                    what + " 的 Javadoc 要写创建者与创建日期，日期格式为 yyyy/MM/dd"));
        }
    }

    private static void requireJavadoc(Parsed source, Node node, Rule missing, String what, List<String> violations) {
        Optional<Comment> comment = node.getComment();
        if (comment.isEmpty()) {
            violations.add(CodingRules.violation(source, CodingRules.line(node), missing, what + " 缺少 Javadoc 注释"));
            return;
        }
        if (!(comment.get() instanceof JavadocComment)) {
            violations.add(CodingRules.violation(source, CodingRules.line(comment.get()), Rule.JAVADOC_REQUIRED,
                    what + " 的注释必须用 Javadoc，不用双斜线或普通块注释"));
        }
    }

    private static Optional<String> javadocOf(Node node) {
        return node.getComment().filter(comment -> comment instanceof JavadocComment).map(Comment::getContent);
    }

    private static void requireDescription(Parsed source, Node node, String what, List<String> violations) {
        Optional<String> javadoc = javadocOf(node);
        if (javadoc.isEmpty()) {
            if (!source.main()) {
                violations.add(CodingRules.violation(source, CodingRules.line(node), Rule.ABSTRACT_METHOD_DOCUMENTED,
                        what + " 是抽象方法，缺少 Javadoc 注释"));
            }
            return;
        }
        if (!hasDescription(javadoc.get())) {
            violations.add(CodingRules.violation(source, CodingRules.line(node), Rule.ABSTRACT_METHOD_DOCUMENTED,
                    what + " 的 Javadoc 要先说明它做什么"));
        }
    }

    private static boolean isContractMethod(MethodDeclaration method) {
        if (method.isAbstract()) {
            return true;
        }
        return method.getParentNode().map(parent -> parent instanceof ClassOrInterfaceDeclaration owner
                && owner.isInterface() && !method.isPrivate()).orElse(false);
    }

    private static boolean hasDescription(String content) {
        for (String line : content.split("\n")) {
            String text = line.strip().replaceFirst("^\\*", "").strip();
            if (text.startsWith(BLOCK_TAG_PREFIX)) {
                break;
            }
            if (LETTER_OR_DIGIT.matcher(text).find()) {
                return true;
            }
        }
        return false;
    }
}
