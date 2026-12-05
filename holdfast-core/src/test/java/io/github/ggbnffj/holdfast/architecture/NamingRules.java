package io.github.ggbnffj.holdfast.architecture;

import com.github.javaparser.ast.CompilationUnit;
import com.github.javaparser.ast.PackageDeclaration;
import com.github.javaparser.ast.body.AnnotationDeclaration;
import com.github.javaparser.ast.body.AnnotationMemberDeclaration;
import com.github.javaparser.ast.body.ClassOrInterfaceDeclaration;
import com.github.javaparser.ast.body.EnumConstantDeclaration;
import com.github.javaparser.ast.body.FieldDeclaration;
import com.github.javaparser.ast.body.MethodDeclaration;
import com.github.javaparser.ast.body.Parameter;
import com.github.javaparser.ast.body.RecordDeclaration;
import com.github.javaparser.ast.body.TypeDeclaration;
import com.github.javaparser.ast.body.VariableDeclarator;
import com.github.javaparser.ast.comments.Comment;
import com.github.javaparser.ast.expr.LongLiteralExpr;
import com.github.javaparser.ast.expr.SimpleName;
import com.github.javaparser.ast.type.ClassOrInterfaceType;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 命名与字面量规则，对应手册的命名风格一节与常量定义第 2 条。
 *
 * 职责说明：
 * 逐个检查语法树里的包名、类型名、方法名、参数名、变量名、常量名、枚举项，以及 long 字面量与数组声明的写法。
 * 构造器的名字必须与类名相同，所以不单独检查。
 *
 * 约束说明：
 * 包名是否单数、缩写是否达意这类需要语义判断的内容不做机械检查，这里只查能从拼写上确定的条件。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class NamingRules {

    private static final String UNDERSCORE = "_";
    private static final String DOLLAR = "$";
    private static final String BOOLEAN_PRIMITIVE = "boolean";
    private static final String BOOLEAN_WRAPPER = "Boolean";
    private static final String SERIAL_VERSION_UID = "serialVersionUID";
    private static final String EXCEPTION_SUFFIX = "Exception";
    private static final String THROWABLE = "Throwable";
    private static final String TEST_SUFFIX = "Test";
    private static final String TEST_SOURCES = "src/test/java";
    private static final String PACKAGE_SEPARATOR = "\\.";
    private static final String LOWERCASE_LONG_SUFFIX = "l";
    private static final String ABSTRACT_PREFIX = "Abstract";
    private static final String BASE_PREFIX = "Base";
    private static final Pattern TYPE_NAME = Pattern.compile("[A-Z][A-Za-z0-9]*");
    private static final Pattern MEMBER_NAME = Pattern.compile("[a-z][A-Za-z0-9]*");
    private static final Pattern CONSTANT_NAME = Pattern.compile("[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)*");
    private static final Pattern PACKAGE_SEGMENT = Pattern.compile("[a-z]+");
    private static final Pattern BOOLEAN_IS_PREFIX = Pattern.compile("is[A-Z0-9].*");
    private static final Pattern ASCII_ONLY = Pattern.compile("[\\x00-\\x7F]+");
    private static final Pattern DISCRIMINATORY_WORD = Pattern.compile("(?i)(?:black|white)[_-]?list|slave");
    private static final Pattern NON_STANDARD_TEST_SUFFIX = Pattern.compile(".*(?:Tests|TestCase|IT)");
    private static final Pattern C_STYLE_ARRAY = Pattern.compile(
            "\\b(?:[A-Za-z_][A-Za-z0-9_]*)\\s+([A-Za-z_][A-Za-z0-9_]*)\\[\\s*\\](?=\\s*[;=,)])");

    private NamingRules() {
    }

    /**
     * 检查一批源文件的命名与字面量。
     *
     * @param sources 已解析的源文件
     * @return 违规信息
     */
    static List<String> check(List<Parsed> sources) {
        List<String> violations = new ArrayList<>();
        for (Parsed source : sources) {
            CompilationUnit unit = source.unit();
            packageName(source, violations);
            identifiers(source, violations);
            for (TypeDeclaration<?> type : unit.findAll(TypeDeclaration.class)) {
                if (CodingRules.isLocalType(type)) {
                    continue;
                }
                typeName(source, type, violations);
                specialNames(source, type, violations);
            }
            for (Parameter parameter : unit.findAll(Parameter.class)) {
                memberName(source, parameter.getNameAsString(), CodingRules.line(parameter), violations);
            }
            for (VariableDeclarator variable : unit.findAll(VariableDeclarator.class)) {
                if (!isField(variable)) {
                    memberName(source, variable.getNameAsString(), CodingRules.line(variable), violations);
                }
            }
            for (MethodDeclaration method : unit.findAll(MethodDeclaration.class)) {
                memberName(source, method.getNameAsString(), CodingRules.line(method), violations);
            }
            for (AnnotationMemberDeclaration member : unit.findAll(AnnotationMemberDeclaration.class)) {
                memberName(source, member.getNameAsString(), CodingRules.line(member), violations);
            }
            for (FieldDeclaration field : unit.findAll(FieldDeclaration.class)) {
                fields(source, field, violations);
            }
            for (EnumConstantDeclaration constant : unit.findAll(EnumConstantDeclaration.class)) {
                constantName(source, constant.getNameAsString(), CodingRules.line(constant), violations);
            }
            for (Parameter component : recordComponents(unit)) {
                int line = CodingRules.line(component);
                booleanName(source, component.getTypeAsString(), component.getNameAsString(), line, violations);
            }
            for (LongLiteralExpr literal : unit.findAll(LongLiteralExpr.class)) {
                longLiteral(source, literal, violations);
            }
            discriminatoryWords(source, violations);
            arrays(source, violations);
        }
        return violations;
    }

    private static void packageName(Parsed source, List<String> violations) {
        Optional<PackageDeclaration> declaration = source.unit().getPackageDeclaration();
        if (declaration.isEmpty()) {
            return;
        }
        String name = declaration.get().getNameAsString();
        for (String segment : name.split(PACKAGE_SEPARATOR)) {
            if (!PACKAGE_SEGMENT.matcher(segment).matches()) {
                violations.add(CodingRules.violation(source, CodingRules.line(declaration.get()), Rule.PACKAGE_NAME,
                        "包名 " + name + " 的每一段都要是一个小写的英语单词"));
            }
        }
    }

    private static void identifiers(Parsed source, List<String> violations) {
        for (SimpleName name : source.unit().findAll(SimpleName.class)) {
            String identifier = name.asString();
            if (identifier.isBlank()) {
                continue;
            }
            int line = CodingRules.line(name);
            boolean edged = identifier.startsWith(UNDERSCORE) || identifier.startsWith(DOLLAR)
                    || identifier.endsWith(UNDERSCORE) || identifier.endsWith(DOLLAR);
            if (edged) {
                violations.add(CodingRules.violation(source, line, Rule.NAME_EDGE_SYMBOL,
                        "命名 " + identifier + " 不能以下划线或美元符号开始或结束"));
            }
            if (!ASCII_ONLY.matcher(identifier).matches()) {
                violations.add(CodingRules.violation(source, line, Rule.NAME_IN_ENGLISH,
                        "命名 " + identifier + " 只用英文，不用拼音或中文"));
            }
        }
    }

    private static void typeName(Parsed source, TypeDeclaration<?> type, List<String> violations) {
        String name = type.getNameAsString();
        if (!TYPE_NAME.matcher(name).matches()) {
            violations.add(CodingRules.violation(source, CodingRules.line(type), Rule.TYPE_UPPER_CAMEL_CASE,
                    "类名 " + name + " 要用 UpperCamelCase 风格"));
        }
    }

    private static void specialNames(Parsed source, TypeDeclaration<?> type, List<String> violations) {
        String name = type.getNameAsString();
        int line = CodingRules.line(type);
        boolean topLevel = type.getParentNode().map(parent -> parent instanceof CompilationUnit).orElse(false);
        if (type instanceof ClassOrInterfaceDeclaration declaration) {
            boolean unprefixedAbstract = !declaration.isInterface() && declaration.isAbstract()
                    && !name.startsWith(ABSTRACT_PREFIX) && !name.startsWith(BASE_PREFIX);
            if (unprefixedAbstract) {
                violations.add(CodingRules.violation(source, line, Rule.SPECIAL_TYPE_NAMES,
                        "抽象类 " + name + " 要以 Abstract 或 Base 开头"));
            }
            for (ClassOrInterfaceType parent : declaration.getExtendedTypes()) {
                String parentName = parent.getNameAsString();
                boolean throwsType = parentName.endsWith(EXCEPTION_SUFFIX) || THROWABLE.equals(parentName);
                if (throwsType && !name.endsWith(EXCEPTION_SUFFIX)) {
                    violations.add(CodingRules.violation(source, line, Rule.SPECIAL_TYPE_NAMES,
                            "继承 " + parentName + " 的类要以 Exception 结尾"));
                }
            }
        }
        boolean misnamedTest = source.label().contains(TEST_SOURCES) && topLevel && !name.endsWith(TEST_SUFFIX)
                && NON_STANDARD_TEST_SUFFIX.matcher(name).matches();
        if (misnamedTest) {
            violations.add(CodingRules.violation(source, line, Rule.SPECIAL_TYPE_NAMES,
                    "测试类 " + name + " 要以 Test 结尾"));
        }
    }

    private static void memberName(Parsed source, String name, int line, List<String> violations) {
        if (!MEMBER_NAME.matcher(name).matches()) {
            violations.add(CodingRules.violation(source, line, Rule.MEMBER_LOWER_CAMEL_CASE,
                    "方法、参数、变量 " + name + " 要用 lowerCamelCase 风格"));
        }
    }

    private static void constantName(Parsed source, String name, int line, List<String> violations) {
        if (!SERIAL_VERSION_UID.equals(name) && !CONSTANT_NAME.matcher(name).matches()) {
            violations.add(CodingRules.violation(source, line, Rule.CONSTANT_UPPER_CASE,
                    "常量 " + name + " 要全部大写，单词间用下划线隔开"));
        }
    }

    private static void fields(Parsed source, FieldDeclaration field, List<String> violations) {
        boolean constant = field.isStatic() && field.isFinal() || declaredInContract(field);
        for (VariableDeclarator variable : field.getVariables()) {
            String name = variable.getNameAsString();
            int line = CodingRules.line(variable);
            if (constant) {
                constantName(source, name, line, violations);
            }
            booleanName(source, variable.getTypeAsString(), name, line, violations);
        }
    }

    private static boolean declaredInContract(FieldDeclaration field) {
        return field.getParentNode().map(parent -> parent instanceof ClassOrInterfaceDeclaration owner
                && owner.isInterface() || parent instanceof AnnotationDeclaration).orElse(false);
    }

    /**
     * 字段的声明在 fields 里按常量与普通字段分别检查，这里把它从局部变量的检查里排除。
     */
    private static boolean isField(VariableDeclarator variable) {
        return variable.getParentNode().map(parent -> parent instanceof FieldDeclaration).orElse(false);
    }

    private static void booleanName(Parsed source, String type, String name, int line, List<String> violations) {
        boolean bool = BOOLEAN_PRIMITIVE.equals(type) || BOOLEAN_WRAPPER.equals(type);
        if (bool && BOOLEAN_IS_PREFIX.matcher(name).matches()) {
            violations.add(CodingRules.violation(source, line, Rule.BOOLEAN_WITHOUT_IS_PREFIX,
                    "布尔变量 " + name + " 不要加 is 前缀"));
        }
    }

    private static List<Parameter> recordComponents(CompilationUnit unit) {
        List<Parameter> components = new ArrayList<>();
        for (RecordDeclaration record : unit.findAll(RecordDeclaration.class)) {
            components.addAll(record.getParameters());
        }
        return components;
    }

    private static void longLiteral(Parsed source, LongLiteralExpr literal, List<String> violations) {
        if (literal.getValue().endsWith(LOWERCASE_LONG_SUFFIX)) {
            violations.add(CodingRules.violation(source, CodingRules.line(literal), Rule.LONG_LITERAL_UPPER_CASE,
                    "long 字面量 " + literal.getValue() + " 要用大写 L 结尾"));
        }
    }

    private static void discriminatoryWords(Parsed source, List<String> violations) {
        Matcher words = DISCRIMINATORY_WORD.matcher(source.code());
        while (words.find()) {
            violations.add(CodingRules.violation(source, CodingRules.line(source.code(), words.start()),
                    Rule.NO_DISCRIMINATORY_WORD, "标识符 " + words.group() + " 含歧视性词语"));
        }
        for (Comment comment : source.unit().getAllComments()) {
            Matcher inComment = DISCRIMINATORY_WORD.matcher(comment.getContent());
            if (inComment.find()) {
                violations.add(CodingRules.violation(source, CodingRules.line(comment), Rule.NO_DISCRIMINATORY_WORD,
                        "注释含歧视性词语 " + inComment.group()));
            }
        }
    }

    private static void arrays(Parsed source, List<String> violations) {
        Matcher declarations = C_STYLE_ARRAY.matcher(source.code());
        while (declarations.find()) {
            violations.add(CodingRules.violation(source, CodingRules.line(source.code(), declarations.start()),
                    Rule.ARRAY_AFTER_TYPE, "数组 " + declarations.group(1) + " 的中括号要紧跟类型写"));
        }
    }
}
