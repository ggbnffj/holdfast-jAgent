package io.github.ggbnffj.holdfast.architecture;

import com.github.javaparser.ast.expr.BinaryExpr;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.FieldAccessExpr;
import com.github.javaparser.ast.expr.IntegerLiteralExpr;
import com.github.javaparser.ast.expr.MethodCallExpr;
import com.github.javaparser.ast.expr.ObjectCreationExpr;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * 接口用法规则，对应手册里关于标准输出、集合判空与线程创建的强制条款。
 *
 * 职责说明：
 * 看语法树里的字段访问、方法调用、对象创建与二元表达式：不直接写标准输出，不用 printStackTrace 打印堆栈，
 * 集合判空不用 size() 与 0 比较，线程与线程池不从 Executors 的工厂或 new Thread 里来。
 *
 * 约束说明：
 * 生产代码与测试代码各有对应的条款，命中同一种写法时报不同的出处。
 * JDK 21 起的虚拟线程工厂与每任务一线程工厂由 JDK 自己管理线程生命周期，不在禁止之列。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class ApiUsageRules {

    private static final String PRINT_STACK_TRACE = "printStackTrace";
    private static final String SIZE = "size";
    private static final String ZERO = "0";
    private static final Set<String> SYSTEM_OWNERS = Set.of("System", "java.lang.System");
    private static final Set<String> STANDARD_STREAMS = Set.of("out", "err");
    private static final Set<String> EXECUTOR_OWNERS = Set.of("Executors", "java.util.concurrent.Executors");
    private static final Set<String> BANNED_EXECUTOR_FACTORIES = Set.of("newFixedThreadPool", "newCachedThreadPool",
            "newSingleThreadExecutor", "newScheduledThreadPool", "newSingleThreadScheduledExecutor",
            "newWorkStealingPool");
    private static final Set<String> THREAD_TYPES = Set.of("Thread", "java.lang.Thread");

    private ApiUsageRules() {
    }

    /**
     * 检查一批源文件的接口用法。
     *
     * @param sources 已解析的源文件
     * @return 违规信息
     */
    static List<String> check(List<Parsed> sources) {
        List<String> violations = new ArrayList<>();
        for (Parsed source : sources) {
            Rule output = source.main() ? Rule.NO_STANDARD_OUTPUT : Rule.NO_MANUAL_VERIFICATION_OUTPUT;
            for (FieldAccessExpr access : source.unit().findAll(FieldAccessExpr.class)) {
                boolean stream = STANDARD_STREAMS.contains(access.getNameAsString())
                        && SYSTEM_OWNERS.contains(access.getScope().toString());
                if (stream) {
                    violations.add(CodingRules.violation(source, CodingRules.line(access), output, "不要直接写标准输出"));
                }
            }
            for (MethodCallExpr call : source.unit().findAll(MethodCallExpr.class)) {
                String owner = call.getScope().map(Expression::toString).orElse("");
                String name = call.getNameAsString();
                if (PRINT_STACK_TRACE.equals(name)) {
                    violations.add(CodingRules.violation(source, CodingRules.line(call), output,
                            "不要用 printStackTrace 打印异常堆栈，交给日志或断言"));
                }
                boolean pool = BANNED_EXECUTOR_FACTORIES.contains(name) && EXECUTOR_OWNERS.contains(owner);
                if (pool) {
                    violations.add(CodingRules.violation(source, CodingRules.line(call), Rule.NO_EXECUTORS_POOL,
                            "线程池用 ThreadPoolExecutor 创建，不用 Executors 的工厂"));
                }
            }
            for (BinaryExpr expression : source.unit().findAll(BinaryExpr.class)) {
                if (isEmptyCheck(expression)) {
                    violations.add(CodingRules.violation(source, CodingRules.line(expression), Rule.IS_EMPTY,
                            "判断集合是否为空用 isEmpty()，不用 size() 与 0 比较"));
                }
            }
            threads(source, violations);
        }
        return violations;
    }

    private static void threads(Parsed source, List<String> violations) {
        if (!source.main()) {
            return;
        }
        for (ObjectCreationExpr creation : source.unit().findAll(ObjectCreationExpr.class)) {
            if (THREAD_TYPES.contains(creation.getTypeAsString())) {
                violations.add(CodingRules.violation(source, CodingRules.line(creation), Rule.NO_EXPLICIT_THREAD,
                        "线程资源必须通过线程池提供，不自行创建线程"));
            }
        }
    }

    private static boolean isEmptyCheck(BinaryExpr expression) {
        boolean compares = expression.getOperator() == BinaryExpr.Operator.EQUALS
                || expression.getOperator() == BinaryExpr.Operator.NOT_EQUALS;
        return compares && (isSizeCall(expression.getLeft()) && isZero(expression.getRight())
                || isZero(expression.getLeft()) && isSizeCall(expression.getRight()));
    }

    private static boolean isSizeCall(Expression expression) {
        return expression instanceof MethodCallExpr call && SIZE.equals(call.getNameAsString())
                && call.getArguments().isEmpty();
    }

    private static boolean isZero(Expression expression) {
        return expression instanceof IntegerLiteralExpr literal && ZERO.equals(literal.getValue());
    }
}
