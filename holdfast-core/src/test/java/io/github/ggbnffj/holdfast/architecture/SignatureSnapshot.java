package io.github.ggbnffj.holdfast.architecture;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * 公开签名快照：把公开包里的类型反射成稳定的文本，用于冻结二期公开契约。
 *
 * 职责说明：
 * 扫描一个制品的编译产物，过滤内部包，逐个类型记录种类、修饰符、泛型参数、父类、接口、密封许可、
 * 枚举常量、记录组件、公开字段、构造器、方法与嵌套公开类型。成员按签名排序，保证同一份代码在不同机器上文本一致。
 *
 * 约束说明：
 * 只记录公开与受保护的成员；私有与包内成员不是公开契约。只读反射，不执行类型初始化。
 *
 * @author liushuo
 * @date 2026/12/26
 */
public final class SignatureSnapshot {

    /** 内部包片段，完全限定名里含有它的类型不属于公开面。 */
    private static final String INTERNAL_SEGMENT = ".internal.";

    /** 类文件后缀。 */
    private static final String CLASS_SUFFIX = ".class";

    /** 嵌套类型标记。 */
    private static final char NESTED_MARKER = '$';

    /**
     * 工具类，不允许实例化。
     */
    private SignatureSnapshot() {
    }

    /**
     * 采集一个制品编译产物里的公开签名。
     *
     * @param classesDirectory 编译产物目录，例如 target/classes
     * @param rootPackage      制品根包
     * @return 排序后的签名文本行
     */
    public static List<String> capture(Path classesDirectory, String rootPackage) {
        if (!Files.isDirectory(classesDirectory)) {
            throw new IllegalStateException("找不到编译产物目录 " + classesDirectory + "，请先编译，或从 Maven 运行测试。");
        }
        String prefix = rootPackage + ".";
        List<Path> classFiles = new ArrayList<>(128);
        try (Stream<Path> files = Files.walk(classesDirectory)) {
            files.filter(path -> path.toString().endsWith(CLASS_SUFFIX))
                    .filter(SignatureSnapshot::isTopLevelClassFile)
                    .sorted()
                    .forEach(classFiles::add);
        } catch (IOException exception) {
            throw new IllegalStateException("遍历编译产物失败：" + classesDirectory, exception);
        }
        Map<String, List<String>> blocks = new TreeMap<>();
        ClassLoader loader = SignatureSnapshot.class.getClassLoader();
        for (Path classFile : classFiles) {
            String relative = classesDirectory.relativize(classFile).toString().replace('\\', '.');
            String name = relative.substring(0, relative.length() - CLASS_SUFFIX.length());
            if (!name.startsWith(prefix) || name.contains(INTERNAL_SEGMENT)) {
                continue;
            }
            Class<?> type;
            try {
                type = Class.forName(name, false, loader);
            } catch (ClassNotFoundException | LinkageError exception) {
                throw new IllegalStateException("加载公开类型失败：" + name, exception);
            }
            collect(type, blocks);
        }
        List<String> lines = new ArrayList<>();
        for (List<String> block : blocks.values()) {
            lines.addAll(block);
        }
        return List.copyOf(lines);
    }

    /**
     * 递归采集一个类型与它的公开嵌套类型。
     *
     * @param type   类型
     * @param blocks 按类型名归类的签名块
     */
    private static void collect(Class<?> type, Map<String, List<String>> blocks) {
        String name = type.getName();
        if (blocks.containsKey(name)) {
            return;
        }
        List<String> lines = new ArrayList<>();
        lines.add(header(type));
        if (type.isEnum()) {
            for (Object constant : type.getEnumConstants()) {
                lines.add("constant " + name + " " + ((Enum<?>) constant).name());
            }
        }
        if (type.isRecord()) {
            for (RecordComponent component : type.getRecordComponents()) {
                lines.add("component " + name + " " + component.getName() + ":"
                        + component.getGenericType().getTypeName());
            }
        }
        List<String> members = new ArrayList<>();
        for (Field field : type.getDeclaredFields()) {
            if (!visible(field.getModifiers()) || field.isSynthetic() || field.isEnumConstant()) {
                continue;
            }
            members.add(fieldLine(name, field));
        }
        for (Constructor<?> constructor : type.getDeclaredConstructors()) {
            if (!visible(constructor.getModifiers()) || constructor.isSynthetic()) {
                continue;
            }
            members.add(constructorLine(name, constructor));
        }
        for (Method method : type.getDeclaredMethods()) {
            if (!visible(method.getModifiers()) || method.isSynthetic() || method.isBridge()) {
                continue;
            }
            members.add(methodLine(name, method));
        }
        members.sort(Comparator.naturalOrder());
        lines.addAll(members);
        blocks.put(name, lines);
        List<Class<?>> nested = new ArrayList<>();
        for (Class<?> candidate : type.getDeclaredClasses()) {
            if (visible(candidate.getModifiers()) && !candidate.isSynthetic()) {
                nested.add(candidate);
            }
        }
        nested.sort(Comparator.comparing(Class::getName));
        for (Class<?> candidate : nested) {
            collect(candidate, blocks);
        }
    }

    /**
     * 类型头：完全限定名、种类、修饰符、泛型参数、父类、接口与密封许可。
     *
     * @param type 类型
     * @return 类型头文本
     */
    private static String header(Class<?> type) {
        StringBuilder line = new StringBuilder(128);
        line.append("type ").append(type.getName());
        line.append(" kind=").append(kind(type));
        line.append(" modifiers=").append(typeModifiers(type.getModifiers()));
        line.append(" typeparams=").append(typeParameters(type.getTypeParameters()));
        Type superclass = type.getGenericSuperclass();
        line.append(" extends=").append(superclass == null ? "-" : superclass.getTypeName());
        List<String> interfaces = new ArrayList<>();
        for (Type candidate : type.getGenericInterfaces()) {
            interfaces.add(candidate.getTypeName());
        }
        interfaces.sort(Comparator.naturalOrder());
        line.append(" implements=").append(interfaces.isEmpty() ? "-" : String.join("&", interfaces));
        if (type.isSealed()) {
            List<String> permits = new ArrayList<>();
            for (Class<?> permitted : type.getPermittedSubclasses()) {
                permits.add(permitted.getName());
            }
            permits.sort(Comparator.naturalOrder());
            line.append(" permits=").append(String.join("&", permits));
        } else {
            line.append(" permits=-");
        }
        return line.toString();
    }

    /**
     * 一个公开字段的签名。
     *
     * @param owner 所属类型
     * @param field 字段
     * @return 签名文本
     */
    private static String fieldLine(String owner, Field field) {
        StringBuilder line = new StringBuilder(96);
        line.append("field ").append(owner).append(' ').append(field.getName()).append(':')
                .append(field.getGenericType().getTypeName()).append(' ')
                .append(memberModifiers(field.getModifiers(), false));
        int modifiers = field.getModifiers();
        Class<?> fieldType = field.getType();
        if (Modifier.isStatic(modifiers) && Modifier.isFinal(modifiers)
                && (fieldType.isPrimitive() || fieldType == String.class)) {
            try {
                line.append(" = ").append(literal(field.get(null)));
            } catch (IllegalAccessException exception) {
                line.append(" = ?");
            }
        }
        return line.toString();
    }

    /**
     * 一个公开构造器的签名。
     *
     * @param owner       所属类型
     * @param constructor 构造器
     * @return 签名文本
     */
    private static String constructorLine(String owner, Constructor<?> constructor) {
        return "constructor " + owner + "(" + parameters(constructor.getGenericParameterTypes()) + ") "
                + memberModifiers(constructor.getModifiers(), false)
                + throwsClause(constructor.getGenericExceptionTypes());
    }

    /**
     * 一个公开方法的签名。
     *
     * @param owner  所属类型
     * @param method 方法
     * @return 签名文本
     */
    private static String methodLine(String owner, Method method) {
        return "method " + owner + "." + method.getName() + "(" + parameters(method.getGenericParameterTypes())
                + "):" + method.getGenericReturnType().getTypeName() + " "
                + memberModifiers(method.getModifiers(), method.isDefault())
                + throwsClause(method.getGenericExceptionTypes());
    }

    /**
     * 参数类型列表。
     *
     * @param types 参数类型
     * @return 逗号分隔的泛型类型名
     */
    private static String parameters(Type[] types) {
        List<String> names = new ArrayList<>(types.length);
        for (Type type : types) {
            names.add(type.getTypeName());
        }
        return String.join(",", names);
    }

    /**
     * 声明抛出的异常列表，按名称排序。
     *
     * @param types 异常类型
     * @return 排序后的抛出子句；没有异常时为空串
     */
    private static String throwsClause(Type[] types) {
        if (types.length == 0) {
            return "";
        }
        Set<String> names = new TreeSet<>();
        for (Type type : types) {
            names.add(type.getTypeName());
        }
        return " throws " + String.join(",", names);
    }

    /**
     * 泛型参数列表。
     *
     * @param variables 类型参数
     * @return 规范化的类型参数说明
     */
    private static String typeParameters(TypeVariable<?>[] variables) {
        if (variables.length == 0) {
            return "-";
        }
        List<String> parts = new ArrayList<>(variables.length);
        for (TypeVariable<?> variable : variables) {
            StringBuilder part = new StringBuilder(variable.getName());
            Type[] bounds = variable.getBounds();
            List<String> names = new ArrayList<>(bounds.length);
            for (Type bound : bounds) {
                names.add(bound.getTypeName());
            }
            names.sort(Comparator.naturalOrder());
            if (!(names.size() == 1 && "java.lang.Object".equals(names.get(0)))) {
                part.append(" extends ").append(String.join("&", names));
            }
            parts.add(part.toString());
        }
        return String.join(",", parts);
    }

    /**
     * 类型的种类。
     *
     * @param type 类型
     * @return annotation、interface、enum、record 或 class
     */
    private static String kind(Class<?> type) {
        if (type.isAnnotation()) {
            return "annotation";
        }
        if (type.isInterface()) {
            return "interface";
        }
        if (type.isEnum()) {
            return "enum";
        }
        if (type.isRecord()) {
            return "record";
        }
        return "class";
    }

    /**
     * 类型的修饰符，按固定顺序拼接。
     *
     * @param modifiers 修饰符位
     * @return 修饰符文本
     */
    private static String typeModifiers(int modifiers) {
        List<String> parts = new ArrayList<>(4);
        if (Modifier.isPublic(modifiers)) {
            parts.add("public");
        } else if (Modifier.isProtected(modifiers)) {
            parts.add("protected");
        }
        if (Modifier.isAbstract(modifiers)) {
            parts.add("abstract");
        }
        if (Modifier.isFinal(modifiers)) {
            parts.add("final");
        }
        if (Modifier.isStatic(modifiers)) {
            parts.add("static");
        }
        return parts.isEmpty() ? "-" : String.join(" ", parts);
    }

    /**
     * 成员的修饰符，按固定顺序拼接。
     *
     * @param modifiers 修饰符位
     * @param isDefault 是否为接口默认方法
     * @return 修饰符文本
     */
    private static String memberModifiers(int modifiers, boolean isDefault) {
        List<String> parts = new ArrayList<>(5);
        if (Modifier.isPublic(modifiers)) {
            parts.add("public");
        } else if (Modifier.isProtected(modifiers)) {
            parts.add("protected");
        }
        if (Modifier.isStatic(modifiers)) {
            parts.add("static");
        }
        if (Modifier.isFinal(modifiers)) {
            parts.add("final");
        }
        if (Modifier.isAbstract(modifiers)) {
            parts.add("abstract");
        }
        if (isDefault) {
            parts.add("default");
        }
        return parts.isEmpty() ? "-" : String.join(" ", parts);
    }

    /**
     * 公开与受保护成员属于公开面。
     *
     * @param modifiers 修饰符位
     * @return 可见时为 true
     */
    private static boolean visible(int modifiers) {
        return Modifier.isPublic(modifiers) || Modifier.isProtected(modifiers);
    }

    /**
     * 顶层类文件，不是 package-info、module-info 或嵌套类。
     *
     * @param classFile 类文件路径
     * @return 顶层类文件时为 true
     */
    private static boolean isTopLevelClassFile(Path classFile) {
        String fileName = classFile.getFileName().toString();
        return !fileName.equals("package-info" + CLASS_SUFFIX)
                && !fileName.equals("module-info" + CLASS_SUFFIX)
                && fileName.indexOf(NESTED_MARKER) < 0;
    }

    /**
     * 把常量值写成可读文本。
     *
     * @param value 常量值
     * @return 文本形式
     */
    private static String literal(Object value) {
        if (value instanceof String text) {
            return "\"" + text.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
        }
        return String.valueOf(value);
    }

    /**
     * 供诊断输出使用的类型名集合。
     *
     * @param lines 签名文本行
     * @return 行集合
     */
    public static Set<String> asSet(List<String> lines) {
        return new TreeSet<>(Arrays.asList(lines.toArray(String[]::new)));
    }
}
