package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.ToolExecutionMode;
import io.github.ggbnffj.holdfast.ToolOption;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.UnknownOutcome;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.ToolSpec;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 一个注册好的工具：注解元数据、反射方法、参数绑定与模型可见的参数结构。
 *
 * 职责说明：
 * 由工具注解扫描得到。注册时检查名称、说明与参数类型，解析随风险等级取默认值的工具属性，
 * 生成模型可见的参数结构 JSON；调用时把参数 JSON 解出来的键值对按名称绑定到方法参数，
 * 并把标量值转换成声明的类型。
 *
 * 约束说明：
 * 参数只支持字符串、整数、小数与布尔这类标量；其他类型在注册时被拒绝。参数名取注解里的名字，
 * 注解没写时取 Java 参数名（编译时保留参数名）。类型为 ToolContext 的参数由内核注入调用者身份与
 * 幂等键，不进入模型可见的参数结构，一个方法至多一个。属于内核内部，不在公开面上。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class RegisteredTool {

    /** 没有找到注解方法时报告的原因。 */
    private static final String NO_TOOLS = "这个对象上没有任何 @AgentTool 方法：";

    /** 工具名或说明为空白时报告的原因。 */
    private static final String NAME_AND_DESCRIPTION = "工具名与说明不能为空白：";

    /** 工具方法不可访问时报告的原因。 */
    private static final String INACCESSIBLE = "工具方法不可访问：";

    /** 工具返回空值时报告的原因。 */
    private static final String RETURN_VOID = "工具方法必须有返回值：";

    /** 参数类型不支持时报告的原因。 */
    private static final String UNSUPPORTED_PARAMETER = "工具参数只支持字符串、整数、小数与布尔，不支持：";

    /** 参数名为空白时报告的原因。 */
    private static final String PARAMETER_NAME = "工具参数名不能为空白：";

    /** 参数名重复时报告的原因。 */
    private static final String PARAMETER_DUPLICATED = "工具参数名重复：";

    /** 工具上下文参数不能同时当作模型参数。 */
    private static final String CONTEXT_ANNOTATED = "工具上下文参数不能加 @ToolParam：";

    /** 工具方法声明了多个上下文参数。 */
    private static final String CONTEXT_DUPLICATED = "工具方法至多声明一个上下文参数：";

    /** 未知参数时报告的原因。 */
    private static final String UNKNOWN_PARAMETER = "未知参数：";

    /** 缺少必填参数时报告的原因。 */
    private static final String MISSING_PARAMETER = "缺少必填参数：";

    /** 参数类型不匹配时报告的原因。 */
    private static final String PARAMETER_TYPE = "参数类型不匹配：";

    /** 工具方法运行时报告异常的前缀。 */
    private static final String TOOL_THREW = "工具抛出异常：";

    /** 工具方法所属的对象，静态方法时为空。 */
    private final Object target;

    /** 工具方法。 */
    private final Method method;

    /** 工具名。 */
    private final String name;

    /** 工具说明。 */
    private final String description;

    /** 风险等级。 */
    private final RiskLevel riskLevel;

    /** 相同幂等键重复调用是否安全，已按风险等级解析默认值。 */
    private final boolean idempotent;

    /** 结果未知时能否重放，已按风险等级解析默认值。 */
    private final boolean replaySafe;

    /** 是否需要人工确认，已按风险等级解析默认值。 */
    private final boolean requiresApproval;

    /** 是否显式声明免确认，显式免确认的工具跳过审批策略。 */
    private final boolean approvalExempt;

    /** 不可重放的写调用结果未知时的处理方式。 */
    private final UnknownOutcome onUnknownOutcome;

    /** 单次调用超时，毫秒；不大于零表示取全局配置。 */
    private final long timeoutMs;

    /** 执行方式：自动或显式顺序。 */
    private final ToolExecutionMode executionMode;

    /** 参数绑定，按方法参数顺序；不含内核注入的上下文参数。 */
    private final List<ParameterBinding> parameters;

    /** 上下文参数在方法参数里的位置，没有时是 -1。 */
    private final int contextIndex;

    /** 参数名集合，用来拒绝未知参数。 */
    private final Set<String> parameterNames;

    /** 模型可见的参数结构 JSON。 */
    private final String parametersJson;

    /**
     * 用目标对象、方法与注解构造，并校验与生成参数结构。
     *
     * @param bean       注解方法所属的对象
     * @param method     工具方法
     * @param annotation 工具注解
     * @throws IllegalArgumentException 名称、说明、返回类型或参数类型不合法
     */
    private RegisteredTool(Object bean, Method method, AgentTool annotation) {
        this.target = bean;
        this.method = method;
        this.name = annotation.name();
        this.description = annotation.description();
        this.riskLevel = annotation.riskLevel();
        boolean readOnly = riskLevel == RiskLevel.READ_ONLY;
        this.idempotent = effective(annotation.idempotent(), readOnly);
        this.replaySafe = effective(annotation.replaySafe(), readOnly);
        this.requiresApproval = effective(annotation.requiresApproval(), !readOnly);
        this.approvalExempt = annotation.requiresApproval() == ToolOption.DISABLED;
        this.onUnknownOutcome = annotation.onUnknownOutcome();
        this.timeoutMs = annotation.timeoutMs();
        this.executionMode = annotation.executionMode();
        if (name.isBlank() || description.isBlank()) {
            throw new IllegalArgumentException(NAME_AND_DESCRIPTION + method);
        }
        if (!method.trySetAccessible()) {
            throw new IllegalArgumentException(INACCESSIBLE + method);
        }
        if (method.getReturnType() == void.class) {
            throw new IllegalArgumentException(RETURN_VOID + method);
        }
        Bindings bindings = bindings(method);
        this.parameters = bindings.parameters();
        this.contextIndex = bindings.contextIndex();
        this.parameterNames = names(parameters);
        this.parametersJson = schema(parameters);
    }

    /**
     * 扫描一个对象上的全部工具注解方法。
     *
     * @param bean 注解方法所属的对象
     * @return 注册好的工具
     * @throws IllegalArgumentException 对象上没有注解方法，或某个方法不合法
     */
    static List<RegisteredTool> scan(Object bean) {
        Objects.requireNonNull(bean, "工具对象不能为空");
        List<RegisteredTool> tools = new ArrayList<>(4);
        for (Method method : bean.getClass().getMethods()) {
            if (method.isBridge() || method.isSynthetic()) {
                continue;
            }
            AgentTool annotation = method.getAnnotation(AgentTool.class);
            if (annotation != null) {
                tools.add(new RegisteredTool(bean, method, annotation));
            }
        }
        if (tools.isEmpty()) {
            throw new IllegalArgumentException(NO_TOOLS + bean.getClass().getName());
        }
        return tools;
    }

    /**
     * 工具名。
     *
     * @return 工具名
     */
    String name() {
        return name;
    }

    /**
     * 风险等级。
     *
     * @return 风险等级
     */
    RiskLevel riskLevel() {
        return riskLevel;
    }

    /**
     * 相同幂等键重复调用是否安全。
     *
     * @return 可幂等时为 true
     */
    boolean idempotent() {
        return idempotent;
    }

    /**
     * 结果未知时能否重放。
     *
     * @return 可重放时为 true
     */
    boolean replaySafe() {
        return replaySafe;
    }

    /**
     * 是否需要人工确认。
     *
     * @return 需要确认时为 true
     */
    boolean requiresApproval() {
        return requiresApproval;
    }

    /**
     * 是否显式声明免确认。显式免确认的工具跳过审批策略，只走一期的放行路径。
     *
     * @return 显式免确认时为 true
     */
    boolean approvalExempt() {
        return approvalExempt;
    }

    /**
     * 不可重放的写调用结果未知时的处理方式。
     *
     * @return 结果未知处理方式
     */
    UnknownOutcome onUnknownOutcome() {
        return onUnknownOutcome;
    }

    /**
     * 单次调用超时，毫秒；不大于零表示取全局配置。
     *
     * @return 超时毫秒数
     */
    long timeoutMs() {
        return timeoutMs;
    }

    /**
     * 执行方式。
     *
     * @return 自动或显式顺序
     */
    ToolExecutionMode executionMode() {
        return executionMode;
    }

    /**
     * 解析三态开关：没有声明时取按风险等级算出的默认值。
     *
     * @param option   注解里的三态开关
     * @param fallback 风险等级对应的默认值
     * @return 解析后的布尔值
     */
    private static boolean effective(ToolOption option, boolean fallback) {
        return switch (option) {
            case DEFAULT -> fallback;
            case ENABLED -> true;
            case DISABLED -> false;
            default -> throw new IllegalArgumentException("未知的三态开关：" + option);
        };
    }

    /**
     * 模型可见的工具描述。
     *
     * @return 工具描述
     */
    ToolSpec spec() {
        return new ToolSpec(name, description, parametersJson);
    }

    /**
     * 把参数 JSON 解出来的键值对绑定成方法实参，并在上下文参数的位置注入内核给的上下文。
     *
     * @param arguments 参数键值对
     * @param context   内核给的调用上下文
     * @return 方法实参，按方法参数的顺序
     * @throws ToolArgumentException 有未知参数、缺少必填参数或类型不匹配
     */
    Object[] bind(Map<String, Object> arguments, ToolContext context) {
        for (String key : arguments.keySet()) {
            if (!parameterNames.contains(key)) {
                throw new ToolArgumentException(UNKNOWN_PARAMETER + key);
            }
        }
        Object[] values = new Object[method.getParameterCount()];
        for (ParameterBinding parameter : parameters) {
            Object value = arguments.get(parameter.name());
            if (value == null) {
                if (parameter.required()) {
                    throw new ToolArgumentException(MISSING_PARAMETER + parameter.name());
                }
                values[parameter.index()] = defaultValue(parameter.type());
            } else {
                values[parameter.index()] = convert(parameter, value);
            }
        }
        if (contextIndex >= 0) {
            values[contextIndex] = Objects.requireNonNull(context, "工具上下文不能为空");
        }
        return values;
    }

    /**
     * 调用工具方法。
     *
     * @param arguments 方法实参
     * @return 工具返回值
     * @throws InvocationTargetException 工具方法本身抛出异常
     * @throws IllegalAccessException    方法不可访问
     */
    Object invoke(Object[] arguments) throws InvocationTargetException, IllegalAccessException {
        return method.invoke(target, arguments);
    }

    /**
     * 读出参数绑定与上下文参数的位置。
     *
     * @param method 工具方法
     * @return 模型参数绑定与上下文参数位置
     * @throws IllegalArgumentException 参数类型不支持、参数名重复或上下文参数声明不合法
     */
    private static Bindings bindings(Method method) {
        Parameter[] reflected = method.getParameters();
        List<ParameterBinding> bindings = new ArrayList<>(reflected.length);
        Set<String> names = new HashSet<>(reflected.length);
        int contextIndex = -1;
        for (int index = 0; index < reflected.length; index++) {
            Parameter parameter = reflected[index];
            ToolParam annotation = parameter.getAnnotation(ToolParam.class);
            if (parameter.getType() == ToolContext.class) {
                if (annotation != null) {
                    throw new IllegalArgumentException(CONTEXT_ANNOTATED + method);
                }
                if (contextIndex >= 0) {
                    throw new IllegalArgumentException(CONTEXT_DUPLICATED + method);
                }
                contextIndex = index;
                continue;
            }
            String parameterName = annotation != null && !annotation.name().isBlank()
                    ? annotation.name() : parameter.getName();
            String parameterDescription = annotation == null ? "" : annotation.value();
            boolean required = annotation == null || annotation.required();
            if (parameterName.isBlank()) {
                throw new IllegalArgumentException(PARAMETER_NAME + method);
            }
            if (!names.add(parameterName)) {
                throw new IllegalArgumentException(PARAMETER_DUPLICATED + parameterName);
            }
            jsonType(parameter.getType());
            bindings.add(new ParameterBinding(parameterName, parameterDescription, required,
                    parameter.getType(), index));
        }
        return new Bindings(bindings, contextIndex);
    }

    /**
     * 收集参数名。
     *
     * @param parameters 参数绑定
     * @return 参数名集合
     */
    private static Set<String> names(List<ParameterBinding> parameters) {
        Set<String> names = new HashSet<>(parameters.size());
        for (ParameterBinding parameter : parameters) {
            names.add(parameter.name());
        }
        return names;
    }

    /**
     * 生成模型可见的参数结构 JSON。
     *
     * @param parameters 参数绑定
     * @return JSON Schema 文本
     */
    private static String schema(List<ParameterBinding> parameters) {
        StringBuilder schema = new StringBuilder(128);
        schema.append("{\"type\":\"object\",\"properties\":{");
        boolean first = true;
        for (ParameterBinding parameter : parameters) {
            if (!first) {
                schema.append(',');
            }
            first = false;
            schema.append(quote(parameter.name())).append(":{\"type\":\"")
                    .append(jsonType(parameter.type())).append('"');
            if (!parameter.description().isBlank()) {
                schema.append(",\"description\":").append(quote(parameter.description()));
            }
            schema.append('}');
        }
        schema.append("},\"required\":[");
        first = true;
        for (ParameterBinding parameter : parameters) {
            if (!parameter.required()) {
                continue;
            }
            if (!first) {
                schema.append(',');
            }
            first = false;
            schema.append(quote(parameter.name()));
        }
        schema.append("]}");
        return schema.toString();
    }

    /**
     * 参数类型对应的 JSON Schema 类型名。
     *
     * @param type 参数类型
     * @return 类型名
     * @throws IllegalArgumentException 不支持这个类型
     */
    private static String jsonType(Class<?> type) {
        if (type == String.class) {
            return "string";
        }
        if (type == int.class || type == Integer.class || type == long.class || type == Long.class
                || type == short.class || type == Short.class || type == byte.class || type == Byte.class) {
            return "integer";
        }
        if (type == double.class || type == Double.class || type == float.class || type == Float.class) {
            return "number";
        }
        if (type == boolean.class || type == Boolean.class) {
            return "boolean";
        }
        throw new IllegalArgumentException(UNSUPPORTED_PARAMETER + type.getName());
    }

    /**
     * 把 JSON 解出来的值转换成声明的参数类型。
     *
     * @param parameter 参数绑定
     * @param value     原始值
     * @return 转换后的值
     * @throws ToolArgumentException 类型不匹配
     */
    private static Object convert(ParameterBinding parameter, Object value) {
        Class<?> type = parameter.type();
        if (type == String.class) {
            return require(parameter, value, String.class);
        }
        if (type == int.class || type == Integer.class) {
            return ((Number) require(parameter, value, Number.class)).intValue();
        }
        if (type == long.class || type == Long.class) {
            return ((Number) require(parameter, value, Number.class)).longValue();
        }
        if (type == short.class || type == Short.class) {
            return ((Number) require(parameter, value, Number.class)).shortValue();
        }
        if (type == byte.class || type == Byte.class) {
            return ((Number) require(parameter, value, Number.class)).byteValue();
        }
        if (type == double.class || type == Double.class) {
            return ((Number) require(parameter, value, Number.class)).doubleValue();
        }
        if (type == float.class || type == Float.class) {
            return ((Number) require(parameter, value, Number.class)).floatValue();
        }
        return require(parameter, value, Boolean.class);
    }

    /**
     * 要求值是指定类型的实例。
     *
     * @param parameter 参数绑定
     * @param value     原始值
     * @param expected  期望类型
     * @return 原始值
     * @throws ToolArgumentException 类型不匹配
     */
    private static Object require(ParameterBinding parameter, Object value, Class<?> expected) {
        if (!expected.isInstance(value)) {
            throw new ToolArgumentException(PARAMETER_TYPE + parameter.name() + "，期望 " + expected.getSimpleName());
        }
        return value;
    }

    /**
     * 可选参数缺失时的默认值：基本类型取零值，对象类型取空。
     *
     * @param type 参数类型
     * @return 默认值
     */
    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return Boolean.FALSE;
        }
        if (type == double.class) {
            return 0.0D;
        }
        if (type == float.class) {
            return 0.0F;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == short.class) {
            return (short) 0;
        }
        return (byte) 0;
    }

    /**
     * 把文本写成带引号的 JSON 字符串。
     *
     * @param value 原文本
     * @return JSON 字符串
     */
    private static String quote(String value) {
        StringBuilder escaped = new StringBuilder(value.length() + 2);
        escaped.append('"');
        for (int index = 0; index < value.length(); index++) {
            char character = value.charAt(index);
            switch (character) {
                case '"' -> escaped.append("\\\"");
                case '\\' -> escaped.append("\\\\");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                default -> appendCharacter(escaped, character);
            }
        }
        escaped.append('"');
        return escaped.toString();
    }

    /**
     * 追加一个普通字符，控制字符写成四位的 Unicode 转义。
     *
     * @param escaped   正在构造的文本
     * @param character 字符
     */
    private static void appendCharacter(StringBuilder escaped, char character) {
        if (character < ' ') {
            escaped.append(String.format("\\u%04x", (int) character));
        } else {
            escaped.append(character);
        }
    }

    /**
     * 工具方法执行失败时带出的说明。
     *
     * @param cause 工具方法抛出的异常
     * @return 说明
     */
    static String failureDescription(Throwable cause) {
        Throwable actual = cause instanceof InvocationTargetException invocation
                ? invocation.getTargetException() : cause;
        String message = actual.getMessage();
        return TOOL_THREW + actual.getClass().getName() + (message == null ? "" : "：" + message);
    }

    /**
     * 一个方法参数在模型可见结构里的描述与绑定方式。
     *
     * @param name        参数名
     * @param description 参数说明
     * @param required    是否必填
     * @param type        Java 类型
     * @param index       在方法参数里的位置
     */
    private record ParameterBinding(String name, String description, boolean required, Class<?> type, int index) {
    }

    /**
     * 一个工具方法的参数绑定结果：进入模型参数结构的参数，以及内核注入的上下文参数位置。
     *
     * @param parameters   模型参数绑定
     * @param contextIndex 上下文参数位置，没有时是 -1
     */
    private record Bindings(List<ParameterBinding> parameters, int contextIndex) {
    }

    /**
     * 参数校验失败：值不合法或结构不匹配。
     *
     * @author liushuo
     * @date 2026/12/06
     */
    static final class ToolArgumentException extends IllegalArgumentException {

        /**
         * 用说明构造。
         *
         * @param message 说明
         */
        ToolArgumentException(String message) {
            super(message);
        }
    }
}
