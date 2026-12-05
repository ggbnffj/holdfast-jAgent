package io.github.ggbnffj.holdfast.architecture;

/**
 * 编码规则目录：一条规则对应阿里巴巴 Java 开发手册（嵩山版）的一条强制条款，或者 README 架构规范的一条约定。
 *
 * 职责说明：
 * 违规信息用条款出处定位规则，形如：命名风格 1。规则的实现在各个规则类里，这里只登记出处与一句话内容，
 * 让检查、自检样例与输出对同一条款使用同一个名字。出处文字互不相同，样例靠它找到自己的规则。
 *
 * 约束说明：
 * 只收录能从拼写、语法树或源码文本上机械判定的条款。需要语义判断的条款，例如缩写是否达意，不在这里。
 *
 * @author liushuo
 * @date 2026/12/05
 */
enum Rule {

    /** 代码中的命名均不能以下划线或美元符号开始，也不能以下划线或美元符号结束。 */
    NAME_EDGE_SYMBOL("命名风格 1"),

    /** 所有编程相关的命名严禁使用拼音与英文混合的方式，更不允许直接使用中文的方式。检查只认全 ASCII 的标识符。 */
    NAME_IN_ENGLISH("命名风格 2"),

    /** 代码和注释中都要避免使用任何语言的种族歧视性词语，例如黑白名单与主从的旧称。 */
    NO_DISCRIMINATORY_WORD("命名风格 3"),

    /** 类名使用 UpperCamelCase 风格。 */
    TYPE_UPPER_CAMEL_CASE("命名风格 4"),

    /** 方法名、参数名、成员变量、局部变量都统一使用 lowerCamelCase 风格。 */
    MEMBER_LOWER_CAMEL_CASE("命名风格 5"),

    /** 常量命名全部大写，单词间用下划线隔开。 */
    CONSTANT_UPPER_CASE("命名风格 6"),

    /** 抽象类命名使用 Abstract 或 Base 开头，异常类命名使用 Exception 结尾，测试类以 Test 结尾。 */
    SPECIAL_TYPE_NAMES("命名风格 7"),

    /** 类型与中括号紧挨相连来表示数组，中括号不跟在变量名后面。 */
    ARRAY_AFTER_TYPE("命名风格 8"),

    /** POJO 类中任何布尔类型的变量，都不要加 is 前缀，否则部分框架解析会引起序列化错误。 */
    BOOLEAN_WITHOUT_IS_PREFIX("命名风格 9"),

    /** 包名统一使用小写，点分隔符之间有且仅有一个自然语义的英语单词。 */
    PACKAGE_NAME("命名风格 10"),

    /** 在 long 或者 Long 赋值时，数值后使用大写的 L，不能是小写的 l。 */
    LONG_LITERAL_UPPER_CASE("常量定义 2"),

    /** 非空代码块的左大括号前需要加空格，右大括号后还有 else 等代码则不换行。 */
    BRACE_PLACEMENT("代码格式 1"),

    /** 左小括号和右边相邻字符之间不出现空格，右小括号和左边相邻字符之间也不需要空格。 */
    BRACKET_SPACING("代码格式 2"),

    /** if、for、while、switch 等保留字与括号之间都必须加空格。 */
    KEYWORD_SPACING("代码格式 3"),

    /** 任何二目、三目运算符的左右两边都需要有一个空格。 */
    OPERATOR_SPACING("代码格式 4"),

    /** 采用 4 个空格缩进，源文件里不出现 tab 字符。 */
    TAB_CHARACTER("代码格式 5"),

    /** 采用 4 个空格缩进，每行行首的空格数是 4 的整数倍。 */
    INDENTATION("代码格式 5 缩进"),

    /** 注释的双斜线与注释内容之间有且仅有一个空格。 */
    LINE_COMMENT_SPACING("代码格式 6"),

    /** 单行字符数限制不超过 120 个，超出需要换行。 */
    LINE_LENGTH("代码格式 8"),

    /** 方法参数在定义和传入时，多个参数逗号后面必须加空格。 */
    COMMA_SPACING("代码格式 9"),

    /** 类、类属性、类方法的注释必须使用 Javadoc 规范，不得使用双斜线方式。 */
    JAVADOC_REQUIRED("注释规约 1"),

    /** 所有的抽象方法（包括接口中的方法）必须要用 Javadoc 注释，还必须指出该方法做什么事情。 */
    ABSTRACT_METHOD_DOCUMENTED("注释规约 2"),

    /** 所有的类都必须添加创建者和创建日期，日期格式统一为 yyyy/MM/dd。 */
    AUTHOR_AND_DATE("注释规约 3"),

    /** 方法内部单行注释，在被注释语句上方另起一行，使用双斜线注释，不写在语句后面。 */
    COMMENT_ON_OWN_LINE("注释规约 4"),

    /** 所有的枚举类型字段必须要有注释，说明每个数据项的用途。 */
    ENUM_CONSTANT_DOCUMENTED("注释规约 5"),

    /** 在一个 switch 块内，都必须包含一个 default 语句并且放在最后。 */
    SWITCH_DEFAULT("控制语句 1"),

    /** 在 if、else、for、while、do 语句中必须使用大括号，即使只有一行代码。 */
    BRACES_REQUIRED("控制语句 3"),

    /** 在使用正则表达式时，利用好其预编译功能，不要在方法体内定义 Pattern 对象。 */
    PATTERN_PRECOMPILED("其他 1"),

    /** 不要在 finally 块中使用 return。 */
    NO_RETURN_IN_FINALLY("异常处理 7"),

    /** 生产环境禁止直接使用 System.out 或 System.err 输出日志，或者用 printStackTrace 打印异常堆栈。 */
    NO_STANDARD_OUTPUT("日志规约 8"),

    /** 单元测试应该是全自动执行的，不准使用 System.out 来进行人肉验证，必须使用 assert 来验证。 */
    NO_MANUAL_VERIFICATION_OUTPUT("单元测试 2"),

    /** 日期格式化时，传入 pattern 中表示年份统一使用小写的 y。 */
    YEAR_PATTERN_LOWER_CASE("日期时间 1"),

    /** 不允许在程序任何地方中使用 java.sql.Date、java.sql.Time、java.sql.Timestamp。 */
    NO_SQL_DATE_TYPES("日期时间 4"),

    /** 判断所有集合内部的元素是否为空，使用 isEmpty() 方法，而不是 size() 等于 0 的方式。 */
    IS_EMPTY("集合处理 2"),

    /** 线程资源必须通过线程池提供，不允许在应用中自行显式创建线程。 */
    NO_EXPLICIT_THREAD("并发处理 3"),

    /**
     * 线程池不允许使用 Executors 去创建，而是通过 ThreadPoolExecutor 的方式。
     * JDK 21 起每任务一线程与虚拟线程的工厂不在此列。
     */
    NO_EXECUTORS_POOL("并发处理 4"),

    /** README 注释规约：注释一律使用纯文本，禁止 Markdown 标记（星号加粗、反引号、井号标题）与 HTML 标签。 */
    PLAIN_TEXT_COMMENTS("README 注释规约 纯文本"),

    /** README 注释规约：注释必须充分，每个类、接口都要有说明其职责与约束的注释，测试代码同样适用。 */
    TYPE_DOCUMENTED("README 注释规约 类型注释"),

    /** README 注释规约：每个公开方法都要有说明其职责与约束的注释，测试工具类同样适用。 */
    PUBLIC_METHOD_DOCUMENTED("README 注释规约 公开方法"),

    /** 源文件能按仓库的编译目标（Java 17）解析成语法树，解析失败时其余语法树规则无从谈起。 */
    PARSABLE("代码基线");

    private final String reference;

    Rule(String reference) {
        this.reference = reference;
    }

    /**
     * 条款出处，形如：章节名加条目序号。
     *
     * @return 条款出处
     */
    String reference() {
        return reference;
    }
}
