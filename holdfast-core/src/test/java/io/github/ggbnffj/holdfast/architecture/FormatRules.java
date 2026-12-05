package io.github.ggbnffj.holdfast.architecture;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 代码格式规则，对应手册的代码格式一节里能从源码文本上判定的强制条款。
 *
 * 职责说明：
 * 在源码掩码上做文本匹配。掩码把字面量与注释换成占位符，所以字符串里的冒号、注释里的星号不会被当成代码。
 * 运算符两侧的空格逐字符扫描，靠运算符前面的记号区分一元与二目，并跟踪三目运算符的嵌套。
 *
 * 约束说明：
 * 小于号、大于号与右移运算符在泛型里与比较时写法相同，不检查空格。强转与值之间的空格也不检查。
 * 行注释写在语句后面属于注释规约第 4 条，但它同样是文本匹配，所以放在这里一起查。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class FormatRules {

    private static final int INDENT_WIDTH = 4;
    private static final int MAX_LINE_LENGTH = 120;
    private static final int FIRST_LINE = 1;
    private static final char LINE_BREAK = '\n';
    private static final char TAB = '\t';
    private static final String LINE_COMMENT = "//";
    private static final String COMMENT_INDENT = " ";
    private static final String QUESTION = "?";
    private static final String COLON = ":";
    private static final char OPEN_PAREN = '(';
    private static final char CLOSE_PAREN = ')';
    private static final char CLOSE_BRACKET = ']';
    private static final char GENERIC_OPEN = '<';
    private static final char LIST_SEPARATOR = ',';

    private static final Pattern OPEN_BRACKET_SPACE = Pattern.compile("\\([ \\t]+(?=\\S)");
    private static final Pattern CLOSE_BRACKET_SPACE = Pattern.compile("(?<=\\S)[ \\t]+\\)");
    private static final Pattern KEYWORD_WITHOUT_SPACE = Pattern
            .compile("\\b(?:if|for|while|switch|catch|synchronized)\\(");
    private static final Pattern OPEN_BRACE_WITHOUT_SPACE = Pattern.compile("(?<=[^\\s({])\\{");
    private static final Pattern KEYWORD_AFTER_BRACE = Pattern
            .compile("\\}(?:[ \\t]*\\r?\\n[ \\t]*|)(?:else|catch|finally)\\b");
    private static final Pattern COMMA_WITHOUT_SPACE = Pattern.compile(",(?=\\S)");
    private static final Pattern SIMPLE_TYPE = Pattern.compile(
            "[A-Za-z_$][A-Za-z0-9_$]*(?:\\.[A-Za-z_$][A-Za-z0-9_$]*)*(?:<[^()]*>)?(?:\\[\\s*])*");

    private static final List<String> OPERATOR_SYMBOLS = List.of(">>>=", "<<=", ">>=", ">>>", "==", "!=", "<=",
            ">=", "&&", "||", "+=", "-=", "*=", "/=", "%=", "&=", "|=", "^=", "<<", ">>", "->", "::", "++", "--", "=",
            "?", ":", "+", "-", "*", "/", "%", "&", "|", "^");
    private static final Set<String> SKIPPED_SYMBOLS = Set.of("->", "::", "++", "--");
    private static final Set<String> GENERIC_AMBIGUOUS_SYMBOLS = Set.of("<", ">", ">>", ">>>");
    private static final Set<String> ARITHMETIC_SYMBOLS = Set.of("+", "-", "*", "/", "%");
    private static final Set<String> EXPRESSION_KEYWORDS = Set.of("assert", "break", "case", "continue", "default",
            "do", "else", "instanceof", "new", "return", "throw");
    private static final String NOT_AFTER_CAST = "+-*/%<>=&|^?:;,.)";

    private FormatRules() {
    }

    /**
     * 检查一批源文件的代码格式。
     *
     * @param sources 已解析的源文件
     * @return 违规信息
     */
    static List<String> check(List<Parsed> sources) {
        List<String> violations = new ArrayList<>();
        for (Parsed source : sources) {
            tabs(source, violations);
            lineLength(source, violations);
            indentation(source, violations);
            find(source, OPEN_BRACKET_SPACE, Rule.BRACKET_SPACING, "左小括号后面不要空格", violations);
            find(source, CLOSE_BRACKET_SPACE, Rule.BRACKET_SPACING, "右小括号前面不要空格", violations);
            find(source, KEYWORD_WITHOUT_SPACE, Rule.KEYWORD_SPACING, "保留字与括号之间要有一个空格", violations);
            find(source, OPEN_BRACE_WITHOUT_SPACE, Rule.BRACE_PLACEMENT, "左大括号前要有一个空格", violations);
            find(source, KEYWORD_AFTER_BRACE, Rule.BRACE_PLACEMENT, "右大括号后接 else 等代码时不换行", violations);
            find(source, COMMA_WITHOUT_SPACE, Rule.COMMA_SPACING, "逗号后面要有一个空格", violations);
            operators(source, violations);
            lineComments(source, violations);
        }
        return violations;
    }

    private static void find(Parsed source, Pattern pattern, Rule rule, String detail, List<String> violations) {
        String code = source.code();
        Matcher matcher = pattern.matcher(code);
        while (matcher.find()) {
            String found = matcher.group().strip();
            String text = found.isEmpty() ? detail : detail + "，实际是 " + found;
            violations.add(CodingRules.violation(source, CodingRules.line(code, matcher.start()), rule, text));
        }
    }

    private static void tabs(Parsed source, List<String> violations) {
        String[] lines = source.text().split(String.valueOf(LINE_BREAK), -1);
        for (int index = 0; index < lines.length; index++) {
            if (lines[index].indexOf(TAB) >= 0) {
                violations.add(CodingRules.violation(source, index + FIRST_LINE, Rule.TAB_CHARACTER,
                        "不要用 tab 字符，统一用空格缩进"));
            }
        }
    }

    private static void lineLength(Parsed source, List<String> violations) {
        String[] lines = source.text().split(String.valueOf(LINE_BREAK), -1);
        for (int index = 0; index < lines.length; index++) {
            String line = lines[index].stripTrailing();
            int length = line.codePointCount(0, line.length());
            if (length > MAX_LINE_LENGTH) {
                violations.add(CodingRules.violation(source, index + FIRST_LINE, Rule.LINE_LENGTH,
                        "单行 " + length + " 个字符，超过 " + MAX_LINE_LENGTH + " 个"));
            }
        }
    }

    private static void indentation(Parsed source, List<String> violations) {
        String[] lines = source.code().split(String.valueOf(LINE_BREAK), -1);
        for (int index = 0; index < lines.length; index++) {
            int indent = leadingSpaces(lines[index]);
            String rest = lines[index].substring(indent);
            boolean skip = rest.isBlank() || rest.charAt(0) == SourceMask.FILLER || rest.charAt(0) == TAB;
            if (!skip && indent % INDENT_WIDTH != 0) {
                violations.add(CodingRules.violation(source, index + FIRST_LINE, Rule.INDENTATION,
                        "行首有 " + indent + " 个空格，缩进要是 " + INDENT_WIDTH + " 的整数倍"));
            }
        }
    }

    private static int leadingSpaces(String line) {
        int index = 0;
        while (index < line.length() && line.charAt(index) == ' ') {
            index++;
        }
        return index;
    }

    private static void operators(Parsed source, List<String> violations) {
        String code = source.code();
        int openTernaries = 0;
        int index = 0;
        while (index < code.length()) {
            String symbol = operatorAt(code, index);
            if (symbol == null) {
                index++;
                continue;
            }
            int start = index;
            index += symbol.length();
            if (SKIPPED_SYMBOLS.contains(symbol) || GENERIC_AMBIGUOUS_SYMBOLS.contains(symbol)) {
                continue;
            }
            boolean skip = false;
            if (QUESTION.equals(symbol)) {
                skip = isWildcard(code, start);
                if (!skip) {
                    openTernaries++;
                }
            } else if (COLON.equals(symbol)) {
                skip = openTernaries == 0;
                if (!skip) {
                    openTernaries--;
                }
            } else if (ARITHMETIC_SYMBOLS.contains(symbol)) {
                skip = isUnaryContext(code, start);
            }
            if (!skip) {
                requireSpaces(source, code, start, symbol, violations);
            }
        }
    }

    private static String operatorAt(String code, int index) {
        for (String symbol : OPERATOR_SYMBOLS) {
            if (code.startsWith(symbol, index)) {
                return symbol;
            }
        }
        return null;
    }

    private static boolean isWildcard(String code, int questionMark) {
        int previous = previousNonSpace(code, questionMark);
        if (previous < 0) {
            return false;
        }
        char last = code.charAt(previous);
        return last == GENERIC_OPEN || last == LIST_SEPARATOR;
    }

    private static boolean isUnaryContext(String code, int start) {
        int previous = previousNonSpace(code, start);
        if (previous < 0) {
            return true;
        }
        char last = code.charAt(previous);
        if (last == CLOSE_PAREN && isCast(code, previous)) {
            return true;
        }
        if (!isOperandEnd(last)) {
            return true;
        }
        return EXPRESSION_KEYWORDS.contains(wordEndingAt(code, previous));
    }

    private static boolean isOperandEnd(char character) {
        return Character.isLetterOrDigit(character) || character == '_' || character == '$' || character == CLOSE_PAREN
                || character == CLOSE_BRACKET || character == '"' || character == '\''
                || character == SourceMask.FILLER;
    }

    private static boolean isCast(String code, int closeParen) {
        int openParen = closeParen - 1;
        int depth = 1;
        while (openParen >= 0) {
            char current = code.charAt(openParen);
            if (current == CLOSE_PAREN) {
                depth++;
            }
            if (current == OPEN_PAREN) {
                depth--;
            }
            if (depth == 0) {
                break;
            }
            openParen--;
        }
        if (openParen < 0 || !SIMPLE_TYPE.matcher(code.substring(openParen + 1, closeParen)).matches()) {
            return false;
        }
        if (closeParen + 1 >= code.length()) {
            return true;
        }
        return NOT_AFTER_CAST.indexOf(code.charAt(closeParen + 1)) < 0;
    }

    private static int previousNonSpace(String code, int before) {
        int index = before - 1;
        while (index >= 0 && Character.isWhitespace(code.charAt(index))) {
            index--;
        }
        return index;
    }

    private static String wordEndingAt(String code, int end) {
        int start = end;
        while (start > 0 && Character.isJavaIdentifierPart(code.charAt(start - 1))) {
            start--;
        }
        return code.substring(start, end + 1);
    }

    private static void requireSpaces(Parsed source, String code, int start, String symbol, List<String> violations) {
        boolean spaceBefore = start == 0 || Character.isWhitespace(code.charAt(start - 1));
        int end = start + symbol.length();
        boolean spaceAfter = end >= code.length() || Character.isWhitespace(code.charAt(end));
        if (!spaceBefore || !spaceAfter) {
            violations.add(CodingRules.violation(source, CodingRules.line(code, start), Rule.OPERATOR_SPACING,
                    "运算符 " + symbol + " 左右各要有一个空格"));
        }
    }

    private static void lineComments(Parsed source, List<String> violations) {
        String[] lines = source.lineComments().split(String.valueOf(LINE_BREAK), -1);
        for (int index = 0; index < lines.length; index++) {
            String line = lines[index];
            int start = line.indexOf(LINE_COMMENT);
            if (start < 0) {
                continue;
            }
            if (!line.substring(0, start).isBlank()) {
                violations.add(CodingRules.violation(source, index + FIRST_LINE, Rule.COMMENT_ON_OWN_LINE,
                        "单行注释写在被注释语句的上一行，不写在语句后面"));
            }
            String content = line.substring(start + LINE_COMMENT.length());
            if (content.isBlank()) {
                continue;
            }
            boolean singleSpace = content.startsWith(COMMENT_INDENT)
                    && !content.substring(1).startsWith(COMMENT_INDENT);
            if (!singleSpace) {
                violations.add(CodingRules.violation(source, index + FIRST_LINE, Rule.LINE_COMMENT_SPACING,
                        "双斜线与注释内容之间有且仅有一个空格"));
            }
        }
    }
}
