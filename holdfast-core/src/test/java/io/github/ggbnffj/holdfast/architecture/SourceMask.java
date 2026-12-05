package io.github.ggbnffj.holdfast.architecture;

/**
 * 源码掩码：把字面量与注释换成占位符，得到只剩代码骨架的文本，供格式规则做文本匹配。
 *
 * 职责说明：
 * 手册的格式条款讲的是代码里的空格、括号与运算符。字符串、字符、文本块、数字字面量以及注释里的同样字符不属于代码，
 * 必须先遮蔽掉，否则字符串里的冒号、注释里的星号都会被误判。掩码与原文逐字符等长，换行原样保留，
 * 所以同一下标在两边指向同一个位置。
 *
 * 约束说明：
 * 提供两种视图。遮蔽字面量与全部注释的视图用来检查代码；遮蔽字面量与块注释、保留行注释的视图用来检查行注释的写法。
 * 这不是完整的词法分析器，不处理 Unicode 转义形成的分隔符。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class SourceMask {

    /** 占位符。它不是空白，也不是任何 Java 语法的组成部分。 */
    static final char FILLER = '\u0001';

    private static final char SLASH = '/';
    private static final char ASTERISK = '*';
    private static final char DOUBLE_QUOTE = '"';
    private static final char SINGLE_QUOTE = '\'';
    private static final char BACKSLASH = '\\';
    private static final char DOT = '.';
    private static final int TEXT_BLOCK_DELIMITER = 3;
    private static final String BLOCK_COMMENT_END = "*/";

    private SourceMask() {
    }

    /**
     * 遮蔽字面量与全部注释，只剩代码。
     *
     * @param text 源码原文
     * @return 与原文等长的掩码
     */
    static String maskLiteralsAndComments(String text) {
        return scan(text, true, true);
    }

    /**
     * 遮蔽字面量与块注释，保留行注释。
     *
     * @param text 源码原文
     * @return 与原文等长的掩码
     */
    static String maskLiteralsAndBlockComments(String text) {
        return scan(text, true, false);
    }

    private static String scan(String text, boolean maskBlockComments, boolean maskLineComments) {
        StringBuilder out = new StringBuilder(text.length());
        int length = text.length();
        int index = 0;
        while (index < length) {
            char current = text.charAt(index);
            char next = index + 1 < length ? text.charAt(index + 1) : '\0';
            if (current == SLASH && next == SLASH) {
                int end = lineBreakAt(text, index);
                appendSpan(out, text, index, end, maskLineComments);
                index = end;
            } else if (current == SLASH && next == ASTERISK) {
                int end = blockCommentEndAt(text, index);
                appendSpan(out, text, index, end, maskBlockComments);
                index = end;
            } else if (current == DOUBLE_QUOTE) {
                index = appendQuoted(out, text, index, isTextBlockStart(text, index));
            } else if (current == SINGLE_QUOTE) {
                index = appendQuoted(out, text, index, false);
            } else if (isNumberStart(text, index)) {
                int end = numberEndAt(text, index);
                appendSpan(out, text, index, end, true);
                index = end;
            } else {
                out.append(current);
                index++;
            }
        }
        return out.toString();
    }

    private static int lineBreakAt(String text, int start) {
        int lineBreak = text.indexOf('\n', start);
        return lineBreak < 0 ? text.length() : lineBreak;
    }

    private static int blockCommentEndAt(String text, int start) {
        int end = text.indexOf(BLOCK_COMMENT_END, start + 2);
        return end < 0 ? text.length() : end + BLOCK_COMMENT_END.length();
    }

    private static boolean isTextBlockStart(String text, int index) {
        return text.startsWith("\"\"\"", index);
    }

    /**
     * 复制一段带引号的字面量：引号原样保留，内容换成占位符。
     *
     * @return 字面量之后第一个字符的下标
     */
    private static int appendQuoted(StringBuilder out, String text, int start, boolean textBlock) {
        char quote = text.charAt(start);
        int delimiter = textBlock ? TEXT_BLOCK_DELIMITER : 1;
        int bodyStart = start + delimiter;
        int closing = textBlock ? textBlockEndAt(text, bodyStart) : quotedEndAt(text, bodyStart, quote);
        for (int index = start; index < bodyStart && index < text.length(); index++) {
            out.append(quote);
        }
        appendSpan(out, text, bodyStart, closing, true);
        for (int index = 0; index < delimiter && closing + index < text.length(); index++) {
            out.append(quote);
        }
        return Math.min(closing + delimiter, text.length());
    }

    private static int quotedEndAt(String text, int start, char quote) {
        int index = start;
        while (index < text.length()) {
            char current = text.charAt(index);
            if (current == BACKSLASH) {
                index += 2;
                continue;
            }
            if (current == quote || current == '\n') {
                return index;
            }
            index++;
        }
        return text.length();
    }

    private static int textBlockEndAt(String text, int start) {
        int candidate = text.indexOf("\"\"\"", start);
        while (candidate >= 0) {
            int backslashes = 0;
            for (int index = candidate - 1; index >= start && text.charAt(index) == BACKSLASH; index--) {
                backslashes++;
            }
            if (backslashes % 2 == 0) {
                return candidate;
            }
            candidate = text.indexOf("\"\"\"", candidate + 1);
        }
        return text.length();
    }

    private static boolean isNumberStart(String text, int index) {
        char current = text.charAt(index);
        char previous = index > 0 ? text.charAt(index - 1) : '\0';
        boolean afterIdentifier = Character.isJavaIdentifierPart(previous) || previous == DOT;
        if (Character.isDigit(current)) {
            return !afterIdentifier;
        }
        if (current == DOT) {
            boolean digitNext = index + 1 < text.length() && Character.isDigit(text.charAt(index + 1));
            return digitNext && !Character.isJavaIdentifierPart(previous);
        }
        return false;
    }

    private static int numberEndAt(String text, int start) {
        int index = start;
        while (index < text.length()) {
            char current = text.charAt(index);
            boolean exponentSign = "eEpP".indexOf(current) >= 0 && index + 1 < text.length()
                    && (text.charAt(index + 1) == '+' || text.charAt(index + 1) == '-');
            if (exponentSign) {
                index += 2;
                continue;
            }
            if (Character.isLetterOrDigit(current) || current == '_' || current == DOT) {
                index++;
                continue;
            }
            break;
        }
        return index;
    }

    private static void appendSpan(StringBuilder out, String text, int from, int to, boolean mask) {
        if (!mask) {
            out.append(text, from, to);
            return;
        }
        for (int index = from; index < to; index++) {
            char current = text.charAt(index);
            out.append(current == '\n' || current == '\r' ? current : FILLER);
        }
    }
}
