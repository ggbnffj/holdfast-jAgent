package io.github.ggbnffj.holdfast.internal.governance;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * 工具结果的落库规范化：超过上限时保留头尾，中间加上截断标记。
 *
 * 职责说明：
 * 工具返回的内容可能很大。落库与进入模型输入都用同一份截断后的文本，所以回放时也只有头尾。
 * 截断按 UTF-8 字节数计算，不把一个字符切成半个；头与尾各占扣除标记后的预算。
 *
 * 约束说明：
 * 只处理文本结果。上限以字节为单位，包含截断标记；上限小到放不下标记时只保留标记。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class ToolResults {

    /** 截断标记，前后各带一个换行。 */
    public static final String TRUNCATION_MARKER = "\n...[已截断]...\n";

    /** 标记的 UTF-8 字节数。 */
    private static final int MARKER_BYTES = TRUNCATION_MARKER.getBytes(StandardCharsets.UTF_8).length;

    /** 编码一个码点需要的最大字节数。 */
    private static final int MAX_CODE_POINT_BYTES = 4;

    /** 两字节码点的下界。 */
    private static final int TWO_BYTE_MIN = 0x80;

    /** 三字节码点的下界。 */
    private static final int THREE_BYTE_MIN = 0x800;

    /** 四字节码点的下界。 */
    private static final int FOUR_BYTE_MIN = 0x10000;

    /**
     * 工具类，不允许实例化。
     */
    private ToolResults() {
    }

    /**
     * 按字节上限截断文本：不够长时原样返回，超过时保留头尾并加标记。
     *
     * @param content  原始文本
     * @param maxBytes 字节上限
     * @return 截断后的文本与是否截断过
     */
    public static Result truncate(String content, int maxBytes) {
        Objects.requireNonNull(content, "结果正文不能为空");
        if (maxBytes < 1) {
            throw new IllegalArgumentException("结果上限必须为正数");
        }
        if (utf8Length(content) <= maxBytes) {
            return new Result(content, false);
        }
        if (maxBytes <= MARKER_BYTES) {
            return new Result(TRUNCATION_MARKER, true);
        }
        int budget = maxBytes - MARKER_BYTES;
        int headBudget = budget / 2;
        int tailBudget = budget - headBudget;
        StringBuilder truncated = new StringBuilder(maxBytes);
        appendHead(truncated, content, headBudget);
        truncated.append(TRUNCATION_MARKER);
        appendTail(truncated, content, tailBudget);
        return new Result(truncated.toString(), true);
    }

    /**
     * 从头取到预算用完为止。
     *
     * @param target 正在构造的文本
     * @param source 原始文本
     * @param budget 字节预算
     */
    private static void appendHead(StringBuilder target, String source, int budget) {
        int used = 0;
        int index = 0;
        while (index < source.length()) {
            int codePoint = source.codePointAt(index);
            int bytes = utf8Length(codePoint);
            if (used + bytes > budget) {
                return;
            }
            target.appendCodePoint(codePoint);
            used += bytes;
            index += Character.charCount(codePoint);
        }
    }

    /**
     * 从尾取到预算用完为止，保持在原文里的先后顺序。
     *
     * @param target 正在构造的文本
     * @param source 原始文本
     * @param budget 字节预算
     */
    private static void appendTail(StringBuilder target, String source, int budget) {
        int used = 0;
        int index = source.length();
        StringBuilder tail = new StringBuilder(budget);
        while (index > 0) {
            int previous = source.offsetByCodePoints(index, -1);
            int codePoint = source.codePointAt(previous);
            int bytes = utf8Length(codePoint);
            if (used + bytes > budget) {
                break;
            }
            tail.appendCodePoint(codePoint);
            used += bytes;
            index = previous;
        }
        target.append(tail.reverse());
    }

    /**
     * 文本的 UTF-8 字节数。
     *
     * @param content 文本
     * @return 字节数
     */
    private static int utf8Length(String content) {
        int bytes = 0;
        int index = 0;
        while (index < content.length()) {
            int codePoint = content.codePointAt(index);
            bytes += utf8Length(codePoint);
            index += Character.charCount(codePoint);
        }
        return bytes;
    }

    /**
     * 一个码点的 UTF-8 字节数。
     *
     * @param codePoint 码点
     * @return 字节数
     */
    private static int utf8Length(int codePoint) {
        if (codePoint < TWO_BYTE_MIN) {
            return 1;
        }
        if (codePoint < THREE_BYTE_MIN) {
            return 2;
        }
        if (codePoint < FOUR_BYTE_MIN) {
            return 3;
        }
        return MAX_CODE_POINT_BYTES;
    }

    /**
     * 截断结果。
     *
     * @param content   规范化后的文本
     * @param truncated 是否截断过
     */
    public record Result(String content, boolean truncated) {
    }
}
