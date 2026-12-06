package io.github.ggbnffj.holdfast.internal.state;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.stream.Collectors;

/**
 * 配置快照的内容哈希：把一份智能体定义规范化后算出哈希。
 *
 * 职责说明：
 * 运行在受理时钉住哈希，之后配置怎么改都不影响进行中的运行。规范化时每个字段带长度前缀后依次拼接，
 * 所以字段内容里出现分隔符也不会让两份不同的内容撞在一起；工具白名单先排序，所以工具登记顺序不影响哈希。
 *
 * 约束说明：
 * 快照的持久化与按哈希取回在配置快照那部分实现，这里只负责算哈希。属于内核内部，不在公开面上。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class ConfigSnapshots {

    /** 摘要算法，JDK 自带。 */
    private static final String ALGORITHM = "SHA-256";

    /** 工具白名单规范化时的连接符，排序后再拼接。 */
    private static final String TOOL_SEPARATOR = ",";

    /** 十六进制的输出字符，统一用小写。 */
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    /** 一个字节输出两个十六进制字符。 */
    private static final int HEX_DIGITS_PER_BYTE = 2;

    /** 一个十六进制字符对应的位数。 */
    private static final int BITS_PER_HEX_DIGIT = 4;

    /** 取一个字节的全部八位。 */
    private static final int BYTE_MASK = 0xFF;

    /** 取低四位。 */
    private static final int NIBBLE_MASK = 0xF;

    /**
     * 工具类，不允许实例化。
     */
    private ConfigSnapshots() {
    }

    /**
     * 算一份智能体定义的内容哈希。
     *
     * @param definition 智能体定义
     * @return 内容哈希
     */
    public static ConfigSnapshotHash hash(AgentDefinition definition) {
        String tools = definition.tools().stream().sorted().collect(Collectors.joining(TOOL_SEPARATOR));
        StringBuilder canonical = new StringBuilder();
        append(canonical, definition.key());
        append(canonical, definition.systemPrompt());
        append(canonical, definition.modelChannel());
        append(canonical, tools);
        append(canonical, definition.mode().name());
        append(canonical, String.valueOf(definition.budget().maxTurns()));
        append(canonical, String.valueOf(definition.budget().maxToolCalls()));
        append(canonical, String.valueOf(definition.budget().maxTokens()));
        append(canonical, definition.budget().maxWallClock().toString());
        append(canonical, definition.defaultBusyPolicy().name());
        append(canonical, String.valueOf(definition.noProgressTurns()));
        try {
            byte[] digest = MessageDigest.getInstance(ALGORITHM)
                    .digest(canonical.toString().getBytes(StandardCharsets.UTF_8));
            return new ConfigSnapshotHash(toHex(digest));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("运行环境不支持 " + ALGORITHM, exception);
        }
    }

    /**
     * 把一个字段带长度前缀接到规范化文本的后面。
     *
     * @param canonical 规范化文本
     * @param field     字段内容
     */
    private static void append(StringBuilder canonical, String field) {
        canonical.append(field.length()).append(':').append(field);
    }

    /**
     * 把摘要转成小写的十六进制文本。
     *
     * @param bytes 摘要的原始字节
     * @return 十六进制文本，长度是字节数的两倍
     */
    private static String toHex(byte[] bytes) {
        StringBuilder text = new StringBuilder(bytes.length * HEX_DIGITS_PER_BYTE);
        for (byte value : bytes) {
            int raw = value & BYTE_MASK;
            text.append(HEX[raw >>> BITS_PER_HEX_DIGIT]).append(HEX[raw & NIBBLE_MASK]);
        }
        return text.toString();
    }
}
