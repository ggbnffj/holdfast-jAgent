package io.github.ggbnffj.holdfast.internal.state;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ToolSpec;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * 配置快照的内容哈希：把一份智能体定义规范化后算出哈希。
 *
 * 职责说明：
 * 运行在受理时钉住哈希，之后配置怎么改都不影响进行中的运行。规范化时每个字段带长度前缀后依次拼接，
 * 所以字段内容里出现分隔符也不会让两份不同的内容撞在一起；工具白名单先排序，所以工具登记顺序不影响哈希。
 *
 * 约束说明：
 * 快照的持久化与按哈希取回由执行存储适配器实现，快照文本的编码由存储的 JSON 编解码端口完成；
 * 这里只负责规范化、算哈希以及定义与快照之间的转换。属于内核内部，不在公开面上。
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
        return new ConfigSnapshotHash(digest(canonical.toString()));
    }

    /**
     * 把智能体定义与模型可见的工具描述做成一份可持久化的配置快照。
     *
     * @param definition 智能体定义
     * @param tools      模型可见的工具描述，按名称排序
     * @return 配置快照
     */
    public static ConfigSnapshot snapshot(AgentDefinition definition, List<ToolSpec> tools) {
        Objects.requireNonNull(definition, "智能体定义不能为空");
        Objects.requireNonNull(tools, "工具描述不能为空");
        Map<String, String> schemaHashes = new TreeMap<>();
        for (ToolSpec tool : tools) {
            schemaHashes.put(tool.name(), digest(tool.parametersJson()));
        }
        return new ConfigSnapshot(hash(definition), definition.key(), definition.systemPrompt(),
                definition.modelChannel(), tools.stream().map(ToolSpec::name).toList(),
                definition.mode().name(), definition.budget().maxTurns(), definition.budget().maxToolCalls(),
                definition.budget().maxTokens(), definition.budget().maxWallClock(),
                definition.defaultBusyPolicy().name(), definition.noProgressTurns(), schemaHashes);
    }

    /**
     * 由配置快照重建智能体定义，并复核内容哈希，供接管与回放取回运行钉住的那份配置。
     *
     * @param snapshot 配置快照
     * @return 智能体定义
     * @throws IllegalStateException 快照里的枚举或预算不合法，或内容与哈希不一致
     */
    public static AgentDefinition definition(ConfigSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "配置快照不能为空");
        AgentDefinition definition;
        try {
            definition = AgentDefinition.builder()
                    .key(snapshot.agentKey())
                    .systemPrompt(snapshot.systemPrompt())
                    .modelChannel(snapshot.modelChannel())
                    .tools(snapshot.tools().toArray(String[]::new))
                    .mode(OrchestrationMode.valueOf(snapshot.mode()))
                    .budget(new Budget(snapshot.maxTurns(), snapshot.maxToolCalls(), snapshot.maxTokens(),
                            snapshot.maxWallClock()))
                    .whenBusy(BusyPolicy.valueOf(snapshot.defaultBusyPolicy()))
                    .noProgressTurns(snapshot.noProgressTurns())
                    .build();
        } catch (IllegalArgumentException exception) {
            throw new IllegalStateException("配置快照的内容不合法：" + snapshot.hash().value(), exception);
        }
        if (!hash(definition).equals(snapshot.hash())) {
            throw new IllegalStateException("配置快照的内容与哈希不一致：" + snapshot.hash().value());
        }
        return definition;
    }

    /**
     * 算一段文本的 SHA-256，转成小写的十六进制。
     *
     * @param text 文本
     * @return 十六进制摘要
     */
    private static String digest(String text) {
        try {
            byte[] digest = MessageDigest.getInstance(ALGORITHM).digest(text.getBytes(StandardCharsets.UTF_8));
            return toHex(digest);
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
