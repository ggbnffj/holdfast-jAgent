package io.github.ggbnffj.holdfast.routing;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Objects;

/**
 * 默认的 A/B 分配器：对实验名与实验对象做 SHA-256，再按候选数量取模。
 *
 * 职责说明：
 * 同一个实验与对象总是得到同一个候选，不同对象近似均匀地落到各候选，所以同一用户不会在请求间跳版本。
 * 不依赖随机数、时间或进程状态，测试与回放都可复现。
 *
 * 约束说明：
 * 属于公开面。候选列表不能为空；实验名与对象不能为空白。算法可被宿主替换，但替换实现也必须确定性。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class HashVariantAssigner implements VariantAssigner {

    /** 摘要算法，JDK 自带。 */
    private static final String ALGORITHM = "SHA-256";

    /** 实验名与对象之间的分隔符，避免拼接歧义。 */
    private static final char SEPARATOR = '\u0000';

    /**
     * 创建一个哈希分配器。
     */
    public HashVariantAssigner() {
    }

    /**
     * 按实验名与对象的摘要选择候选。
     *
     * @param experiment 实验名
     * @param subject    稳定的实验对象
     * @param variants   候选名列表
     * @return 选中的候选名
     */
    @Override
    public String assign(String experiment, String subject, List<String> variants) {
        Objects.requireNonNull(experiment, "实验名不能为空");
        Objects.requireNonNull(subject, "实验对象不能为空");
        Objects.requireNonNull(variants, "候选列表不能为空");
        if (experiment.isBlank() || subject.isBlank()) {
            throw new IllegalArgumentException("实验名与实验对象不能为空白");
        }
        if (variants.isEmpty()) {
            throw new IllegalArgumentException("候选列表不能为空");
        }
        byte[] digest = digest(experiment + SEPARATOR + subject);
        int selected = Math.floorMod(readInt(digest), variants.size());
        return variants.get(selected);
    }

    /**
     * 算一段文本的 SHA-256。
     *
     * @param text 文本
     * @return 摘要字节
     */
    private static byte[] digest(String text) {
        try {
            return MessageDigest.getInstance(ALGORITHM).digest(text.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("运行环境不支持 " + ALGORITHM, exception);
        }
    }

    /**
     * 取摘要前四个字节作为有符号整数。
     *
     * @param digest 摘要字节
     * @return 整数
     */
    private static int readInt(byte[] digest) {
        return (digest[0] & 0xFF) << 24 | (digest[1] & 0xFF) << 16 | (digest[2] & 0xFF) << 8 | digest[3] & 0xFF;
    }
}
