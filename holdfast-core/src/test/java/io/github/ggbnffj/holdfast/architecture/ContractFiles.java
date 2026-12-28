package io.github.ggbnffj.holdfast.architecture;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * 兼容基线文件：读取冻结的二期契约与兼容增量，并提供通用的破坏性变化比较器。
 *
 * 职责说明：
 * 冻结文件放在仓库根目录的 compatibility/baseline 下。这里负责按行读取、按 key=value 读取、
 * 在显式请求时写出新基线，以及比较当前契约与冻结基线加兼容增量的差异。
 *
 * 约束说明：
 * 正常构建只读不写；只有显式传入 -Dholdfast.compat.write=true 时才写出基线文件。
 * 比较器把基线里有而当前没有的条目判为破坏，把当前多出来但没有登记进兼容增量的条目判为未登记变更。
 *
 * @author liushuo
 * @date 2026/12/26
 */
public final class ContractFiles {

    /** 显式写出基线的系统属性名。 */
    public static final String WRITE_PROPERTY = "holdfast.compat.write";

    /** 兼容目录在仓库根目录下的相对路径。 */
    private static final String COMPATIBILITY_DIR = "compatibility";

    /** 基线目录在兼容目录下的相对路径。 */
    private static final String BASELINE_DIR = "baseline";

    /** 增量目录在基线目录下的相对路径。 */
    private static final String INCREMENTS_DIR = "increments";

    /**
     * 工具类，不允许实例化。
     */
    private ContractFiles() {
    }

    /**
     * 兼容目录。
     *
     * @return 仓库里的 compatibility 目录
     */
    public static Path compatibilityDir() {
        return RepoLayout.detect().root().resolve(COMPATIBILITY_DIR);
    }

    /**
     * 基线目录。
     *
     * @return 仓库里的 compatibility/baseline 目录
     */
    public static Path baselineDir() {
        return compatibilityDir().resolve(BASELINE_DIR);
    }

    /**
     * 某个基线文件的兼容增量文件。
     *
     * @param name 相对基线目录的文件名，例如 public-surface.txt
     * @return 兼容增量文件路径
     */
    public static Path incrementFile(String name) {
        return baselineDir().resolve(INCREMENTS_DIR).resolve(name);
    }

    /**
     * 读取非空、非注释行，去掉首尾空白。
     *
     * @param file 文件路径
     * @return 有效行
     */
    public static List<String> lines(Path file) {
        if (!Files.isRegularFile(file)) {
            return List.of();
        }
        try {
            List<String> result = new ArrayList<>();
            for (String raw : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                String line = raw.strip();
                if (line.isEmpty() || line.startsWith("#")) {
                    continue;
                }
                result.add(line);
            }
            return List.copyOf(result);
        } catch (IOException exception) {
            throw new UncheckedIOException("读取兼容基线文件失败：" + file, exception);
        }
    }

    /**
     * 读取按 key=value 组织的文件。
     *
     * @param file 文件路径
     * @return 保持文件顺序的键值对
     */
    public static Map<String, String> keyValues(Path file) {
        Map<String, String> values = new LinkedHashMap<>();
        for (String line : lines(file)) {
            int separator = line.indexOf('=');
            if (separator <= 0) {
                throw new IllegalArgumentException("兼容基线文件的行不是 key=value 格式：" + line);
            }
            String key = line.substring(0, separator).strip();
            String value = line.substring(separator + 1).strip();
            if (values.put(key, value) != null) {
                throw new IllegalArgumentException("兼容基线文件里有重复的键：" + key);
            }
        }
        return values;
    }

    /**
     * 读取按行组织的文件为集合。
     *
     * @param file 文件路径
     * @return 行集合
     */
    public static Set<String> lineSet(Path file) {
        return new LinkedHashSet<>(lines(file));
    }

    /**
     * 是否显式要求写出基线。
     *
     * @return 系统属性为 true 时为 true
     */
    public static boolean writeRequested() {
        return "true".equalsIgnoreCase(System.getProperty(WRITE_PROPERTY));
    }

    /**
     * 写出基线文件；父目录不存在时创建。
     *
     * @param file  目标文件
     * @param lines 文件内容
     */
    public static void write(Path file, List<String> lines) {
        try {
            Path parent = file.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Files.write(file, lines, StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new UncheckedIOException("写出兼容基线文件失败：" + file, exception);
        }
    }

    /**
     * 把按行组织的 SSE 帧文本合并成按帧分块的条目：每帧从「frame 事件名」开始到「end」结束，
     * 帧内行序参与比较，所以字段顺序被改写时整块内容变化，会被判为破坏性变化。
     *
     * @param lines 帧文本行
     * @return 每帧一块的条目
     */
    public static List<String> frameBlocks(Collection<String> lines) {
        List<String> blocks = new ArrayList<>();
        StringBuilder current = null;
        for (String line : lines) {
            if (line.startsWith("frame ")) {
                if (current != null) {
                    blocks.add(current.toString());
                }
                current = new StringBuilder(line);
            } else if (current != null) {
                current.append('\n').append(line);
                if ("end".equals(line)) {
                    blocks.add(current.toString());
                    current = null;
                }
            }
        }
        if (current != null) {
            blocks.add(current.toString());
        }
        return List.copyOf(blocks);
    }

    /**
     * 比较当前契约与冻结基线加兼容增量。
     *
     * @param baseline   冻结基线里的条目
     * @param current    当前契约里的条目
     * @param increments 已登记的兼容增量
     * @return 比较结果
     */
    public static Comparison compare(Collection<String> baseline, Collection<String> current,
            Collection<String> increments) {
        Set<String> baselineSet = new LinkedHashSet<>(baseline);
        Set<String> currentSet = new LinkedHashSet<>(current);
        Set<String> incrementSet = new LinkedHashSet<>(increments);
        Set<String> removed = new TreeSet<>();
        for (String entry : baselineSet) {
            if (!currentSet.contains(entry)) {
                removed.add(entry);
            }
        }
        Set<String> unregistered = new TreeSet<>();
        for (String entry : currentSet) {
            if (!baselineSet.contains(entry) && !incrementSet.contains(entry)) {
                unregistered.add(entry);
            }
        }
        Set<String> missingIncrement = new TreeSet<>();
        for (String entry : incrementSet) {
            if (!currentSet.contains(entry)) {
                missingIncrement.add(entry);
            }
        }
        return new Comparison(List.copyOf(removed), List.copyOf(unregistered), List.copyOf(missingIncrement));
    }

    /**
     * 比较结果：破坏性删除或改写、未登记的新增、登记了却缺失的增量。
     *
     * @param removed           基线里有而当前没有的条目
     * @param unregistered      当前有但未登记进兼容增量的新条目
     * @param missingIncrement  已登记但当前不存在的增量条目
     */
    public record Comparison(List<String> removed, List<String> unregistered, List<String> missingIncrement) {

        /**
         * 是否没有破坏也没有未登记变更。
         *
         * @return 全部列表为空时为 true
         */
        public boolean compatible() {
            return removed.isEmpty() && unregistered.isEmpty() && missingIncrement.isEmpty();
        }

        /**
         * 供断言失败时阅读的说明。
         *
         * @return 分段的差异说明
         */
        public String describe() {
            StringBuilder report = new StringBuilder();
            append(report, "破坏性变化（冻结基线里有，当前缺失或已改变）：", removed);
            append(report, "未登记的公开变更（需要补登记进 compatibility/baseline/increments）：", unregistered);
            append(report, "已登记但当前缺失的兼容增量：", missingIncrement);
            return report.toString();
        }

        private static void append(StringBuilder report, String title, List<String> values) {
            if (values.isEmpty()) {
                return;
            }
            report.append(title).append('\n');
            for (String value : values) {
                report.append("  ").append(value).append('\n');
            }
        }
    }
}
