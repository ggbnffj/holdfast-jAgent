package io.github.ggbnffj.holdfast.testing;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * 映射文档的读取工具：定位文档、取表格单元、解析测试引用并扫描测试源码。
 *
 * 测试接缝说明：场景映射与不变量映射共用同一套解析规则，引用统一写成反引号包住的「类#方法」或类名。
 * 文档里出现不存在的测试类或方法时，由调用方的断言给出带编号的失败信息。
 *
 * @author liushuo
 * @date 2026/12/07
 */
final class CoverageMapping {

    /** 测试列中的类名与方法引用。 */
    private static final Pattern REFERENCE = Pattern.compile("`([A-Za-z0-9_]+)(?:#([A-Za-z0-9_]+))?`");

    /**
     * 工具类，不允许实例化。
     */
    private CoverageMapping() {
    }

    /**
     * 找到 agent-runtime 下的映射文档；兼容 Maven 的模块工作目录与 IDE 的仓库根目录。
     *
     * @param fileName 文档文件名
     * @return 文档路径
     */
    static Path locate(String fileName) {
        Path working = Path.of(System.getProperty("user.dir"));
        Path direct = working.resolve("agent-runtime/" + fileName);
        return Files.exists(direct) ? direct : working.resolve("../agent-runtime/" + fileName);
    }

    /**
     * 取一个表格行的某个单元格。
     *
     * @param mapping 映射文档
     * @param label   行首标签，例如 I1 或场景名
     * @param column  单元格下标，从 0 开始（第一个竖线之前的空单元计入）
     * @return 单元格文本，找不到时为空串
     */
    static String cell(String mapping, String label, int column) {
        String prefix = "| " + label + " | ";
        for (String line : mapping.lines().toList()) {
            if (line.startsWith(prefix)) {
                String[] cells = line.split("\\|", -1);
                return cells.length > column ? cells[column].trim() : "";
            }
        }
        return "";
    }

    /**
     * 解析一个单元格里的类名与方法引用。
     *
     * @param cell 单元格文本
     * @return 引用列表
     */
    static List<TestReference> references(String cell) {
        List<TestReference> references = new ArrayList<>();
        Matcher matcher = REFERENCE.matcher(cell);
        while (matcher.find()) {
            references.add(new TestReference(matcher.group(1), matcher.group(2)));
        }
        return references;
    }

    /**
     * 扫描仓库里的测试源文件，按简单类名索引；同名类会得到多个路径，由调用方判断是否可唯一解析。
     *
     * @param repository 仓库根目录
     * @return 简单类名到源文件路径列表
     * @throws IOException 遍历失败
     */
    static Map<String, List<Path>> testSources(Path repository) throws IOException {
        Map<String, List<Path>> sources = new HashMap<>();
        try (Stream<Path> paths = Files.walk(repository)) {
            paths.filter(Files::isRegularFile)
                    .filter(path -> path.toString().replace('\\', '/').contains("/src/test/java/"))
                    .filter(path -> path.getFileName().toString().endsWith(".java"))
                    .forEach(path -> sources.computeIfAbsent(
                            path.getFileName().toString().replace(".java", ""), ignored -> new ArrayList<>())
                            .add(path));
        }
        return sources;
    }

    /**
     * 映射中引用的一个测试。
     *
     * @param className 测试类简单名
     * @param method    测试方法名，类级引用时为空
     */
    record TestReference(String className, String method) {
    }
}
