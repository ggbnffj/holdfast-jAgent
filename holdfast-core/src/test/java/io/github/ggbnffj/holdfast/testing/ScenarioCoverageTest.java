package io.github.ggbnffj.holdfast.testing;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 一期回归场景映射的完整性测试：设计 14.4 属于一期的每个场景都必须出现在映射文档里。
 *
 * 测试接缝说明：
 * 直接读仓库里的 agent-runtime/scenario-coverage.md，不启动内核。Maven 在模块目录下运行，
 * IDE 可能在仓库根目录运行，所以两种位置都接受。
 *
 * @author liushuo
 * @date 2026/12/07
 */
class ScenarioCoverageTest {

    /** 映射测试列中的类名与方法引用。 */
    private static final Pattern REFERENCE = Pattern.compile("`([A-Za-z0-9_]+)(?:#([A-Za-z0-9_]+))?`");

    private static final List<String> PHASE_ONE = List.of(
            "正常多轮问答",
            "取消后立即发新请求",
            "取消时工具不响应中断",
            "工具迟到",
            "旧持有者晚到",
            "双实例抢占同一会话",
            "杀掉实例",
            "接管时写工具派发中且不可重放",
            "接管时模型请求进行中",
            "反复崩溃的运行",
            "优雅停机",
            "提交途中断连",
            "数据库短暂不可用",
            "连接池耗尽",
            "重复受理",
            "繁忙时插话与跟进",
            "会话队列满",
            "广播丢失",
            "慢的流式消费者",
            "模型渠道限流",
            "端点故障",
            "上下文超长",
            "输出截断且含工具调用",
            "压缩触发",
            "写工具未声明免确认");

    @Test
    void shouldRegisterEveryPhaseOneScenario() throws IOException {
        String mapping = Files.readString(locate(), StandardCharsets.UTF_8);

        for (String scenario : PHASE_ONE) {
            assertThat(mapping).as("场景缺少映射：" + scenario).contains("| " + scenario + " |");
        }
    }

    @Test
    void shouldReferenceExistingTestClassesAndMethods() throws IOException {
        Path mappingPath = locate();
        String mapping = Files.readString(mappingPath, StandardCharsets.UTF_8);
        Map<String, Path> sources = testSources(mappingPath.getParent().getParent());

        for (String scenario : PHASE_ONE) {
            List<TestReference> references = references(testCell(mapping, scenario));
            assertThat(references).as("场景没有测试引用：" + scenario).isNotEmpty();
            for (TestReference reference : references) {
                Path source = sources.get(reference.className());
                assertThat(source).as("测试类不存在：" + reference.className()).isNotNull();
                if (reference.method() != null) {
                    assertThat(Files.readString(source, StandardCharsets.UTF_8))
                            .as("测试方法不存在：" + reference)
                            .containsPattern("\\bvoid\\s+" + Pattern.quote(reference.method()) + "\\s*\\(");
                }
            }
        }
    }

    @Test
    void shouldNameTheFaultInjectionToolsAndTheSlowKillTest() throws IOException {
        String mapping = Files.readString(locate(), StandardCharsets.UTF_8);

        assertThat(mapping).contains("FaultyExecutionStore", "FenceRejectingStore", "FaultyDataSource",
                "VirtualClock", "KillProcessTakeoverTest", "WebSseTest");
    }

    /**
     * 找到映射文档；兼容 Maven 的模块工作目录与 IDE 的仓库根目录。
     *
     * @return 文档路径
     */
    private static Path locate() {
        Path working = Path.of(System.getProperty("user.dir"));
        Path direct = working.resolve("agent-runtime/scenario-coverage.md");
        return Files.exists(direct) ? direct : working.resolve("../agent-runtime/scenario-coverage.md");
    }

    /**
     * 取一个场景行的测试列。
     *
     * @param mapping  映射文档
     * @param scenario 场景名
     * @return 测试列文本，找不到时为空串
     */
    private static String testCell(String mapping, String scenario) {
        String prefix = "| " + scenario + " | ";
        for (String line : mapping.lines().toList()) {
            if (line.startsWith(prefix)) {
                String[] cells = line.split("\\|", -1);
                return cells.length > 2 ? cells[2].trim() : "";
            }
        }
        return "";
    }

    /**
     * 解析测试列里的类名与方法引用。
     *
     * @param cell 测试列文本
     * @return 引用列表
     */
    private static List<TestReference> references(String cell) {
        List<TestReference> references = new ArrayList<>();
        Matcher matcher = REFERENCE.matcher(cell);
        while (matcher.find()) {
            references.add(new TestReference(matcher.group(1), matcher.group(2)));
        }
        return references;
    }

    /**
     * 扫描仓库里的测试源文件，按简单类名索引。
     *
     * @param repository 仓库根目录
     * @return 简单类名到源文件路径
     * @throws IOException 遍历失败
     */
    private static Map<String, Path> testSources(Path repository) throws IOException {
        Map<String, Path> sources = new HashMap<>();
        try (Stream<Path> paths = Files.walk(repository)) {
            paths.filter(Files::isRegularFile)
                    .filter(path -> path.toString().replace('\\', '/').contains("/src/test/java/"))
                    .filter(path -> path.getFileName().toString().endsWith(".java"))
                    .forEach(path -> sources.putIfAbsent(
                            path.getFileName().toString().replace(".java", ""), path));
        }
        return sources;
    }

    /**
     * 映射中引用的一个测试。
     *
     * @param className 测试类简单名
     * @param method    测试方法名，类级引用时为空
     */
    private record TestReference(String className, String method) {
    }
}
