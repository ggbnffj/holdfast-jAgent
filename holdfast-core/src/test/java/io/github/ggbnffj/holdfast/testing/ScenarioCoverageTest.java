package io.github.ggbnffj.holdfast.testing;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 一期回归场景映射的完整性测试：设计 14.4 属于一期的每个场景都必须出现在映射文档里。
 *
 * 测试接缝说明：
 * 直接读仓库里的 agent-runtime/scenario-coverage.md，不启动内核。Maven 在模块目录下运行，
 * IDE 可能在仓库根目录运行，所以两种位置都接受。解析与测试源扫描复用 CoverageMapping。
 *
 * @author liushuo
 * @date 2026/12/07
 */
class ScenarioCoverageTest {

    /** 场景映射文档。 */
    private static final String MAPPING = "scenario-coverage.md";

    /** 场景表的测试列下标。 */
    private static final int TEST_COLUMN = 2;

    /** 一期必须登记的回归场景。 */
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
            "流式输出经反向代理",
            "写工具未声明免确认");

    @Test
    void shouldRegisterEveryPhaseOneScenario() throws IOException {
        String mapping = Files.readString(CoverageMapping.locate(MAPPING), StandardCharsets.UTF_8);

        for (String scenario : PHASE_ONE) {
            assertThat(mapping).as("场景缺少映射：" + scenario).contains("| " + scenario + " |");
        }
    }

    @Test
    void shouldReferenceExistingTestClassesAndMethods() throws IOException {
        Path mappingPath = CoverageMapping.locate(MAPPING);
        String mapping = Files.readString(mappingPath, StandardCharsets.UTF_8);
        Map<String, List<Path>> sources = CoverageMapping.testSources(mappingPath.getParent().getParent());

        for (String scenario : PHASE_ONE) {
            List<CoverageMapping.TestReference> references = CoverageMapping.references(
                    CoverageMapping.cell(mapping, scenario, TEST_COLUMN));
            assertThat(references).as("场景没有测试引用：" + scenario).isNotEmpty();
            for (CoverageMapping.TestReference reference : references) {
                List<Path> candidates = sources.get(reference.className());
                assertThat(candidates).as("测试类不存在：" + reference.className()).isNotEmpty();
                assertThat(candidates).as("测试类名不唯一：" + reference.className()).hasSize(1);
                Path source = candidates.get(0);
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
        String mapping = Files.readString(CoverageMapping.locate(MAPPING), StandardCharsets.UTF_8);

        assertThat(mapping).contains("FaultyExecutionStore", "FenceRejectingStore", "FaultyDataSource",
                "VirtualClock", "KillProcessTakeoverTest", "WebSseTest");
    }
}
