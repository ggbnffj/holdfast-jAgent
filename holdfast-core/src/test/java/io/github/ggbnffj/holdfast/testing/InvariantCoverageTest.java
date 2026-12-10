package io.github.ggbnffj.holdfast.testing;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 不变量与错误规则映射的完整性测试：十条不变量和三条错误规则都必须指向真实存在的测试。
 *
 * 测试接缝说明：
 * 直接读仓库里的 agent-runtime/invariant-coverage.md，不启动内核。Maven 在模块目录下运行，
 * IDE 可能在仓库根目录运行，所以两种位置都接受。解析与测试源扫描复用 CoverageMapping；
 * 14.4 场景的映射仍由 ScenarioCoverageTest 守护，本测试只确认文档指向了那张受守护的表。
 *
 * @author liushuo
 * @date 2026/12/07
 */
class InvariantCoverageTest {

    /** 不变量与错误规则的映射文档。 */
    private static final String MAPPING = "invariant-coverage.md";

    /** 14.4 场景映射文档。 */
    private static final String SCENARIO_MAPPING = "scenario-coverage.md";

    /** 四列表格的测试列下标。 */
    private static final int TEST_COLUMN = 3;

    /** 十条不变量。 */
    private static final List<String> INVARIANTS = List.of("I1", "I2", "I3", "I4", "I5", "I6", "I7", "I8", "I9",
            "I10");

    /** 错误影响范围的三条规则。 */
    private static final List<String> RULES = List.of("R1", "R2", "R3");

    /** 二期新增不变量，含 M1 审批对账与 M2 编排运维。 */
    private static final List<String> PHASE_TWO = List.of("I11", "I12", "I13", "I14", "I15", "I16", "I17",
            "I18", "I19");

    /** 必须逐条登记的编号。 */
    private static final List<String> ENTRIES = Stream.of(INVARIANTS, RULES, PHASE_TWO)
            .flatMap(List::stream).toList();

    @Test
    void shouldMapEveryInvariantAndErrorRuleToATest() throws IOException {
        String mapping = Files.readString(CoverageMapping.locate(MAPPING), StandardCharsets.UTF_8);

        for (String entry : ENTRIES) {
            List<CoverageMapping.TestReference> references = CoverageMapping.references(
                    CoverageMapping.cell(mapping, entry, TEST_COLUMN));
            assertThat(references).as(entry + " 缺少测试引用").isNotEmpty();
        }
    }

    @Test
    void shouldReferenceExistingTestClassesAndMethods() throws IOException {
        Path mappingPath = CoverageMapping.locate(MAPPING);
        String mapping = Files.readString(mappingPath, StandardCharsets.UTF_8);
        Map<String, List<Path>> sources = CoverageMapping.testSources(mappingPath.getParent().getParent());

        for (String entry : ENTRIES) {
            List<CoverageMapping.TestReference> references = CoverageMapping.references(
                    CoverageMapping.cell(mapping, entry, TEST_COLUMN));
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
    void shouldPointAtTheGuardedScenarioTable() throws IOException {
        String mapping = Files.readString(CoverageMapping.locate(MAPPING), StandardCharsets.UTF_8);
        int section = mapping.indexOf("## 14.4 回归场景");
        assertThat(section).as("缺少 14.4 场景一节").isGreaterThanOrEqualTo(0);

        String scenarioSection = mapping.substring(section);
        assertThat(scenarioSection).contains(SCENARIO_MAPPING, "ScenarioCoverageTest");
        assertThat(Files.exists(CoverageMapping.locate(SCENARIO_MAPPING)))
                .as("14.4 场景映射文档应当存在").isTrue();
    }
}
