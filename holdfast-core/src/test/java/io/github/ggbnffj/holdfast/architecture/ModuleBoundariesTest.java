package io.github.ggbnffj.holdfast.architecture;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 制品之间依赖方向的边界测试。
 *
 * 测试接缝说明：
 * 对真实仓库执行 ModuleBoundaries 的全部规则。规则本身另用 ReactorFixture 摆出的样例仓库自检：
 * 合规的样例仓库必须通过，注入了每一种违规的样例仓库必须被对应的规则报出来。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class ModuleBoundariesTest {

    private static final String GROUP = ModuleBoundaries.GROUP_ID;
    private static final String EMPTY_LIST = "# 空清单\n";

    @TempDir
    Path tempDir;

    private static RepoLayout repo;

    @BeforeAll
    static void locateRepository() {
        repo = RepoLayout.detect();
    }

    @Test
    void repositoryShouldFollowTheArtifactStructure() {
        List<String> violations = ModuleBoundaries.all(repo.root(), PublicSurfaceList.load());

        assertThat(violations).isEmpty();
    }

    @Test
    void repoLayoutShouldPointAtTheRealRepository() {
        assertThat(repo.root()).isDirectory();
        assertThat(repo.root().resolve(RepoLayout.CORE_MODULE).resolve("pom.xml")).isRegularFile();
        assertThat(repo.module(ReactorFixture.WEB)).isEqualTo(repo.root().resolve(ReactorFixture.WEB));
    }

    @Test
    void rulesShouldAcceptACompliantReactor() throws IOException {
        Path fixture = ReactorFixture.compliant(tempDir.resolve("compliant"));

        List<String> violations = ModuleBoundaries.all(fixture, PublicSurfaceList.parse(EMPTY_LIST));

        assertThat(violations).isEmpty();
    }

    @Test
    void pomsShouldInheritAndInterpolateAlongTheParentChain() throws IOException {
        Path fixture = ReactorFixture.compliant(tempDir.resolve("inheritance"));
        Path webPom = fixture.resolve(ReactorFixture.WEB).resolve("pom.xml");

        ReactorPoms.Pom web = ReactorPoms.read(webPom);
        ReactorPoms.Pom core = ReactorPoms.read(fixture.resolve(ReactorFixture.CORE).resolve("pom.xml"));
        ReactorPoms.Pom bom = ReactorPoms.read(fixture.resolve(ReactorFixture.BOM).resolve("pom.xml"));

        assertThat(web.parent().artifactId()).isEqualTo(ModuleBoundaries.ROOT_ARTIFACT_ID);
        assertThat(web.version()).isEqualTo(ReactorFixture.VERSION);
        assertThat(core.dependencies()).extracting(ReactorPoms.Dependency::version).containsExactly("2.0.13");
        assertThat(ReactorPoms.effectiveDependencies(web)).hasSize(2);
        assertThat(ReactorPoms.effectiveDependencies(bom)).isEmpty();
        assertThat(ReactorPoms.effectiveManagedDependencies(bom))
                .extracting(ReactorPoms.Dependency::artifactId)
                .containsExactlyInAnyOrderElementsOf(ModuleBoundaries.CODE_MODULES);
    }

    @Test
    void rulesShouldFlagEveryKindOfViolation() throws IOException {
        Path fixture = ReactorFixture.compliant(tempDir.resolve("violating"));
        ReactorFixture.setDependencies(fixture, ReactorFixture.CORE,
                ReactorFixture.dependency("org.slf4j", "slf4j-api", "${slf4j.version}"),
                ReactorFixture.dependency("org.example", "json-lib", "1.0"),
                ReactorFixture.dependency("org.example", "lib", "1.0"));
        ReactorFixture.setDependencies(fixture, ReactorFixture.WEB,
                ReactorFixture.dependency(GROUP, ReactorFixture.CORE, "${project.version}"),
                ReactorFixture.dependency(GROUP, ReactorFixture.STORE, "${project.version}"));
        ReactorFixture.addSource(fixture, ReactorFixture.BOM, "src/main/java/com/example/Any.java");
        ReactorFixture.manage(fixture, ReactorFixture.BOM,
                ReactorFixture.dependency("org.junit.jupiter", "junit-jupiter", "5.10.2"));
        ReactorFixture.setDependencies(fixture, ReactorFixture.METRICS,
                ReactorFixture.dependency(GROUP, ReactorFixture.CORE, "${project.version}"),
                ReactorFixture.dependency("org.example", "lib", "2.0"));
        String list = "class com.example.Missing\n"
                + "class io.github.ggbnffj.holdfast.internal.hidden.Type\n"
                + "class io.github.ggbnffj.holdfast.model.openai.Any\n";
        String misplaced = "src/main/java/io/github/ggbnffj/holdfast/model/openai/Any.java";
        ReactorFixture.addSource(fixture, ReactorFixture.MODEL, misplaced);
        ReactorFixture.addSource(fixture, ReactorFixture.WEB, misplaced);

        List<String> violations = ModuleBoundaries.all(fixture, PublicSurfaceList.parse(list));

        assertThat(violations).anyMatch(violation -> violation.contains("holdfast-core 的非测试依赖只能是日志门面"));
        assertThat(violations).anyMatch(violation -> violation.contains("适配器彼此不依赖"));
        assertThat(violations).anyMatch(violation -> violation.contains("holdfast-bom 不得含任何代码与资源"));
        assertThat(violations).anyMatch(violation -> violation.contains("holdfast-bom 只能管理 holdfast 自己的七个制品"));
        assertThat(violations).anyMatch(violation -> violation.contains("声明的版本不一致"));
        assertThat(violations).anyMatch(violation -> violation.contains("类型 com.example.Missing")
                && violation.contains("实际是 []"));
        assertThat(violations).anyMatch(violation -> violation.contains("internal 包里的类型不属于公开面"));
        assertThat(violations).anyMatch(violation -> violation.contains("必须恰有一个制品提供源文件") && violation.contains("Any"));
    }

    @Test
    void dependencyVersionsShouldCompareAcrossModules() throws IOException {
        Path fixture = ReactorFixture.compliant(tempDir.resolve("versions"));
        ReactorFixture.setDependencies(fixture, ReactorFixture.CORE,
                ReactorFixture.dependency("org.slf4j", "slf4j-api", "2.0.13"));
        ReactorFixture.setDependencies(fixture, ReactorFixture.WEB,
                ReactorFixture.dependency(GROUP, ReactorFixture.CORE, "${project.version}"),
                ReactorFixture.dependency("org.slf4j", "slf4j-api", "2.0.16"));

        List<String> violations = ModuleBoundaries.dependencyVersionsAreConsistent(fixture);

        assertThat(violations).hasSize(1);
        assertThat(violations.get(0)).contains("org.slf4j:slf4j-api:jar:");
    }
}
