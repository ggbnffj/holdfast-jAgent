package io.github.ggbnffj.holdfast.internal.skill;

import io.github.ggbnffj.holdfast.skill.SkillPolicy;
import io.github.ggbnffj.holdfast.skill.SkillSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 技能来源扫描、格式与冲突规则的测试。
 *
 * 测试接缝说明：
 * 用临时目录构造合法的、缺描述的、格式错误的与重名的技能，直接驱动扫描器；classpath 来源用测试资源里的一个技能验证。
 * 只断言扫描结果、失败数与冲突数，不依赖真实文件系统之外的时序。
 *
 * @author liushuo
 * @date 2026/12/09
 */
class SkillCatalogTest {

    @TempDir
    Path root;

    @Test
    void shouldScanAValidSkillWithReferences() throws IOException {
        Path directory = Files.createDirectories(root.resolve("query"));
        Files.writeString(directory.resolve("ref.md"), "参考内容", StandardCharsets.UTF_8);
        write(directory, """
                ---
                name: query
                description: 查询数据的步骤
                references: ref.md
                ---
                先查指标，再查明细。
                """);

        SkillCatalog catalog = SkillCatalog.scan(List.of(SkillSource.directory(root)));

        assertThat(catalog.scanned()).isEqualTo(1);
        assertThat(catalog.failed()).isZero();
        assertThat(catalog.find("query")).get().satisfies(skill -> {
            assertThat(skill.description()).isEqualTo("查询数据的步骤");
            assertThat(skill.body()).contains("先查指标").contains("参考内容");
            assertThat(skill.references()).containsExactly("ref.md");
            assertThat(skill.hash()).isNotBlank();
        });
    }

    @Test
    void shouldSkipASkillWithoutDescription() throws IOException {
        Path directory = Files.createDirectories(root.resolve("nameless"));
        write(directory, """
                ---
                name: nameless
                ---
                正文
                """);

        SkillCatalog catalog = SkillCatalog.scan(List.of(SkillSource.directory(root)));

        assertThat(catalog.find("nameless")).isEmpty();
        assertThat(catalog.failed()).isEqualTo(1);
    }

    @Test
    void shouldSkipASkillWithoutFrontMatter() throws IOException {
        Path directory = Files.createDirectories(root.resolve("broken"));
        write(directory, "name: broken\ndescription: 没有元数据头\n");

        SkillCatalog catalog = SkillCatalog.scan(List.of(SkillSource.directory(root)));

        assertThat(catalog.find("broken")).isEmpty();
        assertThat(catalog.failed()).isEqualTo(1);
    }

    @Test
    void shouldRejectASkillThatDeclaresTools() throws IOException {
        Path directory = Files.createDirectories(root.resolve("toolish"));
        write(directory, """
                ---
                name: toolish
                description: 想定义工具
                tools: query
                ---
                正文
                """);

        SkillCatalog catalog = SkillCatalog.scan(List.of(SkillSource.directory(root)));

        assertThat(catalog.find("toolish")).isEmpty();
        assertThat(catalog.failed()).isEqualTo(1);
    }

    @Test
    void shouldKeepTheFirstSkillOnSameSourceDuplicate() throws IOException {
        write(Files.createDirectories(root.resolve("a-first")), """
                ---
                name: shared
                description: 先发现
                ---
                先
                """);
        write(Files.createDirectories(root.resolve("b-second")), """
                ---
                name: shared
                description: 后发现
                ---
                后
                """);

        SkillCatalog catalog = SkillCatalog.scan(List.of(SkillSource.directory(root)));

        assertThat(catalog.all()).hasSize(1);
        assertThat(catalog.find("shared")).get().extracting(SkillCatalog.Skill::description)
                .isEqualTo("先发现");
        assertThat(catalog.conflicts()).isEqualTo(1);
    }

    @Test
    void shouldFailOnTheSameSkillFromDifferentSources() throws IOException {
        Path other = Files.createDirectories(root.resolve("other"));
        write(Files.createDirectories(root.resolve("first")), skill("shared", "第一处"));
        write(Files.createDirectories(other.resolve("second")), skill("shared", "第二处"));

        assertThatThrownBy(() -> SkillCatalog.scan(
                List.of(SkillSource.directory(root), SkillSource.directory(other))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("不同技能来源定义了同名技能");
    }

    @Test
    void shouldFailWhenADirectorySourceDoesNotExist() {
        Path missing = root.resolve("missing");

        assertThatThrownBy(() -> SkillCatalog.scan(List.of(SkillSource.directory(missing))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("技能来源不存在");
    }

    @Test
    void shouldScanAClasspathSource() {
        SkillCatalog catalog = SkillCatalog.scan(List.of(SkillSource.classpath("holdfast/skills")));

        assertThat(catalog.find("classpath-skill")).isPresent();
    }

    @Test
    void aPolicyShouldExposeAllowedAndRejectExplicitConflict() {
        SkillPolicy policy = new SkillPolicy(List.of("required"), List.of("allowed"), List.of("manual"));

        assertThat(policy.advertised()).containsExactly("required", "allowed");
        assertThat(policy.authorized("manual")).isTrue();
        assertThat(policy.authorized("unknown")).isFalse();
        assertThatThrownBy(() -> new SkillPolicy(List.of("same"), List.of(), List.of("same")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static String skill(String name, String description) {
        return "---\nname: " + name + "\ndescription: " + description + "\n---\n正文\n";
    }

    private static void write(Path directory, String text) throws IOException {
        Files.writeString(directory.resolve("SKILL.md"), text, StandardCharsets.UTF_8);
    }
}
