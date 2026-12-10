package io.github.ggbnffj.holdfast.architecture;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 制品边界规则的样例仓库：在临时目录里摆出一个最小的反应堆，供 ModuleBoundariesTest 做自检。
 *
 * 职责说明：
 * 先生成一个完全合规的反应堆，再由测试按需注入某一种违规，例如给内核加一条第三方依赖、
 * 让一个适配器依赖另一个适配器、往 bom 里放源文件。规则方法的入参是仓库根目录，所以样例仓库可以直接喂给它们。
 *
 * 约束说明：
 * 样例里的 POM 只保留规则会用到的字段，不是可构建的工程。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class ReactorFixture {

    static final String VERSION = "0.1.0-SNAPSHOT";
    static final String BOM = ModuleBoundaries.BOM_ARTIFACT_ID;
    static final String CORE = ModuleBoundaries.CORE_ARTIFACT_ID;
    static final String STARTER = "holdfast-spring-boot-starter";
    static final String STORE = "holdfast-store-jdbc";
    static final String REDIS = "holdfast-store-redis";
    static final String MODEL = "holdfast-model-openai";
    static final String WEB = "holdfast-web";
    static final String METRICS = "holdfast-metrics";

    private static final String POM_FILE = "pom.xml";
    private static final String INDENT = "    ";
    private static final Pattern DEPENDENCIES_BLOCK = Pattern
            .compile("<dependencies>.*?</dependencies>", Pattern.DOTALL);
    private static final String GROUP = ModuleBoundaries.GROUP_ID;

    private static final String ROOT_TEMPLATE = """
            <?xml version="1.0" encoding="UTF-8"?>
            <project>
              <modelVersion>4.0.0</modelVersion>
              <groupId>io.github.ggbnffj</groupId>
              <artifactId>holdfast</artifactId>
              <version>%s</version>
              <packaging>pom</packaging>
              <properties>
                <slf4j.version>2.0.13</slf4j.version>
              </properties>
              <modules>
            %s
              </modules>
              <dependencyManagement>
                <dependencies>
            %s
                </dependencies>
              </dependencyManagement>
            </project>
            """;

    private static final String MODULE_TEMPLATE = """
            <?xml version="1.0" encoding="UTF-8"?>
            <project>
              <modelVersion>4.0.0</modelVersion>
              <parent>
                <groupId>io.github.ggbnffj</groupId>
                <artifactId>holdfast</artifactId>
                <version>%s</version>
              </parent>
              <artifactId>%s</artifactId>
            %s</project>
            """;

    private static final String DEPENDENCY_TEMPLATE = """
                <dependency>
                  <groupId>%s</groupId>
                  <artifactId>%s</artifactId>
                  <version>%s</version>
                </dependency>""";

    private static final String CORE_TESTS = """
                <dependency>
                  <groupId>io.github.ggbnffj</groupId>
                  <artifactId>holdfast-core</artifactId>
                  <version>${project.version}</version>
                  <classifier>tests</classifier>
                  <scope>test</scope>
                </dependency>""";

    private ReactorFixture() {
    }

    /**
     * 写出一个完全合规的样例仓库。
     *
     * @param root 临时目录，作为仓库根目录
     * @return 仓库根目录
     * @throws IOException 写文件失败
     */
    static Path compliant(Path root) throws IOException {
        String modules = RepoLayout.ALL_MODULES.stream()
                .map(module -> INDENT.repeat(2) + "<module>" + module + "</module>")
                .collect(Collectors.joining("\n"));
        String managed = ModuleBoundaries.CODE_MODULES.stream()
                .map(module -> dependency(GROUP, module, "${project.version}"))
                .collect(Collectors.joining("\n"));
        write(root.resolve(POM_FILE), ROOT_TEMPLATE.formatted(VERSION, modules, managed));
        writeModule(root, BOM, List.of(), "  <packaging>pom</packaging>");
        writeModule(root, CORE, List.of(dependency("org.slf4j", "slf4j-api", "${slf4j.version}")), "");
        for (String adapter : List.of(STARTER, STORE, REDIS, MODEL, WEB, METRICS)) {
            writeModule(root, adapter, List.of(dependency(GROUP, CORE, "${project.version}"), CORE_TESTS), "");
        }
        return root;
    }

    /**
     * 替换某个制品的全部依赖声明。
     *
     * @param root          仓库根目录
     * @param artifactId    制品标识
     * @param dependencyXml 依赖的 XML 片段，每条一个
     * @throws IOException 写文件失败
     */
    static void setDependencies(Path root, String artifactId, String... dependencyXml) throws IOException {
        String block = "  <dependencies>\n" + String.join("\n", dependencyXml) + "\n  </dependencies>";
        Path pom = root.resolve(artifactId).resolve(POM_FILE);
        String text = Files.readString(pom, StandardCharsets.UTF_8);
        String rewritten = DEPENDENCIES_BLOCK.matcher(text).find()
                ? DEPENDENCIES_BLOCK.matcher(text).replaceFirst(Matcher.quoteReplacement(block))
                : text.replace("</project>", block + "\n</project>");
        write(pom, rewritten);
    }

    /**
     * 给某个制品增加一段依赖管理。
     *
     * @param root          仓库根目录
     * @param artifactId    制品标识
     * @param dependencyXml 被管理的依赖的 XML 片段
     * @throws IOException 写文件失败
     */
    static void manage(Path root, String artifactId, String dependencyXml) throws IOException {
        String block = "  <dependencyManagement>\n    <dependencies>\n" + dependencyXml + "\n    </dependencies>\n"
                + "  </dependencyManagement>";
        Path pom = root.resolve(artifactId).resolve(POM_FILE);
        write(pom, Files.readString(pom, StandardCharsets.UTF_8).replace("</project>", block + "\n</project>"));
    }

    /**
     * 在某个制品里放一个源文件，内容无所谓。
     *
     * @param root               仓库根目录
     * @param artifactId         制品标识
     * @param relativeSourcePath 相对制品目录的源文件路径
     * @throws IOException 写文件失败
     */
    static void addSource(Path root, String artifactId, String relativeSourcePath) throws IOException {
        write(root.resolve(artifactId).resolve(relativeSourcePath), "class Any {\n}\n");
    }

    /**
     * 一条普通依赖的 XML 片段。
     *
     * @param groupId    组标识
     * @param artifactId 制品标识
     * @param version    版本
     * @return XML 片段
     */
    static String dependency(String groupId, String artifactId, String version) {
        return DEPENDENCY_TEMPLATE.formatted(groupId, artifactId, version);
    }

    private static void writeModule(Path root, String artifactId, List<String> dependencyXml, String extra)
            throws IOException {
        String dependencies = dependencyXml.isEmpty() ? "" : "  <dependencies>\n" + String.join("\n", dependencyXml)
                + "\n  </dependencies>";
        String body = String.join("\n", dependencies, extra).strip();
        write(root.resolve(artifactId).resolve(POM_FILE), MODULE_TEMPLATE.formatted(VERSION, artifactId, body));
    }

    private static void write(Path file, String text) throws IOException {
        Files.createDirectories(file.getParent());
        Files.writeString(file, text, StandardCharsets.UTF_8);
    }
}
