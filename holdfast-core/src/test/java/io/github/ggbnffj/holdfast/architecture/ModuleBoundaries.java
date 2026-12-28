package io.github.ggbnffj.holdfast.architecture;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * 制品之间的边界：读反应堆的 POM，检查 README「制品结构」定下的依赖方向。
 *
 * 职责说明：
 * 五条规则：反应堆恰好是一期七个制品；bom 只是版本清单；内核只依赖日志门面；其余制品只依赖内核；
 * 同一个依赖在各制品里声明的版本一致。另有一条针对公开面清单文件本身：登记的每个条目都要能落到实处。
 *
 * 约束说明：
 * 规则以仓库根目录为入参，这样既可以对真实仓库执行，也可以对故意违规的样例仓库执行自检。
 * 判断依据是各 POM 直接声明并沿父子关系继承下来的依赖，不解析仓库里的传递依赖。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class ModuleBoundaries {

    static final String GROUP_ID = "io.github.ggbnffj";
    static final String ROOT_ARTIFACT_ID = "holdfast";
    static final String BOM_ARTIFACT_ID = "holdfast-bom";
    static final String CORE_ARTIFACT_ID = RepoLayout.CORE_MODULE;
    static final String STARTER_ARTIFACT_ID = "holdfast-spring-boot-starter";
    static final String LOGGING_FACADE = "org.slf4j:slf4j-api";
    static final String TEST_JAR_CLASSIFIER = "tests";

    /** 除 bom 自身外，由 bom 管理版本的七个制品。 */
    static final List<String> CODE_MODULES = List.of(
            "holdfast-core",
            "holdfast-spring-boot-starter",
            "holdfast-store-jdbc",
            "holdfast-store-redis",
            "holdfast-model-openai",
            "holdfast-web",
            "holdfast-metrics");

    private static final String TEST_SCOPE = "test";
    private static final String JAR = "jar";
    private static final String POM_FILE = "pom.xml";
    private static final String SOURCE_DIRECTORY = "src";
    private static final String MAIN_SOURCES = "src/main/java";
    private static final char DOT = '.';
    private static final int EXPECTED_MODULE_COUNT = 8;
    private static final Pattern TYPE_NAME = Pattern
            .compile("[A-Za-z_$][\\w$]*(?:\\.[A-Za-z_$][\\w$]*)+");
    /** 配置键：小写加点分；映射型条目的键名一段可以写成星号，例如 holdfast.models.*.temperature。 */
    private static final Pattern PROPERTY_KEY = Pattern
            .compile("(?:[a-z0-9]+|\\*)(?:-[a-z0-9]+)*(?:\\.(?:[a-z0-9]+|\\*)(?:-[a-z0-9]+)*)+");
    private static final Pattern PATH_VALUE = Pattern.compile("(?:GET|POST|PUT|DELETE|PATCH) /\\S+");
    private static final Pattern ENTRY_NAME = Pattern.compile("[a-z]+(?:-[a-z]+)*(?:\\.[a-z]+(?:-[a-z]+)*)+");

    private ModuleBoundaries() {
    }

    /**
     * 对一个仓库执行全部规则。
     *
     * @param root 仓库根目录
     * @param list 公开面清单
     * @return 全部违规，为空表示通过
     */
    static List<String> all(Path root, PublicSurfaceList list) {
        List<String> violations = new ArrayList<>(32);
        violations.addAll(reactorShape(root));
        violations.addAll(bomIsVersionListOnly(root));
        violations.addAll(coreOnlyDependsOnTheLoggingFacade(root));
        violations.addAll(otherModulesOnlyDependOnCore(root));
        violations.addAll(dependencyVersionsAreConsistent(root));
        violations.addAll(listEntriesResolve(root, list));
        return violations;
    }

    /**
     * 反应堆恰好是一期七个制品，每个制品的父 POM 都是根 POM。
     *
     * @param root 仓库根目录
     * @return 违规列表
     */
    static List<String> reactorShape(Path root) {
        List<String> violations = new ArrayList<>();
        Path rootPom = root.resolve(POM_FILE);
        if (!Files.isRegularFile(rootPom)) {
            return List.of("根目录缺少 pom.xml：" + root);
        }
        ReactorPoms.Pom aggregator = ReactorPoms.read(rootPom);
        String rootCoordinates = GROUP_ID + ":" + ROOT_ARTIFACT_ID;
        expect(violations, GROUP_ID.equals(aggregator.groupId()) && ROOT_ARTIFACT_ID.equals(aggregator.artifactId()),
                "根 POM 的坐标必须是 " + rootCoordinates + "，实际是 " + aggregator.coordinates());
        expect(violations, aggregator.isPomPackaging(), "根 POM 的打包方式必须是 pom");
        List<String> modules = aggregator.modules();
        expect(violations, modules.size() == EXPECTED_MODULE_COUNT
                && new HashSet<>(modules).equals(new HashSet<>(RepoLayout.ALL_MODULES)),
                "根 POM 聚合的模块必须恰好是当前反应堆的八个制品 " + RepoLayout.ALL_MODULES + "，实际是 " + modules);
        Path normalizedRootPom = rootPom.toAbsolutePath().normalize();
        for (String module : RepoLayout.ALL_MODULES) {
            Path modulePom = root.resolve(module).resolve(POM_FILE);
            if (!Files.isRegularFile(modulePom)) {
                violations.add("制品 " + module + " 缺少 pom.xml");
                continue;
            }
            ReactorPoms.Pom pom = ReactorPoms.read(modulePom);
            boolean namedAfterDirectory = module.equals(pom.artifactId());
            boolean childOfRoot = pom.parent() != null && pom.parent().file().equals(normalizedRootPom);
            expect(violations, namedAfterDirectory && childOfRoot,
                    "制品 " + module + " 的 artifactId 必须与目录名相同，父 POM 必须是根 POM，实际坐标是 "
                            + pom.coordinates());
        }
        return violations;
    }

    /**
     * bom 只是版本清单：不含任何代码与依赖，管理的恰好是 holdfast 自己的六个制品。
     *
     * @param root 仓库根目录
     * @return 违规列表
     */
    static List<String> bomIsVersionListOnly(Path root) {
        List<String> violations = new ArrayList<>();
        Path bomDirectory = root.resolve(BOM_ARTIFACT_ID);
        ReactorPoms.Pom bom = ReactorPoms.read(bomDirectory.resolve(POM_FILE));
        expect(violations, bom.isPomPackaging(), "holdfast-bom 的打包方式必须是 pom");
        expect(violations, !Files.exists(bomDirectory.resolve(SOURCE_DIRECTORY)),
                "holdfast-bom 不得含任何代码与资源，发现了 src 目录");
        List<ReactorPoms.Dependency> dependencies = ReactorPoms.effectiveDependencies(bom);
        expect(violations, dependencies.isEmpty(), "holdfast-bom 不得声明依赖，发现：" + dependencies);
        Set<String> managed = new HashSet<>(16);
        List<String> foreign = new ArrayList<>();
        List<String> wrongVersion = new ArrayList<>();
        for (ReactorPoms.Dependency dependency : ReactorPoms.effectiveManagedDependencies(bom)) {
            boolean own = GROUP_ID.equals(dependency.groupId()) && CODE_MODULES.contains(dependency.artifactId());
            if (!own) {
                foreign.add(dependency.toString());
                continue;
            }
            managed.add(dependency.artifactId());
            if (!bom.version().equals(dependency.version())) {
                wrongVersion.add(dependency.toString());
            }
        }
        expect(violations, foreign.isEmpty(),
                "holdfast-bom 只能管理 holdfast 自己的七个制品，否则会把第三方版本强加给宿主，发现：" + foreign);
        expect(violations, wrongVersion.isEmpty(), "holdfast-bom 管理的版本必须与自身一致，发现：" + wrongVersion);
        expect(violations, managed.equals(new HashSet<>(CODE_MODULES)),
                "holdfast-bom 必须管理除自身外的七个制品 " + CODE_MODULES + "，实际是 " + managed);
        return violations;
    }

    /**
     * 内核的非测试依赖只有日志门面。
     *
     * @param root 仓库根目录
     * @return 违规列表
     */
    static List<String> coreOnlyDependsOnTheLoggingFacade(Path root) {
        List<String> violations = new ArrayList<>();
        Path corePom = root.resolve(CORE_ARTIFACT_ID).resolve(POM_FILE);
        for (ReactorPoms.Dependency dependency : ReactorPoms.effectiveDependencies(ReactorPoms.read(corePom))) {
            if (TEST_SCOPE.equals(dependency.scope())) {
                continue;
            }
            boolean facade = LOGGING_FACADE.equals(dependency.coordinates())
                    && JAR.equals(dependency.type()) && dependency.classifier().isEmpty();
            expect(violations, facade, "holdfast-core 的非测试依赖只能是日志门面 " + LOGGING_FACADE
                    + "，内核一旦依赖 Spring、JSON 库、JDBC、HTTP 客户端等就不再是零依赖，发现：" + dependency);
        }
        return violations;
    }

    /**
     * 除内核与 bom 外的制品只依赖内核，测试范围还可以依赖内核的测试包；适配器彼此不依赖。
     *
     * @param root 仓库根目录
     * @return 违规列表
     */
    static List<String> otherModulesOnlyDependOnCore(Path root) {
        List<String> violations = new ArrayList<>();
        for (String module : CODE_MODULES) {
            if (CORE_ARTIFACT_ID.equals(module)) {
                continue;
            }
            Path modulePom = root.resolve(module).resolve(POM_FILE);
            if (!Files.isRegularFile(modulePom)) {
                continue;
            }
            for (ReactorPoms.Dependency dependency : ReactorPoms.effectiveDependencies(ReactorPoms.read(modulePom))) {
                if (!GROUP_ID.equals(dependency.groupId())) {
                    continue;
                }
                boolean isCore = CORE_ARTIFACT_ID.equals(dependency.artifactId()) && JAR.equals(dependency.type());
                boolean coreJar = isCore && dependency.classifier().isEmpty() && !TEST_SCOPE.equals(dependency.scope());
                boolean coreTests = isCore && TEST_JAR_CLASSIFIER.equals(dependency.classifier())
                        && TEST_SCOPE.equals(dependency.scope());
                boolean starterTestIntegration = STARTER_ARTIFACT_ID.equals(module)
                        && TEST_SCOPE.equals(dependency.scope()) && JAR.equals(dependency.type());
                expect(violations, coreJar || coreTests || starterTestIntegration, "制品 " + module
                        + " 只能依赖 holdfast-core（测试范围还可以依赖它的测试包；starter 的测试范围可以引入"
                        + "其他制品做端到端装配验证），适配器彼此不依赖，发现：" + dependency);
            }
        }
        return violations;
    }

    /**
     * 同一个依赖在各制品里声明的版本必须一致。
     *
     * @param root 仓库根目录
     * @return 违规列表
     */
    static List<String> dependencyVersionsAreConsistent(Path root) {
        Map<String, Set<String>> declaredVersions = new TreeMap<>();
        for (String module : RepoLayout.ALL_MODULES) {
            Path modulePom = root.resolve(module).resolve(POM_FILE);
            if (!Files.isRegularFile(modulePom)) {
                continue;
            }
            for (ReactorPoms.Dependency dependency : ReactorPoms.read(modulePom).dependencies()) {
                if (!dependency.version().isEmpty()) {
                    declaredVersions.computeIfAbsent(dependency.managementKey(), key -> new HashSet<>(4))
                            .add(dependency.version());
                }
            }
        }
        List<String> violations = new ArrayList<>();
        for (Map.Entry<String, Set<String>> entry : declaredVersions.entrySet()) {
            if (entry.getValue().size() > 1) {
                violations.add("同一个依赖在不同制品里声明的版本不一致：" + entry.getKey() + " 出现了 " + entry.getValue());
            }
        }
        return violations;
    }

    /**
     * 公开面清单里的每个条目都要能落到实处。
     *
     * @param root 仓库根目录
     * @param list 公开面清单
     * @return 违规列表
     */
    static List<String> listEntriesResolve(Path root, PublicSurfaceList list) {
        List<String> violations = new ArrayList<>();
        Set<String> seen = new HashSet<>(64);
        Map<String, Path> typeSources = new HashMap<>(64);
        for (PublicSurfaceList.Entry entry : list.entries()) {
            String item = entry.kind().keyword() + " " + entry.value();
            expect(violations, seen.add(item), "公开面清单有重复条目：第 " + entry.line() + " 行");
            switch (entry.kind()) {
                case CLASS -> {
                    expect(violations, TYPE_NAME.matcher(entry.value()).matches(),
                            "公开面清单登记的类型不是合法的完全限定名：" + entry);
                    expect(violations, !entry.value().contains(PublicSurfaceScan.INTERNAL_SEGMENT),
                            "internal 包里的类型不属于公开面，不应登记：" + entry);
                    typeSources.put(entry.value(), Path.of(entry.value().replace(DOT, '/') + ".java"));
                }
                case PROPERTY -> expect(violations, PROPERTY_KEY.matcher(entry.value()).matches(),
                        "公开面清单登记的配置属性键应为小写加点分的形式：" + entry);
                case PATH -> expect(violations, PATH_VALUE.matcher(entry.value()).matches(),
                        "公开面清单登记的端点应写作「方法 路径」：" + entry);
                case ENTRY -> expect(violations, ENTRY_NAME.matcher(entry.value()).matches(),
                        "公开面清单登记的条目类型应为小写加点分的形式：" + entry);
                default -> throw new IllegalStateException("未处理的类别：" + entry.kind());
            }
        }
        for (Map.Entry<String, Path> entry : typeSources.entrySet()) {
            List<String> owners = new ArrayList<>(2);
            for (String module : CODE_MODULES) {
                if (Files.isRegularFile(root.resolve(module).resolve(MAIN_SOURCES).resolve(entry.getValue()))) {
                    owners.add(module);
                }
            }
            expect(violations, owners.size() == 1, "公开面清单登记的类型 " + entry.getKey()
                    + " 必须恰有一个制品提供源文件，实际是 " + owners + "。登记了不存在的类型，或者把它移进了别的包。");
        }
        return violations;
    }

    private static void expect(List<String> violations, boolean condition, String message) {
        if (!condition) {
            violations.add(message);
        }
    }
}
