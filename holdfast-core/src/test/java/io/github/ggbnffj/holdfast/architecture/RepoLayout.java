package io.github.ggbnffj.holdfast.architecture;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * 反应堆目录布局：定位仓库根目录与各制品的目录。
 *
 * 职责说明：
 * 架构边界测试要读根 POM、各制品的 POM 与源码。这里负责在两种运行方式下都找到反应堆根目录：
 * 经 Maven 运行时从系统属性 basedir 指向的模块目录出发，经集成开发环境直接运行时从当前工作目录出发，
 * 逐级向上，直到找到同时含有根 POM 与内核制品目录的那一层。
 *
 * 约束说明：
 * 制品目录名与制品标识相同，这是仓库的固定约定，各制品按目录名定位。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class RepoLayout {

    /** 内核制品的目录名，用来辨认反应堆根目录。 */
    public static final String CORE_MODULE = "holdfast-core";

    /** 一期七个制品与二期新增的 Redis 适配器，共八个制品，顺序与根 POM 的模块顺序一致。 */
    public static final List<String> ALL_MODULES = List.of(
            "holdfast-bom",
            "holdfast-core",
            "holdfast-spring-boot-starter",
            "holdfast-store-jdbc",
            "holdfast-store-redis",
            "holdfast-model-openai",
            "holdfast-web",
            "holdfast-metrics");

    private final Path root;

    private RepoLayout(Path root) {
        this.root = root;
    }

    /**
     * 定位反应堆根目录。
     *
     * @return 以仓库根目录为准的目录布局
     * @throws IllegalStateException 从出发目录逐级向上都找不到根目录
     */
    public static RepoLayout detect() {
        Path start = startingDirectory().toAbsolutePath().normalize();
        Path cursor = start;
        while (cursor != null) {
            if (isReactorRoot(cursor)) {
                return new RepoLayout(cursor);
            }
            cursor = cursor.getParent();
        }
        throw new IllegalStateException("找不到反应堆根目录：从 " + start + " 逐级向上，没有找到同时含有根 POM 与 "
                + CORE_MODULE + " 目录的那一层。请从 Maven 运行，或在仓库内的模块目录下运行。");
    }

    /**
     * 仓库根目录。
     *
     * @return 含有根 POM 的目录
     */
    public Path root() {
        return root;
    }

    /**
     * 某个制品的目录。
     *
     * @param artifactId 制品标识，同时是目录名
     * @return 该制品在仓库里的目录
     */
    public Path module(String artifactId) {
        return root.resolve(artifactId);
    }

    private static Path startingDirectory() {
        String basedir = System.getProperty("basedir");
        boolean fromMaven = basedir != null && !basedir.isBlank();
        return fromMaven ? Path.of(basedir) : Path.of(System.getProperty("user.dir"));
    }

    private static boolean isReactorRoot(Path directory) {
        return Files.isRegularFile(directory.resolve("pom.xml"))
                && Files.isDirectory(directory.resolve(CORE_MODULE));
    }
}
