package io.github.ggbnffj.holdfast.web;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * web 制品的边界：只依赖 core 的公开面，不直接依赖核心内部实现。
 *
 * 测试接缝说明：
 * 扫描本制品的主源码，禁止 import 核心的 internal 包。二期端点经管理类操作门面进入内核，
 * 域服务、调度与存储适配都留在核心内部。
 *
 * @author liushuo
 * @date 2026/12/08
 */
class WebModuleBoundaryTest {

    /** 主源码目录。 */
    private static final Path MAIN_SOURCES = Path.of("src/main/java");

    /** 核心内部包的导入前缀。 */
    private static final String CORE_INTERNAL = "import io.github.ggbnffj.holdfast.internal";

    @Test
    void webShouldOnlyDependOnTheCorePublicSurface() throws IOException {
        List<Path> sources = new ArrayList<>();
        try (Stream<Path> paths = Files.walk(MAIN_SOURCES)) {
            paths.filter(path -> path.toString().endsWith(".java")).forEach(sources::add);
        }
        assertThat(sources).isNotEmpty();
        for (Path source : sources) {
            assertThat(Files.readString(source)).as(source.toString()).doesNotContain(CORE_INTERNAL);
        }
    }
}
