package io.github.ggbnffj.holdfast.springboot;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * starter 的边界：只做装配与配置翻译，不复制执行逻辑，也不在编译期依赖具体适配器。
 *
 * 测试接缝说明：
 * 扫描 starter 的主源码。允许引用内核的运行时装配入口与公开端口；禁止引用编排、治理、恢复等实现包，
 * 也禁止直接 import 存储与模型适配器（适配器只在测试范围出现，运行时由反射装配）。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class StarterBoundaryTest {

    private static final Path MAIN_SOURCES = Path.of("src/main/java");
    private static final List<String> FORBIDDEN_IMPORTS = List.of(
            "io.github.ggbnffj.holdfast.internal.orchestration",
            "io.github.ggbnffj.holdfast.internal.governance",
            "io.github.ggbnffj.holdfast.internal.context",
            "io.github.ggbnffj.holdfast.internal.recovery",
            "io.github.ggbnffj.holdfast.internal.port",
            "io.github.ggbnffj.holdfast.store.",
            "io.github.ggbnffj.holdfast.model.");

    @Test
    void starterShouldOnlyAssemble() throws IOException {
        List<Path> sources = new ArrayList<>();
        try (Stream<Path> paths = Files.walk(MAIN_SOURCES)) {
            paths.filter(path -> path.toString().endsWith(".java")).forEach(sources::add);
        }
        assertThat(sources).isNotEmpty();
        for (Path source : sources) {
            String text = Files.readString(source);
            for (String forbidden : FORBIDDEN_IMPORTS) {
                assertThat(text).as(source.toString()).doesNotContain("import " + forbidden);
            }
        }
    }
}
