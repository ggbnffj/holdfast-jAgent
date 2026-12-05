package io.github.ggbnffj.holdfast.architecture;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 公开面扫描的自检：证明扫描找得出没有登记的类型，也不会在扫错目录时空转通过。
 *
 * 测试接缝说明：
 * 在临时目录里按编译产物的目录结构摆出几个空的 class 文件。扫描只看文件名，不需要真实的字节码。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class PublicSurfaceScanTest {

    private static final String CLASSES = "target/classes";
    private static final String ROOT_PACKAGE = "com.example.api";

    @TempDir
    Path directory;

    @Test
    void shouldReportTopLevelTypesThatAreNotListed() throws IOException {
        Path classes = directory.resolve(CLASSES);
        touch(classes, "com/example/api/package-info.class");
        touch(classes, "com/example/api/Session.class");
        touch(classes, "com/example/api/Session$Nested.class");
        touch(classes, "com/example/api/BusyPolicy.class");
        touch(classes, "com/example/api/internal/Hidden.class");
        touch(classes, "com/example/api/sub/internal/Entry.class");
        touch(classes, "com/example/api/sub/Entry.class");

        PublicSurfaceScan.Result result =
                PublicSurfaceScan.scan(classes, ROOT_PACKAGE, Set.of("com.example.api.BusyPolicy"));

        assertThat(result.anchorFound()).isTrue();
        assertThat(result.unlisted()).containsExactly("com.example.api.Session", "com.example.api.sub.Entry");
    }

    @Test
    void shouldNotTrustAScanThatMissedTheRootPackage() throws IOException {
        Path classes = directory.resolve(CLASSES);
        touch(classes, "com/example/api/Session.class");

        PublicSurfaceScan.Result result = PublicSurfaceScan.scan(classes, ROOT_PACKAGE, Set.of());

        assertThat(result.anchorFound()).isFalse();
    }

    @Test
    void shouldRejectAMissingClassesDirectory() {
        Path missing = directory.resolve("nowhere");

        assertThatThrownBy(() -> PublicSurfaceScan.scan(missing, ROOT_PACKAGE, Set.of()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("找不到编译产物目录");
    }

    private void touch(Path classes, String relativeName) throws IOException {
        Path file = classes.resolve(relativeName);
        Files.createDirectories(file.getParent());
        Files.createFile(file);
    }
}
