package io.github.ggbnffj.holdfast.architecture;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 公开面边界测试的基类：每个制品继承一份，守住「清单之外的类型不得出现在公开包」。
 *
 * 职责说明：
 * 扫描本制品的编译产物，凡是完全限定名里不含 internal 片段的顶层类型，都必须登记在公开面清单里。
 * 新增公开类型而忘记登记时，这里失败并指出是哪一个类型。
 *
 * 约束说明：
 * 只检查本制品自己的编译产物。继承方给出制品标识与根包；根包下必须有 package-info，它是扫描的锚点。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public abstract class AbstractPublicSurfaceTest {

    private static final String LIST_PATH = "holdfast-core/src/test/resources/" + PublicSurfaceList.LOCATION;

    /**
     * 本制品的标识，同时是目录名。
     *
     * @return 制品标识
     */
    protected abstract String moduleArtifactId();

    /**
     * 本制品的根包。
     *
     * @return 根包名
     */
    protected abstract String rootPackage();

    /**
     * 扫描必须落到本制品的编译产物上，以根包的 package-info 为锚点。
     *
     * @throws IOException 遍历编译产物失败
     */
    @Test
    void rootPackageShouldAnchorTheScan() throws IOException {
        PublicSurfaceScan.Result result = scan();
        assertTrue(result.anchorFound(), () -> "扫描没有落到本制品的编译产物上：在 " + classesDirectory()
                + " 下找不到根包 " + rootPackage() + " 的 package-info。请先编译，或从 Maven 运行测试。");
    }

    /**
     * 公开包里的每个顶层类型都必须登记在公开面清单里。
     *
     * @throws IOException 遍历编译产物失败
     */
    @Test
    void everyTypeOutsideInternalPackagesShouldBeListed() throws IOException {
        PublicSurfaceScan.Result result = scan();
        assertTrue(result.anchorFound(), () -> "扫描没有落到本制品的编译产物上，找不到根包 " + rootPackage()
                + " 的 package-info，结果不可信。");
        assertTrue(result.unlisted().isEmpty(), () -> "公开包里出现了没有登记进公开面清单的类型：\n"
                + String.join("\n", result.unlisted())
                + "\n请把它们登记进 " + LIST_PATH + "，或者移进 internal 包。");
    }

    /**
     * 公开签名必须与冻结的二期基线兼容：冻结基线里的签名不能删除或改写，新增签名必须登记为兼容增量。
     *
     * 测试接缝说明：基线文件在仓库根的 compatibility/baseline/signatures 下，按制品分文件；
     * 显式传入 -Dholdfast.compat.write=true 时写出当前签名作为新的基线。
     *
     * @throws IOException 遍历编译产物失败
     */
    @Test
    void publicSignaturesShouldMatchTheFrozenBaseline() throws IOException {
        List<String> current = SignatureSnapshot.capture(classesDirectory(), rootPackage());
        Path baseline = ContractFiles.baselineDir().resolve("signatures").resolve(moduleArtifactId() + ".txt");
        Path increments = ContractFiles.incrementFile("signatures/" + moduleArtifactId() + ".txt");
        if (ContractFiles.writeRequested()) {
            ContractFiles.write(baseline, current);
            return;
        }
        assertTrue(Files.isRegularFile(baseline), () -> "缺少冻结的二期公开签名基线：compatibility/baseline/signatures/"
                + moduleArtifactId() + ".txt");
        ContractFiles.Comparison comparison = ContractFiles.compare(ContractFiles.lines(baseline), current,
                ContractFiles.lines(increments));
        assertTrue(comparison.compatible(), () -> "公开签名与冻结的二期基线不兼容（模块 " + moduleArtifactId()
                + "）：\n" + comparison.describe());
    }

    private PublicSurfaceScan.Result scan() throws IOException {
        Set<String> listed = PublicSurfaceList.load().classNames();
        return PublicSurfaceScan.scan(classesDirectory(), rootPackage(), listed);
    }

    private Path classesDirectory() {
        return RepoLayout.detect().module(moduleArtifactId()).resolve("target/classes");
    }
}
