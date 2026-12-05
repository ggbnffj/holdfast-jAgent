package io.github.ggbnffj.holdfast.architecture;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

/**
 * 公开面扫描：在一个制品的编译产物里找出没有登记进公开面清单的类型。
 *
 * 职责说明：
 * 按文件名遍历编译产物目录，把每个顶层类型还原成完全限定名。完全限定名里不含 internal 包名片段的类型属于公开面，
 * 必须出现在清单里。
 *
 * 约束说明：
 * 扫描以根包的 package-info 为锚点：找不到锚点说明没有落到正确的目录上，此时结果不可信，由调用方判为失败。
 * 嵌套类型随它的顶层类型一起登记，不单独检查。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class PublicSurfaceScan {

    /** 内部包的包名片段。完全限定名里含有它的类型不算公开面。 */
    static final String INTERNAL_SEGMENT = ".internal.";

    private static final String CLASS_SUFFIX = ".class";
    private static final String PACKAGE_INFO = "package-info" + CLASS_SUFFIX;
    private static final String MODULE_INFO = "module-info" + CLASS_SUFFIX;
    private static final char NESTED_TYPE_MARKER = '$';
    private static final char WINDOWS_SEPARATOR = '\\';

    private PublicSurfaceScan() {
    }

    /**
     * 扫描一个制品的编译产物。
     *
     * @param classesDirectory target/classes 目录
     * @param rootPackage      该制品的根包
     * @param listed           已登记的公开类型
     * @return 锚点是否找到，以及没有登记的公开类型
     * @throws IOException 遍历目录失败
     */
    static Result scan(Path classesDirectory, String rootPackage, Set<String> listed) throws IOException {
        if (!Files.isDirectory(classesDirectory)) {
            throw new IllegalStateException("找不到编译产物目录 " + classesDirectory + "，请先编译，或从 Maven 运行测试。");
        }
        Path anchor = classesDirectory.resolve(rootPackage.replace('.', '/') + "/" + PACKAGE_INFO);
        List<Path> classFiles = new ArrayList<>(256);
        try (Stream<Path> files = Files.walk(classesDirectory)) {
            files.filter(path -> path.toString().endsWith(CLASS_SUFFIX))
                    .filter(PublicSurfaceScan::isTopLevelType)
                    .sorted()
                    .forEach(classFiles::add);
        }
        List<String> unlisted = new ArrayList<>();
        for (Path classFile : classFiles) {
            String name = classesDirectory.relativize(classFile).toString().replace(WINDOWS_SEPARATOR, '.');
            String qualifiedName = name.substring(0, name.length() - CLASS_SUFFIX.length());
            if (!qualifiedName.contains(INTERNAL_SEGMENT) && !listed.contains(qualifiedName)) {
                unlisted.add(qualifiedName);
            }
        }
        return new Result(Files.isRegularFile(anchor), List.copyOf(unlisted));
    }

    private static boolean isTopLevelType(Path classFile) {
        String fileName = classFile.getFileName().toString();
        boolean descriptor = fileName.equals(PACKAGE_INFO) || fileName.equals(MODULE_INFO)
                || fileName.indexOf(NESTED_TYPE_MARKER) >= 0;
        return !descriptor;
    }

    /**
     * 扫描结果。
     *
     * @param anchorFound 是否在编译产物里找到了根包的 package-info
     * @param unlisted    没有登记进公开面清单的公开类型
     */
    record Result(boolean anchorFound, List<String> unlisted) {
    }
}
