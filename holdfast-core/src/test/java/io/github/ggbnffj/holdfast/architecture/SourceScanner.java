package io.github.ggbnffj.holdfast.architecture;

import com.github.javaparser.JavaParser;
import com.github.javaparser.ParseResult;
import com.github.javaparser.ParserConfiguration;
import com.github.javaparser.ast.CompilationUnit;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * 源码扫描：收集仓库里全部 Java 源文件，解析成语法树，并备好掩码视图，供编码规则逐个检查。
 *
 * 职责说明：
 * 遍历除 bom 外各制品的 src/main/java 与 src/test/java。每个文件解析一次，结果是一个 Parsed：
 * 原文、两种掩码、语法树，以及它是否属于生产代码。规则方法只消费 Parsed，不关心文件从哪里来，
 * 所以同一段规则既能扫真实仓库，也能扫测试里现写的代码片段。
 *
 * 约束说明：
 * 按仓库的编译目标，以 Java 17 的语法级别解析。解析失败的文件不算语法树规则，由单独的规则报出来。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class SourceScanner {

    private static final String JAVA_SUFFIX = ".java";
    private static final String MAIN_SOURCES = "src/main/java";
    private static final String TEST_SOURCES = "src/test/java";
    private static final String WINDOWS_SEPARATOR = "\\";
    private static final String UNIX_SEPARATOR = "/";

    private SourceScanner() {
    }

    /**
     * 扫描整个仓库。
     *
     * @param repo 仓库布局
     * @return 全部源文件，按路径排序
     * @throws IOException 读文件失败
     */
    static List<Parsed> scanRepository(RepoLayout repo) throws IOException {
        List<Parsed> sources = new ArrayList<>(512);
        for (String module : RepoLayout.ALL_MODULES) {
            for (String sourceRoot : List.of(MAIN_SOURCES, TEST_SOURCES)) {
                Path directory = repo.module(module).resolve(sourceRoot);
                if (!Files.isDirectory(directory)) {
                    continue;
                }
                try (Stream<Path> files = Files.walk(directory)) {
                    for (Path file : files.filter(path -> path.toString().endsWith(JAVA_SUFFIX)).sorted().toList()) {
                        String relative = repo.root().relativize(file).toString();
                        String label = relative.replace(WINDOWS_SEPARATOR, UNIX_SEPARATOR);
                        sources.add(parse(label, Files.readString(file, StandardCharsets.UTF_8)));
                    }
                }
            }
        }
        return sources;
    }

    /**
     * 解析一段源码。
     *
     * @param label 用来定位的标签，仓库文件用相对路径，代码片段用任意名字
     * @param text  源码原文
     * @return 解析结果；标签里含 src/main/java 的视为生产代码
     */
    static Parsed parse(String label, String text) {
        ParserConfiguration configuration = new ParserConfiguration();
        configuration.setLanguageLevel(ParserConfiguration.LanguageLevel.JAVA_17);
        ParseResult<CompilationUnit> result = new JavaParser(configuration).parse(text);
        CompilationUnit unit = result.isSuccessful() ? result.getResult().orElse(null) : null;
        return new Parsed(label, text, SourceMask.maskLiteralsAndComments(text),
                SourceMask.maskLiteralsAndBlockComments(text), unit, label.contains(MAIN_SOURCES + UNIX_SEPARATOR));
    }
}
