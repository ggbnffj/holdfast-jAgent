package io.github.ggbnffj.holdfast.benchmark;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * 基准结果归档：把一次基准的 JSON 写进模块 target 目录，供 CI 作为构建产物归档。
 *
 * 测试接缝说明：只写文件，不参与门禁判断；门禁由各基准测试自己的断言完成。
 *
 * @author liushuo
 * @date 2026/12/07
 */
final class BenchmarkResults {

    /**
     * 工具类，不允许实例化。
     */
    private BenchmarkResults() {
    }

    /**
     * 写一份基准结果。
     *
     * @param name 文件名后缀，例如 kernel-overhead
     * @param json 结果内容
     */
    static void write(String name, String json) {
        Path target = Path.of("target", "benchmark-" + name + ".json");
        try {
            Files.createDirectories(target.getParent());
            Files.writeString(target, json, StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new IllegalStateException("基准结果无法写入 " + target, exception);
        }
    }
}
