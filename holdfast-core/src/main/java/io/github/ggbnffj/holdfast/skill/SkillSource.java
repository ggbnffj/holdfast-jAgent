package io.github.ggbnffj.holdfast.skill;

import java.nio.file.Path;
import java.util.Objects;

/**
 * 技能来源：宿主置备技能目录的位置，只支持文件系统目录与 classpath。
 *
 * 职责说明：
 * 内核在启动时扫描这些来源，不支持运行时安装。目录来源下每个技能是一个子目录加一份描述文件；
 * classpath 来源按同样的目录结构扫描。
 *
 * 约束说明：
 * 位置必填且非空白。属于公开面；技能目录的内部结构与解析规则不公开。
 *
 * @param location  目录路径或 classpath 前缀
 * @param classpath 是否从 classpath 读取
 * @author liushuo
 * @date 2026/12/09
 */
public record SkillSource(String location, boolean classpath) {

    /** 位置缺失或为空白时报告的原因。 */
    private static final String LOCATION_REQUIRED = "技能来源位置不能为空白";

    /**
     * 校验位置存在且非空白。
     */
    public SkillSource {
        Objects.requireNonNull(location, LOCATION_REQUIRED);
        if (location.isBlank()) {
            throw new IllegalArgumentException(LOCATION_REQUIRED);
        }
    }

    /**
     * 文件系统目录来源。
     *
     * @param directory 目录
     * @return 技能来源
     */
    public static SkillSource directory(Path directory) {
        Objects.requireNonNull(directory, "技能目录不能为空");
        return new SkillSource(directory.toAbsolutePath().normalize().toString(), false);
    }

    /**
     * classpath 目录来源，前缀不带前导斜杠。
     *
     * @param prefix classpath 前缀
     * @return 技能来源
     */
    public static SkillSource classpath(String prefix) {
        Objects.requireNonNull(prefix, "classpath 前缀不能为空");
        String normalized = prefix.startsWith("/") ? prefix.substring(1) : prefix;
        return new SkillSource(normalized, true);
    }
}
