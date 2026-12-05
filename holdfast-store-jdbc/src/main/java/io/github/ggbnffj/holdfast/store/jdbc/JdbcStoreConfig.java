package io.github.ggbnffj.holdfast.store.jdbc;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * JDBC 存储的配置：表前缀与模式自动升级开关。
 *
 * 职责说明：
 * 表前缀把内核的表融入宿主已有的命名约定，默认 agent，建出来就是 agent_session、agent_run 这样的名字。
 * 自动升级默认关闭，表结构变更由 DBA 掌握；开启后启动时按版本依次执行缺失的脚本。
 *
 * 约束说明：
 * 表前缀直接参与拼 SQL，所以只允许小写字母开头、只含小写字母数字与下划线，长度不超过 30。
 *
 * @param tablePrefix 表前缀
 * @param autoUpgrade 是否在启动时自动执行缺失的模式脚本
 * @author liushuo
 * @date 2026/12/05
 */
public record JdbcStoreConfig(String tablePrefix, boolean autoUpgrade) {

    /** 默认表前缀。 */
    public static final String DEFAULT_TABLE_PREFIX = "agent";

    /** 表前缀的合法形式。 */
    private static final Pattern VALID_PREFIX = Pattern.compile("[a-z][a-z0-9_]{0,29}");

    /** 表前缀不合法时报告的原因。 */
    private static final String PREFIX_INVALID = "表前缀必须是小写字母开头、只含小写字母数字与下划线，长度不超过 30";

    /**
     * 校验表前缀合法。
     */
    public JdbcStoreConfig {
        Objects.requireNonNull(tablePrefix, PREFIX_INVALID);
        if (!VALID_PREFIX.matcher(tablePrefix).matches()) {
            throw new IllegalArgumentException(PREFIX_INVALID);
        }
    }

    /**
     * 默认配置：前缀 agent，不自动升级。
     *
     * @return 默认配置
     */
    public static JdbcStoreConfig defaults() {
        return new JdbcStoreConfig(DEFAULT_TABLE_PREFIX, false);
    }
}
