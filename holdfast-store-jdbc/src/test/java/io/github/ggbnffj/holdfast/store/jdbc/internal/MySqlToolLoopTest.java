package io.github.ggbnffj.holdfast.store.jdbc.internal;

/**
 * 只读工具回路契约在 MySQL 上的运行。
 *
 * 测试接缝说明：
 * 连接地址由 -Dholdfast.test.mysql.url 提供，未配置时跳过。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class MySqlToolLoopTest extends AbstractJdbcToolLoopTest {

    @Override
    protected String propertyPrefix() {
        return "holdfast.test.mysql";
    }

    @Override
    protected String tablePrefix() {
        return "hfm";
    }

    @Override
    protected String defaultUser() {
        return "root";
    }
}
