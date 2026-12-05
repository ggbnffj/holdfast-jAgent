package io.github.ggbnffj.holdfast.store.jdbc.internal;

/**
 * 一问一答端到端契约在 MySQL 8 上的运行。
 *
 * 测试接缝说明：
 * 连接地址由 -Dholdfast.test.mysql.url 提供，未配置时跳过。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class MySqlOneTurnRunTest extends AbstractJdbcOneTurnRunTest {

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
