package io.github.ggbnffj.holdfast.store.jdbc.internal;

/**
 * MySQL 8 上的执行存储契约测试。
 *
 * 测试接缝说明：
 * 连接地址由 -Dholdfast.test.mysql.url 提供，未配置时跳过。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class MySqlExecutionStoreContractTest extends AbstractJdbcExecutionStoreContractTest {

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
