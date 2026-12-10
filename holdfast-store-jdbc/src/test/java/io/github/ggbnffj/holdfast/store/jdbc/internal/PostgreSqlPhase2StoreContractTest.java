package io.github.ggbnffj.holdfast.store.jdbc.internal;

/**
 * PostgreSQL 上的二期存储契约测试，实验性支持。
 *
 * 测试接缝说明：
 * 连接地址由 -Dholdfast.test.postgresql.url 提供，未配置时跳过。
 *
 * @author liushuo
 * @date 2026/12/08
 */
class PostgreSqlPhase2StoreContractTest extends AbstractJdbcPhase2StoreContractTest {

    @Override
    protected String propertyPrefix() {
        return "holdfast.test.postgresql";
    }

    @Override
    protected String tablePrefix() {
        return "hfp";
    }

    @Override
    protected String defaultUser() {
        return "postgres";
    }
}
