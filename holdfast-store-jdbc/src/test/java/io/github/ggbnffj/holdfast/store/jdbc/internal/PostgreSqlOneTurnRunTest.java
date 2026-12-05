package io.github.ggbnffj.holdfast.store.jdbc.internal;

/**
 * 一问一答端到端契约在 PostgreSQL 上的运行，实验性支持。
 *
 * 测试接缝说明：
 * 连接地址由 -Dholdfast.test.postgresql.url 提供，未配置时跳过。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class PostgreSqlOneTurnRunTest extends AbstractJdbcOneTurnRunTest {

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
