package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.AbstractQuotaStoreContract;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

/**
 * PostgreSQL 上的配额存储契约测试。
 *
 * 测试接缝说明：
 * 连接地址由 -Dholdfast.test.postgresql.url 提供，未配置时跳过。
 *
 * @author liushuo
 * @date 2026/12/09
 */
class PostgreSqlQuotaStoreContractTest extends AbstractQuotaStoreContract {

    /** 测试数据库。 */
    private JdbcTestDatabase database;

    @BeforeEach
    void openDatabase() {
        database = JdbcTestDatabase.open("holdfast.test.postgresql", "hfq", "postgres");
        database.reset();
    }

    @AfterEach
    void dropTables() {
        if (database != null) {
            database.drop("hfq");
        }
    }

    /**
     * 提供一个空的 JDBC 配额存储。
     *
     * @return 配额存储
     */
    @Override
    protected QuotaStore store() {
        return new io.github.ggbnffj.holdfast.store.jdbc.JdbcQuotaStore(database.dataSource(), "hfq");
    }
}
