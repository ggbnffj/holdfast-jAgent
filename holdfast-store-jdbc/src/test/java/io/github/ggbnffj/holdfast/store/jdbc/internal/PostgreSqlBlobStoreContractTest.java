package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.AbstractBlobStoreContract;
import io.github.ggbnffj.holdfast.port.BlobStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

/**
 * PostgreSQL 上的大对象存储契约测试。
 *
 * 测试接缝说明：
 * 连接地址由 -Dholdfast.test.postgresql.url 提供，未配置时跳过。
 *
 * @author liushuo
 * @date 2026/12/09
 */
class PostgreSqlBlobStoreContractTest extends AbstractBlobStoreContract {

    /** 测试数据库。 */
    private JdbcTestDatabase database;

    @BeforeEach
    void openDatabase() {
        database = JdbcTestDatabase.open("holdfast.test.postgresql", "hfb", "postgres");
        database.reset();
    }

    @AfterEach
    void dropTables() {
        if (database != null) {
            database.drop("hfb");
        }
    }

    /**
     * 提供一个空的 JDBC 大对象存储。
     *
     * @return 大对象存储
     */
    @Override
    protected BlobStore store() {
        return new io.github.ggbnffj.holdfast.store.jdbc.JdbcBlobStore(database.store(), 1024);
    }
}
