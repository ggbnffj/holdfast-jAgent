package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.AbstractPhase2StoreContract;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import org.junit.jupiter.api.BeforeEach;

/**
 * JDBC 存储二期新增能力的契约测试基类。
 *
 * 测试接缝说明：
 * 地址由系统属性提供，未配置时整类用例跳过。每个用例前清空新增表与既有表，保留模式。
 *
 * @author liushuo
 * @date 2026/12/08
 */
abstract class AbstractJdbcPhase2StoreContractTest extends AbstractPhase2StoreContract {

    /** 数据库测试环境，第一次使用时打开。 */
    private JdbcTestDatabase database;

    /**
     * 数据库地址所在的系统属性前缀。
     *
     * @return 属性前缀
     */
    protected abstract String propertyPrefix();

    /**
     * 这个数据库上使用的表前缀。
     *
     * @return 表前缀
     */
    protected abstract String tablePrefix();

    /**
     * 默认用户名。
     *
     * @return 用户名
     */
    protected abstract String defaultUser();

    /**
     * 懒打开数据库测试环境，未配置地址时跳过用例。
     *
     * @return 测试环境
     */
    protected final JdbcTestDatabase database() {
        if (database == null) {
            database = JdbcTestDatabase.open(propertyPrefix(), tablePrefix(), defaultUser());
        }
        return database;
    }

    /**
     * 提供一个空的 JDBC 存储。
     *
     * @return 存储适配器
     */
    @Override
    protected ExecutionStore store() {
        return database().store();
    }

    /**
     * 每个用例前清空数据，保留模式。
     */
    @BeforeEach
    void prepareDatabase() {
        database().reset();
    }
}
